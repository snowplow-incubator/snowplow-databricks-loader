/*
 * Copyright (c) 2012-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.databricks.processing

import cats.implicits._
import cats.effect.{Async, Sync}
import cats.effect.syntax.all._
import com.databricks.sdk.WorkspaceClient
import com.databricks.sdk.core.{DatabricksConfig, DatabricksError, UserAgent}
import com.databricks.sdk.core.error.platform.{BadRequest, NotFound, PermissionDenied, Unauthenticated}
import com.databricks.sdk.core.error.details.ErrorDetails
import com.databricks.sdk.service.files.{FilesAPI, UploadRequest}
import io.circe.parser.{parse => parseJson}
import org.http4s.{Method, Request, Uri}
import org.http4s.client.Client
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters._

import java.io.ByteArrayInputStream
import java.util.UUID
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.net.UnknownHostException

import com.snowplowanalytics.snowplow.databricks.{Alert, Config, RuntimeService}
import com.snowplowanalytics.snowplow.runtime.{AppHealth, Retrying}

import com.snowplowanalytics.snowplow.databricks.Metrics

trait DatabricksUploader[F[_]] {
  def upload(bytes: ByteArrayInputStream, filename: String): F[Unit]
}

object DatabricksUploader {

  trait WithHandledErrors[F[_]] {
    def upload(bytes: ByteArrayInputStream): F[Unit]
  }

  /**
   * Raised when an upload failed with an ambiguous error and the configured host does not serve
   * Databricks' `/.well-known/databricks-config` endpoint
   */
  final class NotADatabricksHost(host: String, cause: Throwable)
      extends RuntimeException(s"Host $host does not look like a Databricks workspace", cause)

  private implicit def logger[F[_]: Sync]: Logger[F] = Slf4jLogger.getLogger[F]

  /**
   * @param httpClient
   *   Used to probe the host after an ambiguous upload error. It must not follow redirects or
   *   retry, because the probe's verdict depends on the first response the host gives.
   */
  def build[F[_]: Async](config: Config.Databricks, httpClient: Client[F]): F[DatabricksUploader[F]] =
    for {
      _ <- Sync[F].delay(UserAgent.withProduct("snowplow-loader", "0.0.0"))
      ws <- Sync[F].blocking(new WorkspaceClient(databricksConfig(config)))
    } yield impl(ws.files, ws.config.getHost, httpClient)

  def withHandledErrors[F[_]: Async](
    underlying: DatabricksUploader[F],
    appHealth: AppHealth.Interface[F, Alert, RuntimeService],
    config: Config.Databricks,
    retries: Config.Retries,
    metrics: Metrics[F]
  ): WithHandledErrors[F] = new WithHandledErrors[F] {
    def upload(bytes: ByteArrayInputStream): F[Unit] =
      for {
        uuid <- Sync[F].delay(UUID.randomUUID)
        now <- Sync[F].realTimeInstant
        _ <- Retrying.withRetries(
               appHealth,
               retries.transientErrors,
               retries.setupErrors,
               RuntimeService.DatabricksUploader,
               Alert.FailedToUploadFile,
               isSetupError
             ) { attemptCounter =>
               for {
                 // Reset first, in case this is a retry
                 _ <- Sync[F].delay(bytes.reset())
                 path = generatePath(config, uuid, now, attemptCounter)
                 _ <- underlying.upload(bytes, path).onError { e =>
                        if (isSetupErrorInChain(e)) metrics.incrementSetupErrors()
                        else metrics.incrementDatabricksErrors()
                      }
               } yield ()
             }
        _ <- appHealth.beHealthyForSetup
      } yield ()
  }

  private def impl[F[_]: Async](
    api: FilesAPI,
    host: String,
    httpClient: Client[F]
  ): DatabricksUploader[F] = new DatabricksUploader[F] {
    def upload(bytes: ByteArrayInputStream, path: String): F[Unit] =
      for {
        _ <- Logger[F].debug(show"Uploading file of size ${bytes.available} to $path")
        req = new UploadRequest().setFilePath(path).setContents(bytes).setOverwrite(false)
        _ <- Sync[F].blocking(api.upload(req)).handleErrorWith { e =>
               if (isAmbiguous(e)) probeHost(httpClient, host, e) else Sync[F].raiseError(e)
             }
      } yield ()
  }

  /**
   * A 404 or 405 without a Databricks error code could come from a non-Databricks host, or from a
   * gateway in front of a real workspace. The response alone cannot tell the two apart.
   */
  private def isAmbiguous(t: Throwable): Boolean =
    causeChain(t).exists {
      case de: DatabricksError =>
        (de.getStatusCode === 404 || de.getStatusCode === 405) && Option(de.getErrorCode).forall(_.isEmpty)
      case _ => false
    }

  /**
   * Re-raises the original error unless the host definitely does not serve the Databricks-specific
   * `/.well-known/databricks-config` endpoint: a 404, or a 200 whose body is not a JSON object.
   * Every other probe result (3xx, 401, 403, other 4xx, 5xx, 429, timeout, IO error) is
   * inconclusive and treated as transient, because a customer alert must only be sent for a certain
   * misconfiguration. A redirect or an auth wall on this path may come from a proxy in front of a
   * real workspace.
   */
  private def probeHost[F[_]: Async](
    httpClient: Client[F],
    host: String,
    original: Throwable
  ): F[Unit] = {
    val probeUrl = s"${host.stripSuffix("/")}/.well-known/databricks-config"

    val probe: F[(Int, Option[String])] =
      Uri.fromString(probeUrl).liftTo[F].flatMap { uri =>
        httpClient.run(Request[F](Method.GET, uri)).use { resp =>
          if (resp.status.code === 200) resp.bodyText.compile.string.map(body => (200, Some(body)))
          else Sync[F].pure((resp.status.code, None))
        }
      }

    probe.timeout(5.seconds).attempt.flatMap {
      case Right((status, body)) if status === 404 || body.exists(!isJsonObject(_)) =>
        Logger[F].warn(show"Probe of $probeUrl returned HTTP $status") *>
          Sync[F].raiseError(new NotADatabricksHost(host, original))
      case Right((status, _)) =>
        Logger[F].debug(show"Probe of $probeUrl returned HTTP $status") *>
          Sync[F].raiseError(original)
      case Left(probeError) =>
        Logger[F].warn(probeError)(show"Probe of $probeUrl failed") *>
          Sync[F].raiseError(original)
    }
  }

  private def isJsonObject(body: String): Boolean =
    parseJson(body).exists(_.isObject)

  private def generatePath(
    config: Config.Databricks,
    uuid: UUID,
    now: Instant,
    retryAttemptCounter: Int
  ): String = {
    val partition = timePartition(now)
    val name      = filename(config, now, uuid, retryAttemptCounter)
    s"/Volumes/${config.catalog}/${config.schema}/${config.volume}/events/$partition/$name"
  }

  private def databricksConfig(config: Config.Databricks): DatabricksConfig = {
    val c = new DatabricksConfig()
      .setHost(config.host)
    config.token.foreach(c.setToken(_))
    config.oauth.foreach { oauth =>
      c.setClientId(oauth.clientId)
      c.setClientSecret(oauth.clientSecret)
      // `files` is the only scope the Files API needs. Requesting more fails with `access_denied`
      // for secrets scoped to `files` only. The SDK mutates this list, so it must be mutable.
      c.setScopes(new java.util.ArrayList(java.util.List.of("files")))
    }
    c.setHttpTimeoutSeconds(config.httpTimeout.toSeconds.toInt)
    c
  }

  private val dayFormatter: DateTimeFormatter    = DateTimeFormatter.ISO_LOCAL_DATE.withZone(ZoneOffset.UTC)
  private val secondFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd-HH-mm-ss").withZone(ZoneOffset.UTC)

  private def filename(
    config: Config.Databricks,
    loadTstamp: Instant,
    uuid: UUID,
    retryAttemptCounter: Int
  ): String = {
    val ext    = config.compression.getExtension
    val prefix = secondFormatter.format(loadTstamp)
    s"$prefix-$uuid-$retryAttemptCounter$ext.parquet"
  }

  private def timePartition(loadTstamp: Instant): String = {
    val value = dayFormatter.format(loadTstamp)
    s"load_tstamp_date=$value"
  }

  def isSetupError: PartialFunction[Throwable, String] = {
    case _: Unauthenticated =>
      "Unauthenticated: Invalid connection details"
    case pd: PermissionDenied =>
      // PermissionDenied exception messages are clean, short and helpful
      s"Permission denied by Databricks: ${pd.getMessage}"
    case nf: NotFound if Option(nf.getErrorCode).exists(_.nonEmpty) =>
      // A NotFound with a Databricks error code (e.g. NOT_FOUND for a missing catalog, schema or
      // volume) has a clean, short message authored by Databricks. Without an error code the message
      // may be a raw response body from any host, so it is never used in an alert.
      s"Not Found: ${nf.getMessage}"
    case _: NotADatabricksHost =>
      "Invalid Databricks hostname"
    case _: UnknownHostException =>
      "Invalid Databricks hostname"

    case e: BadRequest if reasons(e).contains("FILES_API_UC_IAM_ROLE_NON_SELF_ASSUMING") =>
      "IAM role is not self-assuming. Check your role's trust policy to allow the role to assume itself"

    case e: BadRequest if reasons(e).contains("FILES_API_AWS_FORBIDDEN") =>
      "Access to the storage bucket is forbidden by AWS"
  }

  private def reasons(e: BadRequest): Set[String] =
    reasonFromErrorInfo(e).toSet ++ reasonFromUnknownDetails(e)

  private def reasonFromErrorInfo(exception: BadRequest): Option[String] =
    Option(exception.getErrorDetails).flatMap(_.errorInfo.toScala.map(_.reason))

  // Extracts reason from unknown details that Databricks returns as JSON nodes instead of typed ErrorInfo.
  // Example JSON: {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"FILES_API_AWS_FORBIDDEN","domain":"filesystem.databricks.com"}
  private def reasonFromUnknownDetails(exception: BadRequest): Set[String] =
    Option(exception.getErrorDetails)
      .toSet[ErrorDetails]
      .flatMap(_.unknownDetails().asScala)
      .flatMap(node => Option(node.path("reason").asText()).filter(_.nonEmpty))

  // Checks if an exception or any exception in its cause chain is a setup error
  private def isSetupErrorInChain(throwable: Throwable): Boolean =
    causeChain(throwable).exists(isSetupError.isDefinedAt)

  private def causeChain(throwable: Throwable): Iterator[Throwable] =
    Iterator.unfold(throwable)(t => Option(t).map(ex => (ex, ex.getCause)))

}
