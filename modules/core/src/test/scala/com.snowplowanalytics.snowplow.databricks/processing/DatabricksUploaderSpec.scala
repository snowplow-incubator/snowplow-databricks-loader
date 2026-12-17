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

import java.io.ByteArrayInputStream
import java.util.Collections
import scala.concurrent.duration._

import cats.effect.IO
import cats.effect.kernel.Ref
import cats.effect.testkit.TestControl
import org.specs2.Specification
import cats.effect.testing.specs2.CatsEffect

import com.snowplowanalytics.snowplow.runtime.{Retrying, SetupExceptionMessages}
import com.snowplowanalytics.snowplow.databricks.{Alert, RuntimeService}
import com.snowplowanalytics.snowplow.databricks.{Config, MockEnvironment}
import com.snowplowanalytics.snowplow.databricks.MockEnvironment.Action
import com.databricks.sdk.core.DatabricksException
import com.databricks.sdk.core.error.platform.{BadRequest, Unauthenticated}
import com.databricks.sdk.core.error.details.{ErrorDetails, ErrorInfo}
import com.fasterxml.jackson.databind.ObjectMapper

class DatabricksUploaderSpec extends Specification with CatsEffect {
  import DatabricksUploaderSpec._

  def is = s2"""
  The DatabricksUploader.withHandledErrors should:
    Become healthy after a successful upload $e1
    Retry a transient error with limited attempts, incrementing databricks_errors and sending no alert $e2
    Fail the upload when a transient error exceeds the attempt limit, sending no alert $e3
    Retry a setup error, incrementing setup_errors and sending an alert, then become healthy on recovery $e4
    Treat a non-self-assuming IAM role BadRequest as a setup error $e5
    Treat a forbidden S3 bucket BadRequest as a setup error $e6
    Retry a persistent setup error with exponential backoff, sending an alert for each attempt $e7
    Include attemptCounter in the filename for each retry attempt $e8
  """

  def e1 = {
    val io = for {
      control <- buildControl
      result <- control.uploader(failures = Nil).upload(testBytes).attempt
      state <- control.state.get
    } yield List(
      result must beRight,
      state.actions must beEqualTo(
        Vector(
          Action.AttemptedUpload(0),
          Action.BecameHealthy(RuntimeService.DatabricksUploader),
          Action.BecameHealthyForSetup
        )
      )
    ).reduce(_ and _)

    TestControl.executeEmbed(io)
  }

  def e2 = {
    val io = for {
      control <- buildControl
      result <- control.uploader(failures = List.fill(3)(transientError)).upload(testBytes).attempt
      state <- control.state.get
    } yield List(
      result must beRight,
      state.actions must beEqualTo(
        Vector(
          Action.AttemptedUpload(0),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(1),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(2),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(3),
          Action.BecameHealthy(RuntimeService.DatabricksUploader),
          Action.BecameHealthyForSetup
        )
      )
    ).reduce(_ and _)

    TestControl.executeEmbed(io)
  }

  def e3 = {
    val io = for {
      control <- buildControl
      result <- control.uploader(failures = List.fill(10)(transientError)).upload(testBytes).attempt
      state <- control.state.get
    } yield List(
      result must beLeft(transientError),
      state.actions must beEqualTo(
        Vector(
          Action.AttemptedUpload(0),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(1),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(2),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(3),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader),
          Action.AttemptedUpload(4),
          Action.IncrementedDatabricksErrors,
          Action.BecameUnhealthy(RuntimeService.DatabricksUploader)
        )
      )
    ).reduce(_ and _)

    TestControl.executeEmbed(io)
  }

  def e4 =
    assertIsSetupError(setupError, "Unauthenticated: Invalid connection details")

  def e5 = {
    val errorInfo    = ErrorInfo.builder().setReason("FILES_API_UC_IAM_ROLE_NON_SELF_ASSUMING").setDomain("databricks.com").build()
    val errorDetails = ErrorDetails.builder().setErrorInfo(errorInfo).build()
    assertIsSetupError(
      new BadRequest("IAM role is not self-assuming", errorDetails),
      "IAM role is not self-assuming. Check your role's trust policy to allow the role to assume itself"
    )
  }

  def e6 = {
    val mapper = new ObjectMapper()
    val node   = mapper.createObjectNode()
    node.put("@type", "type.googleapis.com/google.rpc.ErrorInfo")
    node.put("reason", "FILES_API_AWS_FORBIDDEN")
    node.put("domain", "filesystem.databricks.com")
    val errorDetails = ErrorDetails.builder().setUnknownDetails(Collections.singletonList(node)).build()
    assertIsSetupError(
      new BadRequest("Access to storage bucket is forbidden", errorDetails),
      "Access to the storage bucket is forbidden by AWS"
    )
  }

  def e7 = {
    val alert = Alert.FailedToUploadFile(SetupExceptionMessages(List("Unauthenticated: Invalid connection details")))

    val io = for {
      control <- buildControl
      fiber <- control.uploader(failures = List.fill(100)(setupError)).upload(testBytes).start
      _ <- IO.sleep(4.minutes)
      _ <- fiber.cancel
      state <- control.state.get
    } yield state.actions must beEqualTo(
      // Attempts at 0s, 30s, 90s and 210s. The next attempt would be at 450s.
      Vector(
        Action.AttemptedUpload(0),
        Action.IncrementedSetupErrors,
        Action.BecameUnhealthyForSetup(alert),
        Action.AttemptedUpload(1),
        Action.IncrementedSetupErrors,
        Action.BecameUnhealthyForSetup(alert),
        Action.AttemptedUpload(2),
        Action.IncrementedSetupErrors,
        Action.BecameUnhealthyForSetup(alert),
        Action.AttemptedUpload(3),
        Action.IncrementedSetupErrors,
        Action.BecameUnhealthyForSetup(alert)
      )
    )

    TestControl.executeEmbed(io)
  }

  def e8 = {
    val io = for {
      control <- buildControl
      result <- control.uploader(failures = List.fill(3)(transientError)).upload(testBytes).attempt
      paths <- control.paths.get
    } yield List(
      result must beRight,
      paths must haveSize(4),
      paths(0) must endWith("-0.snappy.parquet"),
      paths(1) must endWith("-1.snappy.parquet"),
      paths(2) must endWith("-2.snappy.parquet"),
      paths(3) must endWith("-3.snappy.parquet"),
      paths.map(_.replaceAll("-\\d+\\.snappy\\.parquet$", "")).distinct must haveSize(1)
    ).reduce(_ and _)

    TestControl.executeEmbed(io)
  }

  def assertIsSetupError(exception: Throwable, expectedMessage: String) = {
    val alert = Alert.FailedToUploadFile(SetupExceptionMessages(List(expectedMessage)))

    val io = for {
      control <- buildControl
      start <- IO.monotonic
      result <- control.uploader(failures = List(exception)).upload(testBytes).attempt
      end <- IO.monotonic
      state <- control.state.get
    } yield List(
      result must beRight,
      (end - start) must beEqualTo(testRetries.setupErrors.delay),
      state.actions must beEqualTo(
        Vector(
          Action.AttemptedUpload(0),
          Action.IncrementedSetupErrors,
          Action.BecameUnhealthyForSetup(alert),
          Action.AttemptedUpload(1),
          Action.BecameHealthy(RuntimeService.DatabricksUploader),
          Action.BecameHealthyForSetup
        )
      )
    ).reduce(_ and _)

    TestControl.executeEmbed(io)
  }
}

object DatabricksUploaderSpec {

  case class Control(state: Ref[IO, MockEnvironment.Results], paths: Ref[IO, Vector[String]]) {

    /**
     * The uploader under test. Its underlying uploader raises each of `failures` in turn, and
     * succeeds thereafter.
     */
    def uploader(failures: List[Throwable]): DatabricksUploader.WithHandledErrors[IO] = {
      val underlying = new DatabricksUploader[IO] {
        def upload(bytes: ByteArrayInputStream, path: String): IO[Unit] =
          for {
            numAttempts <- paths.updateAndGet(_ :+ path).map(_.size)
            _ <- state.update(_.withAction(Action.AttemptedUpload(attemptCounter(path))))
            _ <- failures.lift(numAttempts - 1).fold(IO.unit)(IO.raiseError(_))
          } yield ()
      }
      DatabricksUploader.withHandledErrors(
        underlying,
        MockEnvironment.testAppHealth(state),
        testConfig,
        testRetries,
        MockEnvironment.testMetrics(state)
      )
    }
  }

  def buildControl: IO[Control] =
    for {
      state <- Ref[IO].of(MockEnvironment.Results(Vector.empty, Vector.empty, Vector.empty))
      paths <- Ref[IO].of(Vector.empty[String])
    } yield Control(state, paths)

  private val attemptCounterPattern = "-(\\d+)\\.snappy\\.parquet$".r.unanchored

  private def attemptCounter(path: String): Int =
    path match {
      case attemptCounterPattern(counter) => counter.toInt
      case _                              => throw new IllegalArgumentException(s"No attempt counter in path $path")
    }

  def testBytes: ByteArrayInputStream =
    new ByteArrayInputStream(Array[Byte](1, 2, 3))

  def testConfig: Config.Databricks = Config.Databricks(
    host        = "test.databricks.com",
    token       = None,
    oauth       = None,
    catalog     = "test_catalog",
    schema      = "test_schema",
    volume      = "test_volume",
    compression = org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY,
    httpTimeout = 10.seconds
  )

  def testRetries: Config.Retries = Config.Retries(
    setupErrors     = Retrying.Config.ForSetup(30.seconds),
    transientErrors = Retrying.Config.ForTransient(1.second, 5)
  )

  val transientError: Throwable = {
    val t = new RuntimeException("Databricks API failure")
    t.setStackTrace(Array()) // don't clutter our test logs
    t
  }

  val setupError: Throwable = {
    val t =
      new DatabricksException("oauth-m2m auth: Failed to refresh credentials: invalid_client", new Unauthenticated("invalid_client", null))
    t.setStackTrace(Array()) // don't clutter our test logs
    t
  }
}
