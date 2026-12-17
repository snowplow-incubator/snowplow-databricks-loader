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
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.{ConcurrentLinkedQueue, Executors}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import cats.implicits._
import cats.effect.{IO, Resource}
import cats.effect.testing.specs2.CatsEffect
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.specs2.Specification
import org.specs2.execute.Result

import com.snowplowanalytics.snowplow.databricks.Config
import com.snowplowanalytics.snowplow.runtime.HttpClient

class DatabricksUploaderStubSpec extends Specification with CatsEffect {
  import DatabricksUploaderStubSpec._

  def is = s2"""
  The DatabricksUploader, against a stub HTTP server, should:
    Report an invalid hostname, with no HTML, for a non-Databricks host under OAuth $e1
    Report an invalid hostname for a non-Databricks host under PAT $e2
    Treat a 404 with an HTML body from a Databricks host as transient $e3
    Treat a 404 with an empty body from a Databricks host as transient $e4
    Treat an ambiguous 404 as transient when the probe returns 503 $e5
    Treat an ambiguous 404 as transient when the probe times out $e6
    Report a Databricks-shaped 404 as Not Found $e7
    Treat 500, 502, 503 and 429 responses as transient $e8
    Request the files scope when using OAuth $e9
    Treat an ambiguous 404 as transient when the probe returns a redirect $e10
    Treat an ambiguous 404 as transient when the probe returns 401 or 403 $e11
    Report an invalid hostname when the probe returns 200 with an HTML body $e12
    Treat an ambiguous 404 as transient when the probe connection fails $e13
  """

  def e1 =
    withStub(_ => html(404, "<!doctype html><html><body>Page not found</body></html>")) { stub =>
      upload(stub, oauth = true).map { result =>
        val message = setupErrorMessage(result)
        List(
          message must beSome("Invalid Databricks hostname"),
          message.exists(_.contains("<")) must beFalse,
          stub.requests.map(_.path) must contain(probePath)
        ).reduce(_ and _)
      }
    }

  def e2 =
    withStub {
      case Req("PUT", _, _, _) => html(405, "<html><body>Method not allowed</body></html>")
      case _                   => html(404, "<html><body>Page not found</body></html>")
    } { stub =>
      upload(stub, oauth = false).map { result =>
        setupErrorMessage(result) must beSome("Invalid Databricks hostname")
      }
    }

  def e3 =
    withStub {
      case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
      case _                                   => html(404, "<!doctype html><html><body>404 from a gateway</body></html>")
    } { stub =>
      upload(stub, oauth = false).map(result => assertTransient(result) and assertProbed(stub))
    }

  def e4 =
    withStub {
      case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
      case _                                   => Resp(404, "text/plain", "")
    } { stub =>
      upload(stub, oauth = false).map(result => assertTransient(result) and assertProbed(stub))
    }

  def e5 =
    withStub {
      case Req("GET", `probePath`, true, _)    => Resp(503, "text/html", "<html>unavailable</html>")
      case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
      case _                                   => Resp(404, "text/plain", "")
    } { stub =>
      upload(stub, oauth = false).map { result =>
        assertTransient(result) and assertProbed(stub)
      }
    }

  def e6 =
    withStub {
      case Req("GET", `probePath`, true, baseUrl) => databricksConfig(baseUrl).copy(delay = 5500.millis)
      case Req("GET", `probePath`, _, baseUrl)    => databricksConfig(baseUrl)
      case _                                      => Resp(404, "text/plain", "")
    } { stub =>
      upload(stub, oauth = false).map(result => assertTransient(result) and assertProbed(stub))
    }

  def e7 =
    withStub {
      case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
      case _ =>
        Resp(404, "application/json", """{"error_code":"NOT_FOUND","message":"Volume 'main.test.nope' does not exist."}""")
    } { stub =>
      upload(stub, oauth = false).map { result =>
        List(
          setupErrorMessage(result) must beSome("Not Found: Volume 'main.test.nope' does not exist."),
          stub.requests.count(_.afterUpload) must beEqualTo(0)
        ).reduce(_ and _)
      }
    }

  def e8 = {
    val responses = List(
      Resp(500, "application/json", """{"error_code":"INTERNAL_ERROR","message":"boom"}"""),
      Resp(502, "text/html", "<html>bad gateway</html>"),
      Resp(503, "application/json", """{"error_code":"TEMPORARILY_UNAVAILABLE","message":"try later"}"""),
      Resp(429, "application/json", """{"error_code":"REQUEST_LIMIT_EXCEEDED","message":"slow down"}""")
    )
    responses
      .traverse { resp =>
        withStub {
          case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
          case _                                   => resp
        } { stub =>
          upload(stub, oauth = false).map { result =>
            assertTransient(result) and (stub.requests.count(_.afterUpload) must beEqualTo(0))
          }
        }
      }
      .map(_.reduce(_ and _))
  }

  def e9 =
    withStub {
      case Req("GET", `probePath`, _, baseUrl)                                    => databricksConfig(baseUrl)
      case Req("GET", "/oidc/.well-known/oauth-authorization-server", _, baseUrl) => oidcDiscovery(baseUrl)
      case Req("POST", "/oidc/v1/token", _, _) =>
        Resp(200, "application/json", """{"access_token":"x","token_type":"Bearer","expires_in":3600}""")
      case Req("PUT", _, _, _) => Resp(204, "application/json", "")
      case _                   => html(404, "<html>not found</html>")
    } { stub =>
      upload(stub, oauth = true).map { result =>
        val tokenRequests = stub.requests.filter(_.path === "/oidc/v1/token")
        List(
          result must beRight,
          tokenRequests must not(beEmpty),
          tokenRequests.forall(r => formParams(r.body).get("scope").contains("files")) must beTrue
        ).reduce(_ and _)
      }
    }

  def e10 =
    withStub {
      case Req("GET", `probePath`, true, baseUrl) =>
        html(302, "<html>moved</html>").copy(location = Some(s"$baseUrl/login"))
      case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
      case _                                   => Resp(404, "text/plain", "")
    } { stub =>
      upload(stub, oauth = false).map(result => assertTransient(result) and assertProbed(stub))
    }

  def e11 =
    List(401, 403)
      .traverse { status =>
        withStub {
          case Req("GET", `probePath`, true, _)    => html(status, "<html>access denied</html>")
          case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
          case _                                   => Resp(404, "text/plain", "")
        } { stub =>
          upload(stub, oauth = false).map(result => assertTransient(result) and assertProbed(stub))
        }
      }
      .map(_.reduce(_ and _))

  def e12 =
    withStub {
      case Req("PUT", _, _, _) => Resp(404, "text/plain", "")
      case _                   => html(200, "<!doctype html><html><body>Welcome</body></html>")
    } { stub =>
      upload(stub, oauth = false).map { result =>
        (setupErrorMessage(result) must beSome("Invalid Databricks hostname")) and assertProbed(stub)
      }
    }

  def e13 =
    withStub {
      case Req("GET", `probePath`, true, _)    => Resp(200, "", "", stopServer = true)
      case Req("GET", `probePath`, _, baseUrl) => databricksConfig(baseUrl)
      case _                                   => Resp(404, "text/plain", "")
    } { stub =>
      upload(stub, oauth = false).map(result => assertTransient(result) and assertProbed(stub))
    }

  private def assertTransient(result: Either[Throwable, Unit]): Result =
    (result must beLeft) and (setupErrorMessage(result) must beNone)

  private def assertProbed(stub: Stub): Result =
    stub.requests.count(r => r.path === probePath && r.afterUpload) must beEqualTo(1)
}

object DatabricksUploaderStubSpec {

  val probePath = "/.well-known/databricks-config"

  /** A request received by the stub. `afterUpload` is true once the stub has received a PUT */
  final case class Req(
    method: String,
    path: String,
    afterUpload: Boolean,
    baseUrl: String
  )

  final case class Recorded(
    method: String,
    path: String,
    body: String,
    afterUpload: Boolean
  )

  /**
   * `stopServer` stops the whole server instead of responding, which closes the connection the
   * request arrived on
   */
  final case class Resp(
    status: Int,
    contentType: String,
    body: String,
    delay: FiniteDuration    = Duration.Zero,
    location: Option[String] = None,
    stopServer: Boolean      = false
  )

  def html(status: Int, body: String): Resp = Resp(status, "text/html", body)

  def databricksConfig(baseUrl: String): Resp =
    Resp(
      200,
      "application/json",
      s"""{"oidc_endpoint":"$baseUrl/oidc","account_id":"a","workspace_id":"1","cloud_provider":"aws","host_type":"workspace"}"""
    )

  def oidcDiscovery(baseUrl: String): Resp =
    Resp(
      200,
      "application/json",
      s"""{"authorization_endpoint":"$baseUrl/oidc/v1/authorize","token_endpoint":"$baseUrl/oidc/v1/token"}"""
    )

  final class Stub(server: HttpServer, recorded: ConcurrentLinkedQueue[Recorded]) {
    def baseUrl: String          = s"http://localhost:${server.getAddress.getPort}"
    def requests: List[Recorded] = recorded.asScala.toList
  }

  def withStub[A](routes: PartialFunction[Req, Resp])(f: Stub => IO[A]): IO[A] =
    stubResource(routes).use(f)

  private def stubResource(routes: PartialFunction[Req, Resp]): Resource[IO, Stub] =
    Resource
      .make(IO.blocking {
        val server     = HttpServer.create(new InetSocketAddress("localhost", 0), 0)
        val recorded   = new ConcurrentLinkedQueue[Recorded]()
        val uploadSeen = new AtomicBoolean(false)
        val executor   = Executors.newCachedThreadPool()
        server.setExecutor(executor)
        server.createContext(
          "/",
          (exchange: HttpExchange) => {
            val method = exchange.getRequestMethod
            val path   = exchange.getRequestURI.getPath
            val body   = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
            val after  = uploadSeen.get
            if (method === "PUT") uploadSeen.set(true)
            recorded.add(Recorded(method, path, body, after))
            val baseUrl = s"http://localhost:${server.getAddress.getPort}"
            val resp    = routes.applyOrElse(Req(method, path, after, baseUrl), (_: Req) => html(404, "<html>not found</html>"))
            if (resp.stopServer) server.stop(0)
            else {
              if (resp.delay > Duration.Zero) Thread.sleep(resp.delay.toMillis)
              val bytes = resp.body.getBytes(StandardCharsets.UTF_8)
              if (resp.contentType.nonEmpty) exchange.getResponseHeaders.add("Content-Type", resp.contentType)
              resp.location.foreach(exchange.getResponseHeaders.add("Location", _))
              exchange.sendResponseHeaders(resp.status, if (bytes.isEmpty) -1L else bytes.length.toLong)
              if (bytes.nonEmpty) exchange.getResponseBody.write(bytes)
              exchange.close()
            }
          }
        )
        server.start()
        (server, executor, new Stub(server, recorded))
      }) { case (server, executor, _) => IO.blocking { server.stop(0); executor.shutdownNow(); () } }
      .map(_._3)

  def upload(stub: Stub, oauth: Boolean): IO[Either[Throwable, Unit]] = {
    val config = Config.Databricks(
      host        = stub.baseUrl,
      token       = if (oauth) None else Some("test-token"),
      oauth       = if (oauth) Some(Config.DatabricksOAuth("test-client", "test-secret")) else None,
      catalog     = "main",
      schema      = "test",
      volume      = "nope",
      compression = org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY,
      httpTimeout = 10.seconds
    )
    HttpClient.resource[IO](HttpClient.Config(4)).use { httpClient =>
      DatabricksUploader
        .build[IO](config, httpClient)
        .flatMap(_.upload(new ByteArrayInputStream(Array[Byte](1, 2, 3)), "/Volumes/main/test/nope/events/file.parquet"))
        .attempt
    }
  }

  /**
   * The alert text common-streams would derive, by applying `isSetupError` across the cause chain
   */
  def setupErrorMessage(result: Either[Throwable, Unit]): Option[String] =
    result.left.toOption.flatMap { e =>
      Iterator
        .unfold(e)(t => Option(t).map(ex => (ex, ex.getCause)))
        .collectFirst(DatabricksUploader.isSetupError)
    }

  def formParams(body: String): Map[String, String] =
    body
      .split("&")
      .toList
      .flatMap { kv =>
        kv.split("=", 2) match {
          case Array(k, v) =>
            Some(java.net.URLDecoder.decode(k, "UTF-8") -> java.net.URLDecoder.decode(v, "UTF-8"))
          case _ => None
        }
      }
      .toMap
}
