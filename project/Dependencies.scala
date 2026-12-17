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
import sbt._

object Dependencies {

  object V {
    // Scala
    val catsEffect       = "3.5.4"
    val decline          = "2.4.1"
    val circe            = "0.14.4"
    val betterMonadicFor = "0.3.1"
    val parquet4s        = "2.23.0"
    val fs2              = "3.12.2" // Version override

    // java
    val databricks    = "0.107.0"
    val slf4j         = "2.0.16"
    val azureSdk      = "1.18.3"
    val jaxb          = "2.3.1"
    val awsSdk2       = "2.42.23"
    val hadoop        = "3.4.3"
    val netty         = "4.1.133.Final" // Version override
    val commonsLang3  = "3.18.0" // Version override
    val kafkaClients  = "3.9.2" // Version override
    val jsonSmart     = "2.5.2" // Version override
    val bouncycastle  = "1.84" // Version override
    val nimbusJoseJwt = "9.37.4" // Version override
    val grpcNetty     = "1.75.0"
    val jackson       = "2.18.7" // Version override
    val aircompressor = "2.0.3" // Version override
    val jettyHttp     = "9.4.58.v20250814" // Version override
    val parquetHadoop = "1.17.1" // Version override

    // Snowplow
    val streams    = "0.24.1"
    val igluClient = "4.0.0"

    // tests
    val specs2           = "4.20.0"
    val catsEffectSpecs2 = "1.5.0"

  }

  val decline           = "com.monovore" %% "decline-effect"       % V.decline
  val circeGenericExtra = "io.circe"     %% "circe-generic-extras" % V.circe
  val betterMonadicFor  = "com.olegpy"   %% "better-monadic-for"   % V.betterMonadicFor
  val fs2io             = "co.fs2"       %% "fs2-io"               % V.fs2
  val parquet4s = ("com.github.mjakubowski84" %% "parquet4s-fs2" % V.parquet4s)
    .exclude("com.github.luben", "zstd-jni")

  // java
  val databricks     = "com.databricks"         % "databricks-sdk-java" % V.databricks
  val slf4j          = "org.slf4j"              % "slf4j-simple"        % V.slf4j
  val log4jOverSlf4j = "org.slf4j"              % "log4j-over-slf4j"    % V.slf4j
  val azureIdentity  = "com.azure"              % "azure-identity"      % V.azureSdk
  val jaxb           = "javax.xml.bind"         % "jaxb-api"            % V.jaxb
  val stsSdk2        = "software.amazon.awssdk" % "sts"                 % V.awsSdk2
  val hadoopClient = ("org.apache.hadoop" % "hadoop-client" % V.hadoop)
    .exclude("com.jcraft", "jsch")
    .exclude("org.apache.zookeeper", "zookeeper")
  val nettyCodecHttp    = "io.netty"                   % "netty-codec-http"    % V.netty
  val nettyCodecHttp2   = "io.netty"                   % "netty-codec-http2"   % V.netty
  val nettyCodecSmtp    = "io.netty"                   % "netty-codec-smtp"    % V.netty
  val nettyHandlerProxy = "io.netty"                   % "netty-handler-proxy" % V.netty
  val nettyCodecDns     = "io.netty"                   % "netty-codec-dns"     % V.netty
  val nettyCodecRedis   = "io.netty"                   % "netty-codec-redis"   % V.netty
  val nettyCodecMqtt    = "io.netty"                   % "netty-codec-mqtt"    % V.netty
  val commonsLang3      = "org.apache.commons"         % "commons-lang3"       % V.commonsLang3
  val kafkaClients      = "org.apache.kafka"           % "kafka-clients"       % V.kafkaClients
  val jsonSmart         = "net.minidev"                % "json-smart"          % V.jsonSmart
  val bouncycastle      = "org.bouncycastle"           % "bcprov-jdk18on"      % V.bouncycastle
  val nimbusJoseJwt     = "com.nimbusds"               % "nimbus-jose-jwt"     % V.nimbusJoseJwt
  val grpcNetty         = "io.grpc"                    % "grpc-netty-shaded"   % V.grpcNetty
  val jacksonCore       = "com.fasterxml.jackson.core" % "jackson-core"        % V.jackson
  val jacksonDatabind   = "com.fasterxml.jackson.core" % "jackson-databind"    % V.jackson
  val aircompressor     = "io.airlift"                 % "aircompressor"       % V.aircompressor
  val jettyHttp         = "org.eclipse.jetty"          % "jetty-http"          % V.jettyHttp
  val parquetHadoop     = "org.apache.parquet"         % "parquet-hadoop"      % V.parquetHadoop

  val streamsCore      = "com.snowplowanalytics" %% "streams-core"             % V.streams
  val kinesis          = "com.snowplowanalytics" %% "kinesis"                  % V.streams
  val kafka            = "com.snowplowanalytics" %% "kafka"                    % V.streams
  val pubsub           = "com.snowplowanalytics" %% "pubsub"                   % V.streams
  val loaders          = "com.snowplowanalytics" %% "loaders-common"           % V.streams
  val runtime          = "com.snowplowanalytics" %% "runtime-common"           % V.streams
  val igluClientHttp4s = "com.snowplowanalytics" %% "iglu-scala-client-http4s" % V.igluClient

  // tests
  val specs2            = "org.specs2"    %% "specs2-core"                % V.specs2
  val catsEffectSpecs2  = "org.typelevel" %% "cats-effect-testing-specs2" % V.catsEffectSpecs2
  val catsEffectTestkit = "org.typelevel" %% "cats-effect-testkit"        % V.catsEffect

  val coreDependencies = Seq(
    streamsCore,
    loaders,
    runtime,
    igluClientHttp4s,
    databricks,
    hadoopClient,
    parquet4s,
    decline,
    circeGenericExtra,
    fs2io, // for security vulnerabilities
    nettyCodecHttp, // for security vulnerabilities
    nettyCodecHttp2, // for security vulnerabilities
    nettyCodecSmtp, // for security vulnerabilities
    nettyHandlerProxy, // for security vulnerabilities
    nettyCodecDns, // for security vulnerabilities
    nettyCodecRedis, // for security vulnerabilities
    nettyCodecMqtt, // for security vulnerabilities
    commonsLang3, // for security vulnerabilities
    bouncycastle, // for security vulnerabilities
    jacksonCore, // for security vulnerabilities
    jacksonDatabind, // for security vulnerabilities
    aircompressor, // for security vulnerabilities
    jettyHttp, // for security vulnerabilities
    parquetHadoop, // for security vulnerabilities (newer bundled jackson)
    specs2            % Test,
    catsEffectSpecs2  % Test,
    catsEffectTestkit % Test,
    slf4j             % Test,
    log4jOverSlf4j    % Test
  )

  val kafkaDependencies = Seq(
    kafka,
    azureIdentity,
    kafkaClients, // for security vulnerabilities
    jsonSmart, // for security vulnerabilities
    slf4j            % Runtime,
    log4jOverSlf4j   % Runtime,
    jaxb             % Runtime,
    specs2           % Test,
    catsEffectSpecs2 % Test
  )

  val pubsubDependencies = Seq(
    pubsub,
    nimbusJoseJwt, // for security vulnerabilities
    grpcNetty, // for security vulnerabilities
    jaxb             % Runtime,
    slf4j            % Runtime,
    log4jOverSlf4j   % Runtime,
    specs2           % Test,
    catsEffectSpecs2 % Test
  )

  val kinesisDependencies = Seq(
    kinesis,
    nimbusJoseJwt, // for security vulnerabilities
    jaxb             % Runtime,
    slf4j            % Runtime,
    log4jOverSlf4j   % Runtime,
    stsSdk2          % Runtime,
    specs2           % Test,
    catsEffectSpecs2 % Test
  )

}
