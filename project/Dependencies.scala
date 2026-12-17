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
    // Snowplow libraries
    val streams    = "0.29.0"
    val igluClient = "4.0.0"

    // Scala and FP core
    val catsEffect = "3.7.1"
    val decline    = "2.4.1"
    val circe      = "0.14.4"

    // Databricks, Parquet and Hadoop
    val databricks = "0.172.0"
    val parquet4s  = "2.23.0"
    val hadoop     = "3.4.3"

    // Cloud SDKs
    val azureSdk = "1.18.7"
    val awsSdk2  = "2.54.18"

    // Logging, and the JAXB API the JDK no longer bundles
    val slf4j = "2.0.20"
    val jaxb  = "2.3.1"

    // Versions held above what something upstream asks for, to keep a vulnerable copy out of the
    // images. See securityOverrides below for where each one applies.
    val bouncycastle  = "1.85"
    val nimbusJoseJwt = "10.5"
    val netty         = "4.1.138.Final"
    val parquetHadoop = "1.18.2"
    val aircompressor = "2.0.3"
    val guava         = "33.7.2-jre"
    val shadedGuava   = "1.6.0"
    val jline         = "3.30.15"
    val kerbyAsn1     = "2.1.2"
    val otelApi       = "1.67.0"

    // Held above upstream to keep the jackson family on one version, rather than for security
    val jackson = "2.22.4"

    // Test only
    val specs2           = "4.20.0"
    val catsEffectSpecs2 = "1.5.0"

    // Compiler plugins
    val betterMonadicFor = "0.3.1"
  }

  // Snowplow libraries
  val streamsCore      = "com.snowplowanalytics" %% "streams-core"             % V.streams
  val kinesis          = "com.snowplowanalytics" %% "kinesis"                  % V.streams
  val kafka            = "com.snowplowanalytics" %% "kafka"                    % V.streams
  val pubsub           = "com.snowplowanalytics" %% "pubsub"                   % V.streams
  val loaders          = "com.snowplowanalytics" %% "loaders-common"           % V.streams
  val runtime          = "com.snowplowanalytics" %% "runtime-common"           % V.streams
  val igluClientHttp4s = "com.snowplowanalytics" %% "iglu-scala-client-http4s" % V.igluClient

  // Scala and FP core
  val decline           = "com.monovore" %% "decline-effect"       % V.decline
  val circeGenericExtra = "io.circe"     %% "circe-generic-extras" % V.circe

  // Databricks, Parquet and Hadoop
  val databricks = "com.databricks" % "databricks-sdk-java" % V.databricks
  val parquet4s = ("com.github.mjakubowski84" %% "parquet4s-fs2" % V.parquet4s)
    .exclude("com.github.luben", "zstd-jni")
  // The loader uses Hadoop only for Configuration and an in-memory FileSystem when writing Parquet.
  // Jetty (and its websocket modules) come in for Hadoop's HTTP servers and the YARN client, which
  // the loader never runs; Jetty 9.4 is end of life with no public fix for its CVEs.
  val hadoopClient = ("org.apache.hadoop" % "hadoop-client" % V.hadoop)
    .exclude("com.jcraft", "jsch")
    .exclude("org.apache.zookeeper", "zookeeper")
    .excludeAll(ExclusionRule(organization = "org.eclipse.jetty"), ExclusionRule(organization = "org.eclipse.jetty.websocket"))

  // Cloud SDKs
  val azureIdentity = "com.azure"              % "azure-identity" % V.azureSdk
  val stsSdk2       = "software.amazon.awssdk" % "sts"            % V.awsSdk2

  // Logging, and the JAXB API the JDK no longer bundles
  val slf4j          = "org.slf4j"      % "slf4j-simple"     % V.slf4j
  val log4jOverSlf4j = "org.slf4j"      % "log4j-over-slf4j" % V.slf4j
  val jaxb           = "javax.xml.bind" % "jaxb-api"         % V.jaxb

  // Artifacts named only to force a version up; grouped into securityOverrides below
  val bouncycastle  = "org.bouncycastle"             % "bcprov-jdk18on"      % V.bouncycastle
  val nimbusJoseJwt = "com.nimbusds"                 % "nimbus-jose-jwt"     % V.nimbusJoseJwt
  val nettyAll      = "io.netty"                     % "netty-all"           % V.netty
  val parquetHadoop = "org.apache.parquet"           % "parquet-hadoop"      % V.parquetHadoop
  val aircompressor = "io.airlift"                   % "aircompressor"       % V.aircompressor
  val guava         = "com.google.guava"             % "guava"               % V.guava
  val shadedGuava   = "org.apache.hadoop.thirdparty" % "hadoop-shaded-guava" % V.shadedGuava
  val jline         = "org.jline"                    % "jline"               % V.jline
  val kerbyAsn1     = "org.apache.kerby"             % "kerby-asn1"          % V.kerbyAsn1
  val otelApi       = "io.opentelemetry"             % "opentelemetry-api"   % V.otelApi

  // Named to keep the jackson family on one version, rather than for security. iglu-scala-client
  // and schema-ddl bring an older jackson-dataformat-yaml (via json-schema-validator), and Hadoop's
  // YARN client an older jackson-jaxrs-json-provider; naming that pulls jackson-jaxrs-base and
  // jackson-module-jaxb-annotations up alongside it.
  val jacksonYaml      = "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml"     % V.jackson
  val jacksonJaxrsJson = "com.fasterxml.jackson.jaxrs"      % "jackson-jaxrs-json-provider" % V.jackson

  // Test only
  val specs2            = "org.specs2"    %% "specs2-core"                % V.specs2
  val catsEffectSpecs2  = "org.typelevel" %% "cats-effect-testing-specs2" % V.catsEffectSpecs2
  val catsEffectTestkit = "org.typelevel" %% "cats-effect-testkit"        % V.catsEffect

  // Compiler plugins
  val betterMonadicFor = "com.olegpy" %% "better-monadic-for" % V.betterMonadicFor

  // Security overrides. An entry is needed only while it still evicts something: once the upstream
  // catches up, delete it. To check, drop the line and compare the resolved runtime classpath
  // before and after; reading the dependency tree for eviction markers is unreliable, because sbt
  // truncates long lines. They are appended to coreDependencies, so every app picks them up through
  // its dependency on core.
  //
  // hadoop-client brings in bcprov-jdk18on, nimbus-jose-jwt (via hadoop-auth) and netty-all. netty-all's
  // POM names every Netty module at its own version, so it lifts the whole family, including the
  // modules the Azure SDK brings into the Kafka app. parquet4s brings in parquet-hadoop, and naming
  // it pulls the rest of the Parquet family up alongside; parquet-hadoop in turn brings aircompressor.
  // guava arrives from the Databricks SDK, the Google auth and HTTP clients, guice and hadoop-common;
  // hadoop-common and the YARN modules also bring hadoop-shaded-guava (a relocated guava) and jline;
  // hadoop-auth brings kerby-asn1 (via kerb-core and kerby-pkix). opentelemetry-api arrives only in the
  // Pub/Sub app (from google-cloud-pubsub), so its pin sits in pubsubDependencies rather than here.
  val securityOverrides = Seq(
    bouncycastle,
    nimbusJoseJwt,
    nettyAll,
    parquetHadoop,
    aircompressor,
    guava,
    shadedGuava,
    jline,
    kerbyAsn1
  )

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
    jacksonYaml,
    jacksonJaxrsJson,
    specs2            % Test,
    catsEffectSpecs2  % Test,
    catsEffectTestkit % Test,
    slf4j             % Test,
    log4jOverSlf4j    % Test
  ) ++ securityOverrides

  val kafkaDependencies = Seq(
    kafka,
    azureIdentity,
    slf4j            % Runtime,
    log4jOverSlf4j   % Runtime,
    jaxb             % Runtime,
    specs2           % Test,
    catsEffectSpecs2 % Test
  )

  val pubsubDependencies = Seq(
    pubsub,
    otelApi,
    jaxb             % Runtime,
    slf4j            % Runtime,
    log4jOverSlf4j   % Runtime,
    specs2           % Test,
    catsEffectSpecs2 % Test
  )

  val kinesisDependencies = Seq(
    kinesis,
    jaxb             % Runtime,
    slf4j            % Runtime,
    log4jOverSlf4j   % Runtime,
    stsSdk2          % Runtime,
    specs2           % Test,
    catsEffectSpecs2 % Test
  )

}
