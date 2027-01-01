ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "3.3.8"

lazy val root = (project in file("."))
  .enablePlugins(SbtTwirl)
  .settings(
    name := "scala-dht",
    Compile / mainClass := Some("app"),
    assembly / mainClass := Some("app"),
    assembly / assemblyJarName := "scala-dht.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("reference.conf")           => MergeStrategy.concat
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", "MANIFEST.MF")  => MergeStrategy.discard
      case x if x.endsWith("module-info.class") => MergeStrategy.discard
      case x if x.endsWith(".SF") || x.endsWith(".DSA") || x.endsWith(".RSA") =>
        MergeStrategy.discard
      case _ => MergeStrategy.first
    },
    libraryDependencies ++= Seq(
      "org.playframework" %% "play" % "3.0.12",
      "org.playframework" %% "play-netty-server" % "3.0.12",
      "org.playframework.twirl" %% "twirl-api" % "2.0.9",
      "org.xerial" % "sqlite-jdbc" % "3.46.1.3",
      "org.slf4j" % "slf4j-nop" % "2.0.13",
      "org.scalatest" %% "scalatest" % "3.2.17" % Test,
      "org.scalacheck" %% "scalacheck" % "1.17.0" % Test
    )
  )
