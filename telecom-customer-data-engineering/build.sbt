ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "local.telecom"

lazy val root = (project in file("."))
  .settings(
    name := "telecom-customer-data-engineering",
    libraryDependencies += "org.apache.spark" %% "spark-sql" % "3.5.8",
    Compile / run / javaOptions ++= Seq(
      "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED"
    ),
    Compile / run / fork := true
  )
