ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "local.etl"

lazy val root = (project in file("."))
  .settings(
    name := "banking-customer-data-engineering",
    libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.3.0",
    Compile / run / fork := true
  )
