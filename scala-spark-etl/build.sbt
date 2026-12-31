ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "local.etl"

lazy val root = (project in file("."))
  .settings(
    name := "scala-spark-etl",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "4.3.0",
      "com.mysql" % "mysql-connector-j" % "26.10.0"
    ),
    Compile / run / fork := true
  )

