ThisBuild / scalaVersion := "2.12.17"
ThisBuild / version := "1.0.0"
ThisBuild / organization := "com.sparklearn"

val sparkVersion = "3.3.2"
val breezeVersion = "2.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "Spark-scala",
    libraryDependencies ++= Seq(
      // Apache Spark
      "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
      "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
      "org.apache.spark" %% "spark-streaming" % sparkVersion % "provided",
      "org.apache.spark" %% "spark-mllib" % sparkVersion % "provided",

      // Breeze - Numerical Processing (Linear Algebra, Stats, Optimization)
      "org.scalanlp" %% "breeze" % breezeVersion,
      "org.scalanlp" %% "breeze-viz" % breezeVersion,


      // Testing
      "org.scalatest" %% "scalatest" % "3.2.15" % Test
    ),
    // Resolvers
    resolvers += "Sonatype OSS" at "https://oss.sonatype.org/content/repositories/releases",
    // Handle version conflicts
    libraryDependencySchemes += "org.scala-lang.modules" %% "scala-xml" % VersionScheme.Always,
    assembly / mainClass := Some("com.sparklearn.Main"),
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case "reference.conf" => MergeStrategy.concat
      case x => MergeStrategy.first
    }
  )
