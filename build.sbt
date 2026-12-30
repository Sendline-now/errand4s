import Dependencies.Versions
import com.typesafe.tools.mima.plugin.MimaKeys.mimaPreviousArtifacts

lazy val binaryCompatibleWith = Set("1.0.0")

lazy val requiredJdk = 25

lazy val checkedJdk: Int = {
  val running = sys.props.getOrElse("java.specification.version", "unknown")
  val major   = running.split('.').headOption.flatMap(_.toIntOption).getOrElse(0)

  if (major < requiredJdk) {
    sys.error(
      s"errand4s requires JDK $requiredJdk or newer; this build is running on JDK $running. " +
        "kyo ships Java 25 class files, so errand4s-kyo cannot be compiled by an older JDK. " +
        "Point JAVA_HOME at a JDK 25 install (`cs java --jvm 25`, or `brew install openjdk@25`) and retry."
    )
  }

  major
}

Global / onLoad := {
  val _ = checkedJdk
  (Global / onLoad).value
}

lazy val olderJdk: Option[File] = sys.env.get("ERRAND4S_TEST_JAVA_HOME").map(file)

lazy val olderJdkSettings = olderJdk.toSeq.flatMap { home =>
  Seq(
    Test / fork          := true,
    Test / javaHome      := Some(home),
    Test / baseDirectory := (LocalRootProject / baseDirectory).value,
    Test / testOptions += Tests.Filter(suite => !suite.startsWith("errand4s.runtime.kyo.")),
  )
}

lazy val sourceLevel = settingKey[String]("Scala -source level the build compiles against")

lazy val commonSettings = olderJdkSettings ++ Seq(
  organization           := "now.sendline",
  organizationName       := "Sendline",
  organizationHomepage   := Some(uri("https://oss.sendline.now/")),
  homepage               := Some(uri("https://oss.sendline.now/errand4s/")),
  description            := "Durable jobs and a transactional outbox for Scala 3 on MongoDB",
  version                := "1.1.0",
  versionScheme          := Some("semver-spec"),
  scalaVersion           := Versions.scala3,
  parallelExecution      := true,
  publishMavenStyle      := true,
  Test / publishArtifact := false,
  licenses               := List(License.Apache2),
  pomIncludeRepository   := { _ => false },
  publishTo              := localStaging.value,
  scmInfo                := Some(
    ScmInfo(
      uri("https://github.com/sendline-now/errand4s"),
      "git@github.com:sendline-now/errand4s.git",
    )
  ),
  developers             := List(
    Developer(
      "shadowsmind",
      "Alexandr Oshlakov",
      "shadowsmind.dev@gmail.com",
      uri("https://github.com/shadowsmind"),
    )
  ),
  libraryDependencies ++= Dependencies.Testing.all,
  exportJars             := false,
  sourceLevel            := "3.9",
  scalacOptions ++= Seq(
    "-encoding",
    "UTF-8",
    "-java-output-version",
    "17",
    s"-source:${sourceLevel.value}",
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xcheck-macros",
    "-Wunused:all",
    "-Wvalue-discard",
    "-WunstableInlineAccessors",
    "-Wshadow:all",
    "-Winfer-union",
    "-Wimplausible-patterns",
    "-Wrecurse-with-default",
  ),
  scalacOptions += "-Wconf:msg=@nowarn annotation does not suppress any warnings:s",
  scalacOptions ++= (if (sourceLevel.value == "future") Nil else Seq("-Werror")),
  credentials ++= Seq(Path.userHome / ".sbt" / "sonatype_credentials").filter(_.isFile).map(Credentials(_)),
  mimaPreviousArtifacts  := binaryCompatibleWith.map(organization.value %% moduleName.value % _),
)

lazy val unpublished = Seq(
  publish / skip        := true,
  mimaPreviousArtifacts := Set.empty,
)

lazy val core = project
  .in(file("core"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-core",
    libraryDependencies += Dependencies.Bridge4s.core,
  )

lazy val cats = project
  .in(file("runtime/cats"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-cats",
    libraryDependencies ++= Seq(
      Dependencies.Bridge4s.cats,
      Dependencies.Cats.catsEffect3,
      Dependencies.Cats.catsEffect3Testing % Test,
    ),
  )
  .dependsOn(core)

lazy val zio = project
  .in(file("runtime/zio"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-zio",
    libraryDependencies += Dependencies.Bridge4s.zio,
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val kyo = project
  .in(file("runtime/kyo"))
  .settings(commonSettings)
  .settings(
    name                  := "errand4s-kyo",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies += Dependencies.Bridge4s.kyo,
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val rapid = project
  .in(file("runtime/rapid"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-rapid",
    libraryDependencies += Dependencies.Bridge4s.rapid,
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val ox = project
  .in(file("runtime/ox"))
  .settings(commonSettings)
  .settings(
    name                  := "errand4s-ox",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Seq(Dependencies.Bridge4s.ox, Dependencies.Ox.core),
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val testkit = project
  .in(file("testkit"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-testkit",
    libraryDependencies ++= Seq(
      Dependencies.Cats.catsEffect3        % Test,
      Dependencies.Cats.catsEffect3Testing % Test,
      Dependencies.Zio.zio                 % Test,
      Dependencies.Rapid.rapidCore         % Test,
    ),
  )
  .dependsOn(core, cats % Test)

lazy val mongo = project
  .in(file("mongo"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-mongo4s",
    libraryDependencies ++= Seq(
      Dependencies.Mongo4s.core,
      Dependencies.Mongo4s.cats            % Test,
      Dependencies.Cats.catsEffect3Testing % Test,
      Dependencies.Kyo.kyoCore             % Test,
    ),
  )
  .dependsOn(core, testkit % Test, cats % Test, zio % Test, kyo % Test, rapid % Test, ox % Test)

lazy val metrics4sIntegration = project
  .in(file("metrics4s"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-metrics4s",
    libraryDependencies ++= Seq(
      Dependencies.Metrics4s.core,
      Dependencies.Metrics4s.cats          % Test,
      Dependencies.Metrics4s.prometheus    % Test,
      Dependencies.Metrics4s.testkit       % Test,
      Dependencies.Cats.catsEffect3        % Test,
      Dependencies.Cats.catsEffect3Testing % Test,
    ),
  )
  .dependsOn(core, testkit % Test, cats % Test)

lazy val grafana = project
  .in(file("grafana"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-metrics4s-grafana",
    libraryDependencies ++= Seq(
      Dependencies.Metrics4s.grafana,
      Dependencies.Metrics4s.testkit % Test,
      Dependencies.Cats.catsEffect3  % Test,
    ),
  )
  .dependsOn(metrics4sIntegration, core)

lazy val logging4sIntegration = project
  .in(file("logging4s"))
  .settings(commonSettings)
  .settings(
    name := "errand4s-logging4s",
    libraryDependencies ++= Seq(
      Dependencies.Logging4s.core,
      Dependencies.Logging4s.cats % Test,
    ),
  )
  .dependsOn(core, testkit % Test, cats % Test)

lazy val it = project
  .in(file("it"))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name                      := "errand4s-it",
    scalaVersion              := Versions.scala3Next,
    sourceLevel               := "3.10",
    Test / fork               := true,
    Test / testForkedParallel := false,
    Test / envVars            := Def.uncached {
      Seq("DOCKER_HOST", "ERRAND4S_MONGO_IMAGE").flatMap(name => sys.env.get(name).map(name -> _)).toMap
    },
    libraryDependencies ++= Seq(
      Dependencies.Mongo4s.cats,
      Dependencies.Mongo4s.zio,
      Dependencies.Mongo4s.kyo,
      Dependencies.Mongo4s.rapid,
      Dependencies.Mongo4s.ox,
      Dependencies.Cats.catsEffect3,
      Dependencies.Cats.catsEffect3Testing,
      Dependencies.IntegrationTesting.testcontainersMongo,
      Dependencies.Benchmarks.jobrunr     % Test,
      Dependencies.Benchmarks.driverSync  % Test,
      Dependencies.Benchmarks.jackson     % Test,
      Dependencies.Benchmarks.jacksonTime % Test,
    ),
  )
  .dependsOn(core, mongo, cats, zio, kyo, rapid, ox, testkit)

lazy val examples = project
  .in(file("examples"))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name := "errand4s-examples",
    libraryDependencies ++= Seq(
      Dependencies.Cats.catsEffect3,
      Dependencies.Mongo4s.cats,
      Dependencies.Mongo4s.zio,
      Dependencies.Kyo.kyoCore,
      Dependencies.Rapid.rapidCore,
    ),
  )
  .dependsOn(core, mongo, cats, zio, kyo, rapid, ox, testkit)

lazy val benchmarks = project
  .in(file("benchmarks"))
  .enablePlugins(JmhPlugin)
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name := "errand4s-benchmarks",
    Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value),
    libraryDependencies ++= Seq(
      Dependencies.Benchmarks.mongo4sMedeia,
      Dependencies.Benchmarks.medeia,
    ),
  )
  .dependsOn(core, mongo)

lazy val clientBenchmarks = project
  .in(file("benchmarks/client"))
  .enablePlugins(JmhPlugin)
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name := "errand4s-client-benchmarks",
    Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value),
    libraryDependencies ++= Seq(
      Dependencies.Cats.catsEffect3,
      Dependencies.Mongo4s.cats,
      Dependencies.Mongo4s.zio,
      Dependencies.Mongo4s.kyo,
      Dependencies.Mongo4s.rapid,
      Dependencies.Mongo4s.ox,
      Dependencies.Benchmarks.driverSync,
      Dependencies.Benchmarks.jobrunr,
      Dependencies.Benchmarks.jackson,
      Dependencies.Benchmarks.jacksonTime,
    ),
  )
  .dependsOn(benchmarks, core, mongo, cats, zio, kyo, rapid, ox, testkit)

lazy val root = project
  .in(file("."))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name := "errand4s",
  )
  .aggregate(core, cats, zio, kyo, rapid, ox, testkit, mongo, metrics4sIntegration, grafana, logging4sIntegration, examples, benchmarks, clientBenchmarks)
