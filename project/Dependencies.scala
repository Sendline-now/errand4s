import sbt.*

object Dependencies {

  object Versions {
    val scala3     = "3.9.0"
    val scala3Next = "3.10.1"

    val mongo4s   = "8.0.1"
    val metrics4s = "3.0.0"
    val logging4s = "7.2.1"
    val bridge4s  = "1.0.1"

    val catsEffect3       = "3.7.2"
    val catsEffectTesting = "1.8.0"

    val zio = "2.1.28"

    val kyo = "1.0.0-RC7"

    val rapid = "2.10.0"

    val ox = "1.1.3"

    val testcontainers = "2.0.5"

    val mongoDriver = "5.17.0"
    val jobrunr     = "9.1.1"
    val jackson     = "2.23.1"
    val medeia      = "1.0.10"

    val scalatest = "3.2.20"
  }

  object Bridge4s {
    val core  = "now.sendline" %% "bridge4s-core"  % Versions.bridge4s
    val cats  = "now.sendline" %% "bridge4s-cats"  % Versions.bridge4s
    val zio   = "now.sendline" %% "bridge4s-zio"   % Versions.bridge4s
    val kyo   = "now.sendline" %% "bridge4s-kyo"   % Versions.bridge4s
    val rapid = "now.sendline" %% "bridge4s-rapid" % Versions.bridge4s
    val ox    = "now.sendline" %% "bridge4s-ox"    % Versions.bridge4s
  }

  object Mongo4s {
    val core  = "now.sendline" %% "mongo4s-core"  % Versions.mongo4s
    val cats  = "now.sendline" %% "mongo4s-cats"  % Versions.mongo4s
    val zio   = "now.sendline" %% "mongo4s-zio"   % Versions.mongo4s
    val kyo   = "now.sendline" %% "mongo4s-kyo"   % Versions.mongo4s
    val rapid = "now.sendline" %% "mongo4s-rapid" % Versions.mongo4s
    val ox    = "now.sendline" %% "mongo4s-ox"    % Versions.mongo4s
  }

  object Metrics4s {
    val core       = "now.sendline" %% "metrics4s-core"       % Versions.metrics4s
    val cats       = "now.sendline" %% "metrics4s-cats"       % Versions.metrics4s
    val prometheus = "now.sendline" %% "metrics4s-prometheus" % Versions.metrics4s
    val grafana    = "now.sendline" %% "metrics4s-grafana"    % Versions.metrics4s
    val testkit    = "now.sendline" %% "metrics4s-testkit"    % Versions.metrics4s
  }

  object Logging4s {
    val core = "now.sendline" %% "logging4s-core" % Versions.logging4s
    val cats = "now.sendline" %% "logging4s-cats" % Versions.logging4s
  }

  object Cats {
    val catsEffect3        = "org.typelevel" %% "cats-effect"                   % Versions.catsEffect3
    val catsEffect3Testing = "org.typelevel" %% "cats-effect-testing-scalatest" % Versions.catsEffectTesting
  }

  object Zio {
    val zio = "dev.zio" %% "zio" % Versions.zio
  }

  object Benchmarks {
    val mongo4sMedeia = "now.sendline"                  %% "mongo4s-bson-medeia"     % Versions.mongo4s
    val medeia        = "de.megaera"                    %% "medeia"                  % Versions.medeia
    val driverSync    = "org.mongodb"                    % "mongodb-driver-sync"     % Versions.mongoDriver
    val jobrunr       = "org.jobrunr"                    % "jobrunr"                 % Versions.jobrunr
    val jackson       = "com.fasterxml.jackson.core"     % "jackson-databind"        % Versions.jackson
    val jacksonTime   = "com.fasterxml.jackson.datatype" % "jackson-datatype-jsr310" % Versions.jackson
  }

  object Kyo {
    val kyoCore = ("io.getkyo" %% "kyo-core" % Versions.kyo).excludeAll(ExclusionRule("org.openjdk.jmh"))
    val kyoData = ("io.getkyo" %% "kyo-data" % Versions.kyo).excludeAll(ExclusionRule("org.openjdk.jmh"))
  }

  object Rapid {
    val rapidCore = "com.outr" %% "rapid-core" % Versions.rapid
  }

  object Ox {
    val core = "com.softwaremill.ox" %% "core" % Versions.ox
  }

  object IntegrationTesting {
    val testcontainersMongo = "org.testcontainers" % "testcontainers-mongodb" % Versions.testcontainers % Test
  }

  object Testing {
    val scalatest = "org.scalatest" %% "scalatest" % Versions.scalatest % Test

    val all: Seq[ModuleID] = Seq(scalatest)
  }

}
