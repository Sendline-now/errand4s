package errand4s.it

import scala.concurrent.duration.*

import org.bson.BsonValue
import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec
import com.mongodb.reactivestreams.client.ClientSession

import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.testkit.ConformanceSuite
import errand4s.mongo.{MongoErrands, MongoErrandsConfig}

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

abstract class MongoConformanceItSpec(server: String, mongoUrl: => String) extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private def runSuite(config: MongoErrandsConfig): IO[List[String]] =
    val databaseName = s"errand4s_conf_${RunIds.newId().value.take(8)}"
    MongoClientResource.fromConnectionString[IO](mongoUrl).use { client =>
      client.getDatabase(databaseName).flatMap { database =>
        MongoErrands.create[IO, CatsStream[IO]](database, config).flatMap { errands =>
          val suite = ConformanceSuite[IO, ClientSession, Letter](
            errands,
            duration => IO.sleep(duration),
            List(Letter("user@example.com", "welcome")),
            summon[Codec[Letter, BsonValue]],
            100.millis,
            config.keyScope,
            config.retention,
            config.deadRetention,
            config.dropPayloadOnFinish,
          )(using summon[Effect[IO]], TxContext.none)
          suite.run.guaranteeCase(_ => database.drop)
        }
      }
    }

  s"MongoErrands on $server" should {
    "pass the shared conformance suite in the pending-only scope" in {
      runSuite(MongoErrandsConfig.default).map(failures => failures shouldBe empty)
    }

    "pass the shared conformance suite in the strict scope" in {
      runSuite(MongoErrandsConfig.default.withKeyScope(KeyScope.PendingAndRunning)).map(failures => failures shouldBe empty)
    }

    "pass the shared conformance suite with a short retention, deadRetention and dropPayloadOnFinish" in {
      val config = MongoErrandsConfig.default.withRetention(2.hours).withDeadRetention(2.days).withDropPayloadOnFinish
      runSuite(config).map(failures => failures shouldBe empty)
    }
  }

final class StandaloneConformanceItSpec extends MongoConformanceItSpec("a standalone server", MongoServer.standalone)

final class ReplicaSetConformanceItSpec extends MongoConformanceItSpec("a replica set", MongoServer.replicaSet)
