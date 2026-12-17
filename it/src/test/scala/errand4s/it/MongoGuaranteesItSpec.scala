package errand4s.it

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.concurrent.duration.*

import org.bson.BsonDocument
import cats.effect.IO
import cats.syntax.traverse.*
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec
import cats.effect.testing.scalatest.AsyncIOSpec

import mongo4s.{MongoClient, MongoDatabase, RsBridge}
import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.mongo.MongoErrands

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

final class MongoGuaranteesItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private type Client   = MongoClient[IO, CatsStream[IO]]
  private type Database = MongoDatabase[IO, CatsStream[IO]]
  private type Store    = MongoErrands[IO, CatsStream[IO]]

  private val letter = Errand[Letter]("letter")

  private def withStore[A](url: String)(test: (Client, Database, Store) => IO[A]): IO[A] =
    MongoClientResource.fromConnectionString[IO](url).use { client =>
      client.getDatabase(s"errand4s_it_${RunIds.newId().value.take(8)}").flatMap { database =>
        MongoErrands.create[IO, CatsStream[IO]](database).flatMap(test(client, database, _)).guarantee(database.drop)
      }
    }

  private def command(database: Database, json: String): IO[BsonDocument] =
    summon[RsBridge[IO, CatsStream[IO]]].one(database.underlying.runCommand(BsonDocument.parse(json), classOf[BsonDocument]))

  private def waitFor(condition: IO[Boolean], within: FiniteDuration = 10.seconds): IO[Boolean] =
    condition.flatMap { met =>
      if met || within <= Duration.Zero then IO.pure(met) else IO.sleep(20.millis) *> waitFor(condition, within - 20.millis)
    }

  "A keyed enqueue in a transaction" should {
    "keep the pending run from being taken until the commit, so its handler reads what was committed" in {
      withStore(MongoServer.replicaSet) { (client, _, errands) =>
        val taken = AtomicBoolean(false)
        for
          first            <- errands.enqueueAuto(letter(Letter("a", "one")), key = "feed:1")
          (joined, taking) <- client.withTransaction {
                                for
                                  joined <- errands.enqueue(letter(Letter("a", "two")), key = "feed:1")
                                  taking <- errands.take(1, Set("letter"), WorkerId("w"), 30.seconds, includeExpired = false).guarantee(IO(taken.set(true))).start
                                  _      <- IO.sleep(500.millis)
                                  _       = taken.get shouldBe false
                                yield (joined, taking)
                              }
          claims           <- taking.joinWithNever
        yield
          joined shouldBe Enqueued.AlreadyQueued(first.id)
          claims.map(_.id) shouldBe List(first.id)
      }
    }

    "keep a run enqueued again by its id from being taken until the commit, as a keyed one" in {
      withStore(MongoServer.replicaSet) { (client, _, errands) =>
        val taken = AtomicBoolean(false)
        val id    = RunId("letter:in-transaction")
        for
          first            <- errands.enqueueAuto(letter(Letter("a", "one")), id = id)
          (joined, taking) <- client.withTransaction {
                                for
                                  joined <- errands.enqueue(letter(Letter("a", "two")), id = id)
                                  taking <- errands.take(1, Set("letter"), WorkerId("w"), 30.seconds, includeExpired = false).guarantee(IO(taken.set(true))).start
                                  _      <- IO.sleep(500.millis)
                                  _       = taken.get shouldBe false
                                yield (joined, taking)
                              }
          claims           <- taking.joinWithNever
        yield
          first shouldBe Enqueued.Queued(id)
          joined shouldBe Enqueued.AlreadyQueued(id)
          claims.map(_.id) shouldBe List(id)
      }
    }

    "not wake the Runners of this process before the commit" in {
      withStore(MongoServer.replicaSet) { (client, _, errands) =>
        val woken        = AtomicInteger(0)
        val registration = LocalWakeup.register(errands, () => woken.incrementAndGet(): Unit)
        val program      =
          for
            _ <- client.withTransaction(errands.enqueue(letter(Letter("a", "one"))))
            _  = woken.get shouldBe 0
            _ <- errands.enqueueAuto(letter(Letter("b", "two")))
            _  = woken.get shouldBe 1
          yield succeed
        program.guarantee(IO(registration.close()))
      }
    }
  }

  "take" should {
    "hand over the runs it has claimed when the next claim fails" in {
      withStore(MongoServer.standalone) { (client, _, errands) =>
        client.getDatabase("admin").flatMap { admin =>
          val failing =
            """{configureFailPoint: "failCommand", mode: {skip: 2}, data: {failCommands: ["findAndModify"], errorCode: 96, closeConnection: false}}"""
          val program =
            for
              _      <- List.tabulate(5)(index => Letter("a", index.toString)).traverse(payload => errands.enqueueAuto(letter(payload)))
              _      <- command(admin, failing)
              claims <- errands.take(5, Set("letter"), WorkerId("w"), 30.seconds, includeExpired = false)
            yield claims should have size 2
          program.guarantee(command(admin, """{configureFailPoint: "failCommand", mode: "off"}""").void)
        }
      }
    }
  }

  "A schedule whose rule cannot be read" should {
    "be named in an event, and not stop the others" in {
      withStore(MongoServer.standalone) { (_, database, errands) =>
        val told   = AtomicBoolean(false)
        val calls  = AtomicInteger(0)
        val good   = Errand[Unit]("good")
        val runner = Runner(errands)
          .handle(good)(_ => IO(calls.incrementAndGet(): Unit))
          .handle(Errand[Unit]("broken"))(_ => IO.unit)
          .pollEvery(50.millis)
          .onEvent {
            case RunnerEvent.PollFailed(error: UnreadableSchedules) => IO(told.set(error.schedules == List(ScheduleId("broken"))))
            case _                                                  => IO.unit
          }
        for
          _     <- errands.scheduleUnitAuto(Errand[Unit]("broken"), Every(100.millis), id = Some(ScheduleId("broken")))
          _     <- errands.scheduleUnitAuto(good, Every(100.millis), id = Some(ScheduleId("good")))
          _     <- command(database, """{update: "errand_schedules", updates: [{q: {_id: "broken"}, u: {$set: {rule: {kind: "lunar"}}}}]}""")
          fiber <- runner.run.start
          met   <- waitFor(IO(told.get && calls.get > 0))
          _     <- fiber.cancel
        yield met shouldBe true
      }
    }
  }

  "findByKey" should {
    "be answered from an index" in {
      withStore(MongoServer.standalone) { (_, database, errands) =>
        for
          _       <- errands.enqueueAuto(letter(Letter("a", "one")), key = "k")
          explain <- command(
                       database,
                       """{explain: {find: "errand_runs", filter: {name: "letter", key: "k"}, sort: {createdAt: -1, _id: -1}, limit: 1}, verbosity: "queryPlanner"}"""
                     )
        yield
          explain.toJson should include("by_key")
          explain.toJson should not include "COLLSCAN"
      }
    }
  }
