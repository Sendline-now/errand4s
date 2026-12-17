package errand4s.it

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.concurrent.duration.*

import cats.effect.IO
import cats.syntax.parallel.*
import org.bson.{BsonDocument, BsonString, BsonValue}
import org.scalatest.wordspec.AsyncWordSpec
import com.mongodb.client.model.IndexOptions
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec

import mongo4s.{MongoClient, MongoDatabase, RsBridge}
import mongo4s.bson.direct.WireCodec
import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.mongo.{MongoErrands, MongoErrandsConfig, MongoInstances}

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

final case class Letter(to: String, template: String) derives WireCodec

abstract class MongoErrandsItSpec(server: String, mongoUrl: => String) extends AsyncWordSpec, AsyncIOSpec, Matchers:

  private def withStore[A](
      keyScope: KeyScope = KeyScope.Pending
  )(run: (MongoClient[IO, CatsStream[IO]], MongoDatabase[IO, CatsStream[IO]], MongoErrands[IO, CatsStream[IO]]) => IO[A]): IO[A] =
    val databaseName = s"errand4s_it_${RunIds.newId().value.take(8)}"
    MongoClientResource.fromConnectionString[IO](mongoUrl).use { client =>
      client.getDatabase(databaseName).flatMap { database =>
        MongoErrands.create[IO, CatsStream[IO]](database, keyScope = keyScope).flatMap { errands =>
          run(client, database, errands).guaranteeCase { case _ =>
            database.drop
          }
        }
      }
    }

  private val letter: Errand[Letter] =
    Errand[Letter]("send-letter").retry(Backoff.exponential(1.second), attempts = 3)

  s"MongoErrands on $server" should {
    "round-trip a WireCodec payload, compute after with server time and keep dollar strings literal" in {
      val payload = Letter("$state", "$$secret-$100")
      withStore() { (_, _, errands) =>
        for
          enqueued  <- errands.enqueueAuto(letter(payload), after = 150.millis, key = "$100-key")
          _         <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false).map(taken => taken shouldBe empty)
          duplicate <- errands.enqueueAuto(letter(payload), key = "$100-key")
          _          = duplicate shouldBe Enqueued.AlreadyQueued(enqueued.id)
          _         <- IO.sleep(250.millis)
          taken     <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
          _          = taken.map(_.id) shouldBe List(enqueued.id)
          decoded    = summon[Codec[Letter, BsonValue]].decode(taken.head.payload)
          _          = decoded shouldBe Right(payload)
          _         <- errands.finish(taken.head)
          inspected <- errands.inspect(enqueued.id)
          _          = inspected.map(_.state) shouldBe Some(RunState.Done)
        yield succeed
      }
    }

    "let a new pending run of the same key start while an older one is running in the default scope" in {
      withStore() { (_, _, errands) =>
        for
          first        <- errands.enqueueAuto(letter(Letter("a", "one")), key = "feed:42")
          taken        <- errands.take(1, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false).map(_.head)
          fresh        <- errands.enqueueAuto(letter(Letter("b", "two")), key = "feed:42")
          _             = fresh shouldBe Enqueued.Queued(fresh.id)
          _             = fresh.id should not be first.id
          pendingAgain <- errands.enqueueAuto(letter(Letter("c", "three")), key = "feed:42")
          _             = pendingAgain shouldBe Enqueued.AlreadyQueued(fresh.id)
          _            <- errands.finish(taken)
        yield succeed
      }
    }

    "block a running key in the strict scope" in {
      withStore(KeyScope.PendingAndRunning) { (_, _, errands) =>
        for
          first     <- errands.enqueueAuto(letter(Letter("a", "one")), key = "feed:42")
          taken     <- errands.take(1, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false).map(_.head)
          duplicate <- errands.enqueueAuto(letter(Letter("b", "two")), key = "feed:42")
          _          = duplicate shouldBe Enqueued.AlreadyQueued(first.id, RunState.Running)
          _         <- errands.finish(taken)
        yield succeed
      }
    }

    "reclaim an expired lease with the next token and return the attempt on returnNow" in {
      withStore() { (_, _, errands) =>
        val once = Errand[Unit]("one").retry(Backoff.fixed(1.second), attempts = 1)
        for
          _          <- errands.enqueueAuto(once(()))
          firstClaim <- errands.take(1, Set("one"), WorkerId("w1"), 1.second, includeExpired = true).map(_.head)
          _          <- errands.returnNow(firstClaim)
          again      <- errands.take(1, Set("one"), WorkerId("w1"), 1.second, includeExpired = true)
          _           = again.map(_.attempt) shouldBe List(1)
          _           = again.map(_.leaseToken) shouldBe List(2L)
          _          <- errands.finish(again.head)
          third      <- errands.enqueueAuto(letter(Letter("x", "y")), key = "k")
          claim      <- errands.take(1, Set("send-letter"), WorkerId("w1"), 100.millis, includeExpired = false).map(_.head)
          _          <- IO.sleep(200.millis)
          reclaimed  <- errands.take(1, Set("send-letter"), WorkerId("w2"), 5.seconds, includeExpired = true)
          _           = reclaimed.map(_.attempt) shouldBe List(2)
          late       <- errands.finish(claim)
          _           = late shouldBe LeaseResult.Late
          _          <- errands.finish(reclaimed.head)
          done       <- errands.inspect(third.id)
          _           = done.map(_.state) shouldBe Some(RunState.Done)
          stats      <- errands.stats
          _           = stats.dead shouldBe 0L
        yield succeed
      }
    }

    "run a handler, keep the run id, and report its stats" in {
      withStore() { (_, _, errands) =>
        val seen   = new AtomicInteger(0)
        val runner = Runner(errands)
          .handle(letter) { _ =>
            IO(seen.incrementAndGet(): Unit).map(_ => ())
          }
          .pollEvery(30.millis)
          .reclaimEvery(100.millis)
        for
          id    <- errands.enqueueAuto(letter(Letter("to", "welcome"))).map(_.id)
          fiber <- runner.run.start
          done  <- waitUntil(errands.inspect(id).map(_.exists(_.state == RunState.Done)))
          _      = done shouldBe true
          _     <- fiber.cancel
          _      = seen.get() shouldBe 1
          stats <- errands.stats
          _      = stats.ready shouldBe 0L
        yield succeed
      }
    }

    "drive an Every schedule through advanceSchedules and unschedule" in {
      withStore() { (_, _, errands) =>
        val tick = Errand[Unit]("tick")
        for
          scheduleId <- errands.scheduleUnitAuto(tick, Every(80.millis), id = Some(ScheduleId("fast")))
          _           = scheduleId shouldBe ScheduleId("fast")
          _          <- IO.sleep(200.millis)
          first      <- errands.advanceSchedules(Set("tick"), 50.millis)
          _           = first shouldBe 1
          stats      <- errands.stats
          _           = stats.ready should be > 0L
          removed    <- errands.unscheduleAuto(ScheduleId("fast"))
          _           = removed shouldBe Change.Unscheduled
          again      <- errands.unscheduleAuto(ScheduleId("fast"))
          _           = again shouldBe Change.NotFound
        yield succeed
      }
    }

    "fail a transactional enqueue on a standalone server with a clear error and still auto-commit outside one" in {
      val databaseName = s"errand4s_it_${RunIds.newId().value.take(8)}"
      MongoClientResource.fromConnectionString[IO](mongoUrl).use { client =>
        client.getDatabase(databaseName).flatMap { database =>
          MongoErrands
            .create[IO, CatsStream[IO]](database)
            .flatMap { errands =>
              val transaction = new TxContext[com.mongodb.reactivestreams.client.ClientSession]:
                def transaction: Option[com.mongodb.reactivestreams.client.ClientSession] =
                  Some(null)
              for
                _     <- errands.enqueueAuto(letter(Letter("ok", "auto-commit")))
                taken <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
                _      = taken.size shouldBe 1
                _     <- errands.finish(taken.head)
                _     <-
                  if errands.supportsTransactions then IO.unit
                  else
                    errands
                      .enqueue(letter(Letter("no", "transaction")))(using
                        summon[Effect[IO]],
                        summon[Codec[Letter, BsonValue]],
                        transaction,
                      )
                      .attempt
                      .map { failed =>
                        failed.isLeft shouldBe true
                        failed.left.toOption.flatMap(error => Option(error.getMessage)).getOrElse("") should include("replica set")
                      }
              yield succeed
            }
            .guaranteeCase(_ => database.drop)
        }
      }
    }

    "join client.withTransaction on a replica set and roll back with it" in {
      withStore() { (client, _, errands) =>
        if !errands.supportsTransactions then
          val transaction = new TxContext[com.mongodb.reactivestreams.client.ClientSession]:
            def transaction: Option[com.mongodb.reactivestreams.client.ClientSession] = Some(null)
          errands
            .enqueue(letter(Letter("no", "transaction")))(using
              summon[Effect[IO]],
              summon[Codec[Letter, BsonValue]],
              transaction,
            )
            .attempt
            .map { failed =>
              failed.left.toOption.map(_.getClass.getSimpleName) shouldBe Some("TransactionsUnavailable")
            }
        else
          for
            committed  <- client.withTransaction {
                            errands.enqueue(letter(Letter("commit", "welcome")))
                          }
            _           = committed shouldBe Enqueued.Queued(committed.id)
            taken      <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
            _           = taken.map(_.id) shouldBe List(committed.id)
            _          <- errands.finish(taken.head)
            rolledBack <- client.withTransaction {
                            errands.enqueue(letter(Letter("rollback", "welcome"))) *>
                              IO.raiseError[Unit](new RuntimeException("rollback"))
                          }.attempt
            _           = rolledBack.isLeft shouldBe true
            remaining  <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
            _           = remaining shouldBe empty
          yield succeed
      }
    }

    "allow the store KeyScope setting to change because both key indexes coexist" in {
      val databaseName = s"errand4s_it_${RunIds.newId().value.take(8)}"
      MongoClientResource.fromConnectionString[IO](mongoUrl).use { client =>
        client.getDatabase(databaseName).flatMap { database =>
          MongoErrands
            .create[IO, CatsStream[IO]](database, keyScope = KeyScope.Pending)
            .flatMap { _ =>
              MongoErrands.create[IO, CatsStream[IO]](database, keyScope = KeyScope.PendingAndRunning).attempt.map { result =>
                result.isRight shouldBe true
              }
            }
            .guaranteeCase(_ => database.drop)
        }
      }
    }

    "replace the 0.1 strict key index with the two 0.2 key indexes when the store starts" in {
      val databaseName = s"errand4s_it_${RunIds.newId().value.take(8)}"
      MongoClientResource.fromConnectionString[IO](mongoUrl).use { client =>
        client.getDatabase(databaseName).flatMap { database =>
          val bridge  = summon[RsBridge[IO, CatsStream[IO]]]
          val runs    = database.underlying.getCollection(MongoErrands.DefaultRunsCollection, classOf[BsonDocument])
          val strict  = BsonDocument.parse("""{state: {$in: ["pending", "running"]}, key: {$exists: true}}""")
          val legacy  = IndexOptions().name("unique_key_active").unique(true).partialFilterExpression(strict)
          val program =
            for
              _       <- bridge.unit(runs.createIndex(BsonDocument.parse("{name: 1, key: 1}"), legacy))
              errands <- MongoErrands.create[IO, CatsStream[IO]](database)
              again   <- MongoErrands.create[IO, CatsStream[IO]](database).attempt
              names   <- bridge.list(runs.listIndexes(classOf[BsonDocument])).map(_.map(_.getString("name").getValue))
              _       <- errands.enqueueAuto(letter(Letter("a", "one")), key = "feed:1")
              claim   <- errands.take(1, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false).map(_.head)
              second  <- errands.enqueueAuto(letter(Letter("b", "two")), key = "feed:1")
              _       <- errands.finish(claim)
            yield
              again.isRight shouldBe true
              names should contain allOf ("unique_key_pending", "unique_key_strict")
              names should not contain "unique_key_active"
              second.isNew shouldBe true
          program.guarantee(database.drop)
        }
      }
    }

    "unset the payload of a finished run and keep expiresAt on a dead one when the store is configured so" in {
      val databaseName = s"errand4s_it_${RunIds.newId().value.take(8)}"
      val config       = MongoErrandsConfig.default.withDeadRetention(2.days).withDropPayloadOnFinish
      MongoClientResource.fromConnectionString[IO](mongoUrl).use { client =>
        client.getDatabase(databaseName).flatMap { database =>
          val bridge                           = summon[RsBridge[IO, CatsStream[IO]]]
          val runs                             = database.underlying.getCollection(MongoErrands.DefaultRunsCollection, classOf[BsonDocument])
          val once                             = Errand[Letter]("once").retry(Backoff.fixed(0.millis), attempts = 1)
          def raw(id: RunId): IO[BsonDocument] = bridge.one(runs.find(new BsonDocument("_id", new BsonString(id.value))).first())
          val program                          =
            for
              errands <- MongoErrands.create[IO, CatsStream[IO]](database, config)
              done    <- errands.enqueueAuto(once(Letter("a", "done")))
              first   <- errands.take(1, Set("once"), WorkerId("w"), 30.seconds, includeExpired = false).map(_.head)
              _       <- errands.finish(first)
              dead    <- errands.enqueueAuto(once(Letter("b", "dead")))
              second  <- errands.take(1, Set("once"), WorkerId("w"), 30.seconds, includeExpired = false).map(_.head)
              _       <- errands.fail(second, Failure(FailureKind.Permanent, "no"), None)
              doneDoc <- raw(done.id)
              deadDoc <- raw(dead.id)
            yield
              doneDoc.containsKey("payload") shouldBe false
              doneDoc.containsKey("owner") shouldBe false
              doneDoc.containsKey("leaseUntil") shouldBe false
              doneDoc.getDateTime("expiresAt").getValue shouldBe doneDoc.getDateTime("finishedAt").getValue + 7.days.toMillis
              deadDoc.containsKey("payload") shouldBe true
              deadDoc.getDateTime("expiresAt").getValue shouldBe deadDoc.getDateTime("finishedAt").getValue + 2.days.toMillis
          program.guarantee(database.drop)
        }
      }
    }

    "store a payload with the BsonDocumentCodec it has and hand it back to the handler decoded" in {
      import MongoCodecPrioritySpec.Both
      withStore() { (_, database, errands) =>
        val both   = Errand[Both]("both")
        val seen   = new AtomicBoolean(false)
        val runner = Runner(errands).handle(both)(run => IO(seen.set(run.payload == Both("letter"))))
        val runs   = database.underlying.getCollection(MongoErrands.DefaultRunsCollection, classOf[BsonDocument])
        for
          queued  <- errands.enqueueAuto(both(Both("letter")))
          stored  <- summon[RsBridge[IO, CatsStream[IO]]].one(runs.find(new BsonDocument("_id", new BsonString(queued.id.value))).first())
          claimed <- runner.runDue
        yield
          stored.getDocument("payload").getString("viaDocument").getValue shouldBe "letter"
          claimed shouldBe 1
          seen.get() shouldBe true
      }
    }

    "queue one run when fifty enqueues of one id race a worker that takes it" in {
      withStore() { (_, _, errands) =>
        val id                                         = RunId("letter:race")
        val stop                                       = new AtomicBoolean(false)
        def takeLoop(seen: List[Long]): IO[List[Long]] =
          errands.take(1, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false).flatMap { claims =>
            val tokens = seen ++ claims.map(_.leaseToken)
            if stop.get() then IO.pure(tokens) else IO.sleep(1.milli) *> takeLoop(tokens)
          }
        def enqueue(index: Int): IO[Enqueued]          =
          val key = if index % 2 == 0 then "race" else ""
          errands.enqueueAuto(letter(Letter(s"to-$index", "race")), key = key, id = Some(id))
        for
          taker   <- takeLoop(Nil).start
          results <- (1 to 50).toList.parTraverse(enqueue)
          _       <- IO.sleep(50.millis) *> IO(stop.set(true))
          tokens  <- taker.joinWithNever
          stored  <- errands.inspect(id)
        yield
          results.count(_.isNew) shouldBe 1
          results.map(_.id).distinct shouldBe List(id)
          tokens shouldBe List(1L)
          stored.map(_.attempts) shouldBe Some(1)
          stored.map(_.state) shouldBe Some(RunState.Running)
      }
    }
  }

  private def waitUntil(condition: IO[Boolean], attempts: Int = 100): IO[Boolean] =
    condition.flatMap {
      case true  => IO.pure(true)
      case false =>
        if attempts <= 0 then IO.pure(false)
        else IO.sleep(30.millis) *> waitUntil(condition, attempts - 1)
    }

final class StandaloneMongoItSpec extends MongoErrandsItSpec("a standalone server", MongoServer.standalone)

final class ReplicaSetMongoItSpec extends MongoErrandsItSpec("a replica set", MongoServer.replicaSet)
