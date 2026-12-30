package errand4s.it

import scala.concurrent.duration.*

import mongo4s.{MongoClient, RsBridge}
import mongo4s.bson.direct.WireCodec
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import errand4s.*
import errand4s.mongo.MongoErrands

import errand4s.mongo.MongoInstances.given

final case class Parcel(to: String) derives WireCodec

object MongoRuntimeScenario:
  def waitFor[F[*]](condition: F[Boolean], tries: Int)(using F: Effect[F]): F[Boolean] =
    F.flatMap(condition) { ok =>
      if ok then F.pure(true)
      else if tries <= 0 then F.pure(false)
      else F.flatMap(F.sleep(40.millis))(_ => waitFor(condition, tries - 1))
    }

  def run[F[*], S[*]](client: MongoClient[F, S], tag: String)(using F: Effect[F], bridge: RsBridge[F, S]): F[List[String]] =
    val name = s"errand4s_rt_${tag}_${RunIds.newId().value.take(8)}"
    F.flatMap(client.getDatabase(name)) { database =>
      val body =
        for
          errands   <- MongoErrands.create[F, S](database)
          job        = Errand[Parcel]("parcel").retry(Backoff.fixed(0.millis), attempts = 2)
          queued    <- errands.enqueueAuto(job(Parcel("user@example.com")))
          fiber     <- F.start(Runner(errands).handle(job)(_ => F.unit).pollEvery(40.millis).run)
          done      <- waitFor(errands.inspect(queued.id).map(_.exists(_.state == RunState.Done)), 200)
          _         <- fiber.cancel
          inspected <- errands.inspect(queued.id)
        yield List(s"done=$done", s"state=${inspected.map(_.state.label).getOrElse("missing")}")
      F.guarantee(body)(F.handleErrorWith(database.drop)(_ => F.unit))
    }

final class MongoRuntimesItSpec extends AnyWordSpec, Matchers:
  private def mongoUrl = MongoServer.replicaSet

  "MongoErrands" should {
    "run through a ZIO Runner on a real server" in {
      import zio.{Runtime, Task, Unsafe, ZIO}
      import mongo4s.zio.MongoClientResource
      import mongo4s.zio.ZioInstances.given

      val program: Task[List[String]] =
        ZIO.scoped {
          MongoClientResource.fromConnectionString(mongoUrl).flatMap { client =>
            MongoRuntimeScenario.run(client, "zio")
          }
        }
      val result                      = Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.run(program).getOrThrow() }
      result shouldBe List("done=true", "state=done")
    }

    "run through a Kyo Runner on a real server" in {
      import kyo.{AllowUnsafe, Duration as KyoDuration, KyoApp, Scope, Sync}
      import mongo4s.kyo.KStream
      import mongo4s.kyo.MongoClientResource
      import errand4s.runtime.kyo.KIO
      import mongo4s.kyo.KyoInstances.given

      given AllowUnsafe              = AllowUnsafe.embrace.danger
      val program: KIO[List[String]] =
        Scope.run(MongoClientResource.fromConnectionString(mongoUrl).map(client => MongoRuntimeScenario.run[KIO, KStream](client, "kyo")))
      val result                     = Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(90.seconds))(program))
      result shouldBe List("done=true", "state=done")
    }

    "run through a rapid Runner on a real server" in {
      import mongo4s.rapid.MongoClientResource
      import mongo4s.rapid.RapidInstances.given

      val result = MongoClientResource
        .fromConnectionString(mongoUrl) { client =>
          MongoRuntimeScenario.run(client, "rapid")
        }
        .sync()
      result shouldBe List("done=true", "state=done")
    }

    "run through a Runner in an ox scope on a real server" in {
      import ox.supervised
      import mongo4s.ox.{Direct, DirectFlow, MongoClientResource}
      import mongo4s.ox.OxInstances.given

      val result = supervised {
        val client = MongoClientResource.fromConnectionString(mongoUrl)
        MongoRuntimeScenario.run[Direct, DirectFlow](client, "ox")
      }
      result shouldBe List("done=true", "state=done")
    }
  }
