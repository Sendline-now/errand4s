package errand4s.examples

import scala.concurrent.duration.*

import cats.effect.{IO, IOApp}
import mongo4s.bson.direct.WireCodec
import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.mongo.{MongoErrands, MongoInstances}

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

final case class Letter(to: String, template: String) derives WireCodec

object SendLetterExample extends IOApp.Simple:
  def run: IO[Unit] =
    val url        = sys.env.getOrElse("ERRAND4S_MONGO_URL", "mongodb://127.0.0.1:27017/?directConnection=true")
    val sendLetter = Errand[Letter]("send-letter")
      .retry(Backoff.exponential(1.minute, max = 6.hours), attempts = 8)

    MongoClientResource.fromConnectionString[IO](url).use { client =>
      client.getDatabase("errand4s_examples").flatMap { database =>
        MongoErrands.create[IO, CatsStream[IO]](database).flatMap { errands =>
          val runner = Runner(errands)
            .handle(sendLetter)(run => IO.println(s"sending ${run.payload.template} to ${run.payload.to} (idempotency key ${run.id})"))
            .pollEvery(500.millis)
          for
            enqueued <- errands.enqueueAuto(sendLetter(Letter("user@example.com", "welcome")))
            _        <- IO.println(s"queued ${enqueued.id}")
            running  <- runner.run.start
            _        <- IO.sleep(3.seconds)
            _        <- running.cancel
          yield ()
        }
      }
    }
