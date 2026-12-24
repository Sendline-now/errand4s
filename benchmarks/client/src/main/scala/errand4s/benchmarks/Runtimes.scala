package errand4s.benchmarks

import scala.concurrent.duration.*

object CatsStacks:
  import cats.effect.IO
  import mongo4s.MongoClient
  import mongo4s.cats.CatsStream

  import mongo4s.cats.CatsInstances.given
  import cats.effect.unsafe.implicits.given
  import errand4s.runtime.cats.CatsInstances.given

  private val run: Run[IO] = [A] => (io: IO[A]) => io.unsafeRunSync()

  def mongo(admin: Admin, sameProcess: Boolean, idleNeighbour: Boolean): Stack =
    MongoErrandStack(run(MongoClient.fromSettings[IO, CatsStream[IO]](Stack.settings)), run, admin, sameProcess, idleNeighbour)

  def memory(): Stack = MemoryErrandStack()

object ZioStacks:
  import zio.{Runtime, Task, Unsafe}
  import mongo4s.MongoClient
  import mongo4s.zio.ZioStream

  import mongo4s.zio.ZioInstances.given
  import errand4s.runtime.zio.ZioInstances.given

  private val run: Run[Task] = [A] => (task: Task[A]) => Unsafe.unsafe(unsafe ?=> Runtime.default.unsafe.run(task).getOrThrow())

  def mongo(admin: Admin): Stack =
    MongoErrandStack(run(MongoClient.fromSettings[Task, ZioStream](Stack.settings)), run, admin, sameProcess = true, idleNeighbour = false)

object RapidStacks:
  import rapid.Task
  import mongo4s.MongoClient
  import mongo4s.rapid.RapidStream

  import mongo4s.rapid.RapidInstances.given
  import errand4s.runtime.rapid.RapidInstances.given

  private val run: Run[Task] = [A] => (task: Task[A]) => task.sync()

  def mongo(admin: Admin): Stack =
    MongoErrandStack(run(MongoClient.fromSettings[Task, RapidStream](Stack.settings)), run, admin, sameProcess = true, idleNeighbour = false)

object KyoStacks:
  import kyo.{AllowUnsafe, KyoApp, Duration as KyoDuration, Sync as KyoSync}
  import mongo4s.MongoClient
  import mongo4s.kyo.KStream
  import errand4s.runtime.kyo.KIO

  import mongo4s.kyo.KyoInstances.given
  import errand4s.runtime.kyo.KyoInstances.given

  private given AllowUnsafe = AllowUnsafe.embrace.danger

  private val run: Run[KIO] = [A] => (io: KIO[A]) => KyoSync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(5.minutes))(io))

  def mongo(admin: Admin): Stack =
    MongoErrandStack(run(MongoClient.fromSettings[KIO, KStream](Stack.settings)), run, admin, sameProcess = true, idleNeighbour = false)
