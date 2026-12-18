package errand4s.benchmarks

import cats.effect.IO
import org.bson.BsonValue

import mongo4s.{MongoClient, RsBridge}
import errand4s.{Codec, Effect, Fiber, Runner}
import errand4s.mongo.{MongoErrands, MongoInstances}
import errand4s.testkit.{InMemoryErrands, InMemoryInstances}

import cats.effect.unsafe.implicits.given

type Run[F[*]] = [A] => F[A] => A

final class ErrandWorker[F[*]](run: Run[F])(using F: Effect[F]):
  private var fiber: Option[Fiber[F, Unit]] = None

  def start[E](runner: Runner[F, E]): Unit =
    fiber = Some(run(F.start(runner.run)))

  def stop(): Unit =
    fiber.foreach(running => run(running.cancel))
    fiber = None

final class MongoErrandStack[F[*], S[*]](client: MongoClient[F, S], run: Run[F], admin: Admin, sameProcess: Boolean, idleNeighbour: Boolean)(using
    F: Effect[F],
    M: mongo4s.Effect[F],
    bridge: RsBridge[F, S],
) extends Stack:
  private given codec: Codec[Letter, BsonValue] = MongoInstances.wireCodec[Letter]

  private val database = run(client.getDatabase(Stack.Database))
  private val posting  = run(MongoErrands.create[F, S](database))
  private val working  = if sameProcess then posting else run(MongoErrands.create[F, S](database))
  private val letters  = run(database.getDirectCollection[Letter](Stack.Letters))
  private val worker   = ErrandWorker[F](run)

  def enqueueOne(letter: Letter): Any = run(posting.enqueueAuto(Stack.letters(letter)))

  def enqueueMany(batch: List[Letter]): Any = run(F.foreach(batch)(letter => F.void(posting.enqueueAuto(Stack.letters(letter)))))

  def enqueueExisting(letter: Letter): Any = run(posting.enqueueAuto(Stack.letters(letter), key = Stack.ExistingKey))

  def enqueueInTransaction(letter: Letter): Any =
    run(client.withTransaction(F.flatMap(letters.insertOne(letter))(_ => posting.enqueue(Stack.letters(letter)))))

  def waiting(): Long = admin.unfinished(Stack.Database, MongoErrands.DefaultRunsCollection)

  def startWorker(slots: Int, handler: Letter => Unit): Unit =
    val alone = Runner(working).handle(Stack.letters, concurrent = slots)(job => F.delay(handler(job.payload)))
    worker.start(if idleNeighbour then alone.handle(Stack.digests)(_ => F.unit) else alone)

  def stopWorker(): Unit = worker.stop()

  def clear(): Unit = admin.clear(Stack.Database, MongoErrands.DefaultRunsCollection, MongoErrands.DefaultSchedulesCollection, Stack.Letters)

  def close(): Unit =
    worker.stop()
    run(client.close)

end MongoErrandStack

final class MemoryErrandStack(using F: Effect[IO]) extends Stack:
  private given codec: Codec[Letter, Any] = InMemoryInstances.identityCodec[Letter]

  private var errands: InMemoryErrands[IO, Any] = InMemoryErrands[IO, Any]()
  private var added                             = 0
  private val worker                            = ErrandWorker[IO]([A] => (io: IO[A]) => io.unsafeRunSync())

  def enqueueOne(letter: Letter): Any =
    renewEvery(1)
    errands.enqueueAuto(Stack.letters(letter)).unsafeRunSync()

  def enqueueMany(batch: List[Letter]): Any =
    renewEvery(batch.size)
    F.foreach(batch)(letter => F.void(errands.enqueueAuto(Stack.letters(letter)))).unsafeRunSync()

  def enqueueExisting(letter: Letter): Any = errands.enqueueAuto(Stack.letters(letter), key = Stack.ExistingKey).unsafeRunSync()

  def enqueueInTransaction(letter: Letter): Any = throw UnsupportedOperationException("the in-memory store is not measured in a transaction")

  def waiting(): Long =
    val stats = errands.stats.unsafeRunSync()
    stats.ready + stats.running

  def startWorker(slots: Int, handler: Letter => Unit): Unit =
    val store = errands
    worker.start(Runner(store).handle(Stack.letters, concurrent = slots)(job => IO(handler(job.payload))))

  def stopWorker(): Unit = worker.stop()

  def clear(): Unit =
    errands = InMemoryErrands[IO, Any]()
    added = 0

  def close(): Unit = worker.stop()

  private def renewEvery(count: Int): Unit =
    added += count
    if added > MemoryErrandStack.Kept then clear()

end MemoryErrandStack

object MemoryErrandStack:
  private val Kept = 100000
