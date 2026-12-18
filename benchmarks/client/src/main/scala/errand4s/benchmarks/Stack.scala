package errand4s.benchmarks

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import org.bson.{BsonDocument, UuidRepresentation}
import com.mongodb.client.model.Filters
import com.mongodb.client.{MongoClient, MongoClients}
import com.mongodb.{ConnectionString, MongoClientSettings, WriteConcern}

import errand4s.Errand

import scala.jdk.CollectionConverters.given

trait Stack:
  def enqueueOne(letter: Letter): Any
  def enqueueMany(letters: List[Letter]): Any
  def enqueueExisting(letter: Letter): Any
  def enqueueInTransaction(letter: Letter): Any
  def waiting(): Long
  def startWorker(slots: Int, handler: Letter => Unit): Unit
  def stopWorker(): Unit
  def clear(): Unit
  def close(): Unit

object Stack:
  val Database    = "errand4s_bench"
  val JobRunrBase = "errand4s_bench_jobrunr"
  val Letters     = "letters"
  val ExistingKey = "letter-existing"
  val letters     = Errand[Letter]("letter")
  val digests     = Errand[Letter]("digest")
  val Uri         = sys.env.getOrElse("ERRAND4S_BENCH_MONGO", "mongodb://127.0.0.1:27018/?replicaSet=rs0")
  val PollEvery   = 1.second
  val JobRunrPoll = 5.seconds

  def settings: MongoClientSettings =
    MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(Uri))
      .uuidRepresentation(UuidRepresentation.STANDARD)
      .writeConcern(WriteConcern.MAJORITY)
      .build()

  def named(name: String, admin: Admin): Stack =
    name match
      case "floor"                  => FloorStack(admin)
      case "jobrunr"                => JobRunrStack(admin)
      case "errand4s-cats"          => CatsStacks.mongo(admin, sameProcess = true, idleNeighbour = false)
      case "errand4s-zio"           => ZioStacks.mongo(admin)
      case "errand4s-rapid"         => RapidStacks.mongo(admin)
      case "errand4s-kyo"           => KyoStacks.mongo(admin)
      case "errand4s-memory"        => CatsStacks.memory()
      case "errand4s-same-process"  => CatsStacks.mongo(admin, sameProcess = true, idleNeighbour = false)
      case "errand4s-other-process" => CatsStacks.mongo(admin, sameProcess = false, idleNeighbour = false)
      case other                    => throw IllegalArgumentException(s"there is no stack named $other")

  def pollInterval(name: String): FiniteDuration =
    if name == "jobrunr" then JobRunrPoll else PollEvery

final class Admin:
  val client: MongoClient = MongoClients.create(Stack.settings)

  def clear(database: String, collections: String*): Unit =
    collections.foreach(name => client.getDatabase(database).getCollection(name, classOf[BsonDocument]).deleteMany(new BsonDocument()): Unit)

  def count(database: String, collection: String): Long =
    client.getDatabase(database).getCollection(collection, classOf[BsonDocument]).countDocuments()

  def unfinished(database: String, collection: String): Long =
    client.getDatabase(database).getCollection(collection, classOf[BsonDocument]).countDocuments(Filters.in("state", List("pending", "running").asJava))

  def close(): Unit = client.close()

final class Arrivals:
  @volatile private var first: CountDownLatch = CountDownLatch(0)
  @volatile private var all: CountDownLatch   = CountDownLatch(0)
  private val seen                            = ConcurrentLinkedQueue[Letter]()

  def expect(count: Int): Unit =
    seen.clear()
    first = CountDownLatch(1)
    all = CountDownLatch(count)

  def arrive(letter: Letter): Unit =
    if seen.size < 16 then seen.add(letter): Unit
    first.countDown()
    all.countDown()

  def awaitFirst(): Unit = await(first, "the first job")

  def awaitAll(): Unit = await(all, "every job")

  def letters: List[Letter] = seen.asScala.toList

  private def await(latch: CountDownLatch, what: String): Unit =
    if !latch.await(5, TimeUnit.MINUTES) then throw IllegalStateException(s"$what did not start within five minutes")
