package errand4s.benchmarks

import java.util.concurrent.atomic.AtomicBoolean

import org.bson.{BsonDateTime, BsonDocument, BsonInt32, BsonString}
import com.mongodb.client.model.{Filters, FindOneAndUpdateOptions, IndexOptions, Indexes, ReturnDocument, Sorts, UpdateOptions, Updates}

import scala.jdk.CollectionConverters.given

final class FloorStack(admin: Admin) extends Stack:
  private val database = admin.client.getDatabase(Stack.Database)
  private val jobs     = database.getCollection(FloorStack.Jobs, classOf[BsonDocument])
  private val letters  = database.getCollection(Stack.Letters, classOf[BsonDocument])
  private val stopping = AtomicBoolean(false)
  private var threads  = List.empty[Thread]

  jobs.createIndex(Indexes.ascending("state", "runAt")): Unit
  jobs.createIndex(
    Indexes.ascending("name", "key"),
    IndexOptions().unique(true).partialFilterExpression(Filters.and(Filters.eq("state", "pending"), Filters.exists("key"))),
  ): Unit

  def enqueueOne(letter: Letter): Any = jobs.insertOne(job(letter))

  def enqueueMany(batch: List[Letter]): Any = jobs.insertMany(batch.map(job).asJava)

  def enqueueExisting(letter: Letter): Any =
    jobs.updateOne(
      Filters.and(Filters.eq("name", Stack.letters.name), Filters.eq("key", Stack.ExistingKey), Filters.eq("state", "pending")),
      Updates.combine(
        Updates.setOnInsert("payload", Letter.toDocument(letter)),
        Updates.setOnInsert("runAt", BsonDateTime(System.currentTimeMillis())),
        Updates.setOnInsert("attempts", BsonInt32(0)),
      ),
      UpdateOptions().upsert(true),
    )

  def enqueueInTransaction(letter: Letter): Any =
    val session = admin.client.startSession()
    try
      session.withTransaction { () =>
        letters.insertOne(session, Letter.toDocument(letter))
        jobs.insertOne(session, job(letter))
      }
    finally session.close()

  def waiting(): Long = admin.unfinished(Stack.Database, FloorStack.Jobs)

  def startWorker(slots: Int, handler: Letter => Unit): Unit =
    stopping.set(false)
    threads = List.tabulate(slots) { slot =>
      val thread = Thread(() => work(s"floor-worker-$slot", handler), s"floor-worker-$slot")
      thread.start()
      thread
    }

  def stopWorker(): Unit =
    stopping.set(true)
    threads.foreach(_.join())
    threads = Nil

  def clear(): Unit = admin.clear(Stack.Database, FloorStack.Jobs, Stack.Letters)

  def close(): Unit = stopWorker()

  private def job(letter: Letter): BsonDocument =
    new BsonDocument()
      .append("name", BsonString(Stack.letters.name))
      .append("payload", Letter.toDocument(letter))
      .append("state", BsonString("pending"))
      .append("runAt", BsonDateTime(System.currentTimeMillis()))
      .append("attempts", BsonInt32(0))

  private def work(owner: String, handler: Letter => Unit): Unit =
    while !stopping.get() do
      claim(owner) match
        case Some(claimed) =>
          Letter.fromDocument(claimed.getDocument("payload")).foreach(handler)
          jobs.updateOne(Filters.and(Filters.eq("_id", claimed.get("_id")), Filters.eq("owner", owner)), Updates.set("state", "done")): Unit
        case None          => idle()

  private def claim(owner: String): Option[BsonDocument] =
    val now = System.currentTimeMillis()
    Option(
      jobs.findOneAndUpdate(
        Filters.and(Filters.eq("state", "pending"), Filters.lte("runAt", BsonDateTime(now))),
        Updates.combine(
          Updates.set("state", "running"),
          Updates.set("owner", owner),
          Updates.set("leaseUntil", BsonDateTime(now + 30000)),
          Updates.inc("attempts", 1),
        ),
        FindOneAndUpdateOptions().sort(Sorts.ascending("runAt")).returnDocument(ReturnDocument.AFTER),
      )
    )

  private def idle(): Unit =
    val until = System.nanoTime() + Stack.PollEvery.toNanos
    while !stopping.get() && System.nanoTime() < until do Thread.sleep(10)

end FloorStack

object FloorStack:
  val Jobs = "floor_jobs"
