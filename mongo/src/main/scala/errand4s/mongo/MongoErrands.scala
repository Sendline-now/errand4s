package errand4s.mongo

import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.jdk.CollectionConverters.given
import scala.util.control.NonFatal

import org.bson.{BsonDateTime, BsonDocument, BsonInt32, BsonNull, BsonValue}
import com.mongodb.bulk.BulkWriteResult
import com.mongodb.{MongoBulkWriteException, MongoCommandException, WriteConcern}
import com.mongodb.client.model.{BulkWriteOptions, FindOneAndUpdateOptions, IndexOptions, InsertManyOptions, ReturnDocument, UpdateOneModel, UpdateOptions}
import com.mongodb.client.result.{DeleteResult, UpdateResult}
import com.mongodb.reactivestreams.client.{ClientSession, MongoCollection as RSMongoCollection}

import mongo4s.{MongoDatabase, RsBridge}
import errand4s.*

import errand4s.mongo.internal.MongoBson.*

final class MongoErrands[F[*], S[*]] private (
    val database: MongoDatabase[F, S],
    val runsCollectionName: String,
    val schedulesCollectionName: String,
    val keyScope: KeyScope,
    val retention: FiniteDuration,
    val deadRetention: Option[FiniteDuration],
    val dropPayloadOnFinish: Boolean,
    val supportsTransactions: Boolean,
    val maxWireVersion: Int,
)(using bridge: RsBridge[F, S])
    extends Errands[F, ClientSession]:

  type Encoded = BsonValue

  private val runsRaw: RSMongoCollection[BsonDocument] =
    database.underlying.getCollection(runsCollectionName, classOf[BsonDocument]).withWriteConcern(WriteConcern.MAJORITY)

  private val schedulesRaw: RSMongoCollection[BsonDocument] =
    database.underlying.getCollection(schedulesCollectionName, classOf[BsonDocument]).withWriteConcern(WriteConcern.MAJORITY)

  def unitCodec: Codec[Unit, BsonValue] = new Codec[Unit, BsonValue]:
    def encode(value: Unit): Either[CodecException, BsonValue]   = Right(new BsonDocument())
    def decode(encoded: BsonValue): Either[CodecException, Unit] = Right(())

  private def normalized(key: String | Option[String]): Option[String] = Keys.normalize(key)

  private def checkTransaction(tx: TxContext[ClientSession])(using F: Effect[F]): F[Option[ClientSession]] =
    tx.transaction match
      case Some(_) if !supportsTransactions =>
        F.raiseError(
          TransactionsUnavailable(
            s"errand4s needs a MongoDB replica set or sharded cluster for transactions; this deployment reports maxWireVersion $maxWireVersion without a replica set. " +
              "Use enqueue outside a transaction, or run MongoDB as a replica set."
          )
        )
      case other                            => F.pure(other)

  def enqueue[A](submission: Submission[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "", id: Option[RunId] = None)(using
      F: Effect[F],
      codec: Codec[A, BsonValue],
      tx: TxContext[ClientSession],
  ): F[Enqueued] =
    if submission.errand.name.trim.isEmpty then F.raiseError(IllegalArgumentException("errand name must not be empty"))
    else if after.toMillis < 0 then F.raiseError(IllegalArgumentException("after must not be negative"))
    else
      F.map(checkTransaction(tx).flatMap { session =>
        codec.encode(submission.payload) match
          case Left(error)    => F.raiseError(error)
          case Right(payload) =>
            val plan    = enqueuePlan(submission, payload, after, normalized(key), id)
            val counted = List(doc("$set" -> doc(enqueuesField)))

            def upsert(filter: BsonDocument): F[Enqueued] =
              F.flatMap(enqueueWrite(session, filter, plan.inserted, upsert = true, plan.nonce)) {
                case Some(enqueued) => F.pure(enqueued)
                case None           => F.raiseError(IllegalStateException("the enqueue upsert returned no document"))
              }

            def once: F[Enqueued] = plan.byKey match
              case None        => upsert(plan.byId)
              case Some(byKey) =>
                if id.isEmpty then upsert(byKey)
                else
                  F.flatMap(enqueueWrite(session, plan.byId, counted, upsert = false, plan.nonce)) {
                    case Some(existing) => F.pure(existing)
                    case None           => upsert(byKey)
                  }

            def attempt(remaining: Int): F[Enqueued] =
              F.handleErrorWith(once) { error =>
                if session.isEmpty && isDuplicate(error) && remaining > 0 then attempt(remaining - 1)
                else F.raiseError(error)
              }

            attempt(MongoErrands.DuplicateKeyRetries)
      }) { enqueued =>
        if tx.transaction.isEmpty then LocalWakeup.signal(this)
        enqueued
      }

  override def enqueueAll[A](entries: Iterable[(Submission[A], EnqueueOptions)])(using
      F: Effect[F],
      codec: Codec[A, BsonValue],
      tx: TxContext[ClientSession],
  ): F[List[Enqueued]] =
    val items   = entries.toVector
    val encoded = items.map((submission, _) => codec.encode(submission.payload))
    if items.isEmpty then F.pure(Nil)
    else if items.exists((submission, _) => submission.errand.name.trim.isEmpty) then F.raiseError(IllegalArgumentException("errand name must not be empty"))
    else
      encoded.collectFirst { case Left(error) => error } match
        case Some(error) => F.raiseError(error)
        case None        =>
          val payloads     = encoded.collect { case Right(payload) => payload }
          val plans        = items.zip(payloads).map { case ((submission, options), payload) => enqueuePlan(submission, payload, options.after, options.key, options.id) }
          val plain        = plans.indices.filter(index => items(index)._2.id.isEmpty && plans(index).byKey.isEmpty).toVector
          val plainIndexes = plain.toSet
          val bulk         = plans.indices.filter(index => !plainIndexes(index) && (items(index)._2.id.isEmpty || plans(index).byKey.isEmpty)).toVector
          F.map(checkTransaction(tx).flatMap { session =>
            val fresh = plain.map(index => (items(index)._1, items(index)._2.after, payloads(index), plans(index)))
            F.flatMap(F.flatMap(insertRuns(session, fresh))(_ => bulkUpsert(session, bulk.map(plans)))) { (upserted, failed) =>
              val matched = bulk.indices.filterNot(position => upserted(position) || failed(position)).map(bulk).toVector
              F.flatMap(alreadyQueued(session, matched.map(plans))) { found =>
                val inserted = plain.map(index => index -> Enqueued.Queued(plans(index).runId)).toMap
                val queued   = inserted ++ upserted.map(position => bulk(position) -> Enqueued.Queued(plans(bulk(position)).runId))
                val known    = queued ++ matched.zip(found).collect { case (index, Some(enqueued)) => index -> enqueued }
                val rest     = plans.indices.filterNot(known.contains).toList

                def one(remaining: List[Int], done: Map[Int, Enqueued]): F[Map[Int, Enqueued]] =
                  remaining match
                    case Nil           => F.pure(done)
                    case index :: tail => F.flatMap(enqueue(items(index)._1, items(index)._2))(enqueued => one(tail, done.updated(index, enqueued)))

                F.map(one(rest, known))(all => plans.indices.toList.map(all))
              }
            }
          }) { enqueued =>
            if tx.transaction.isEmpty then LocalWakeup.signal(this)
            enqueued
          }

  private final class EnqueuePlan(
      val runId: RunId,
      val nonce: String,
      pipeline: () => List[BsonDocument],
      val byKey: Option[BsonDocument],
      val states: List[String],
  ):
    lazy val inserted: List[BsonDocument] = pipeline()
    def byId: BsonDocument                = doc("_id" -> str(runId.value))
    def filter: BsonDocument              = byKey.getOrElse(byId)

  private def enqueuePlan[A](submission: Submission[A], payload: BsonValue, after: FiniteDuration, key: Option[String], id: Option[RunId]): EnqueuePlan =
    val runId  = id.getOrElse(RunIds.newId())
    val nonce  = RunIds.newId().value
    val strict = submission.errand.effectiveKeyScope(keyScope) == KeyScope.PendingAndRunning
    val states = if strict then List("pending", "running") else List("pending")
    val byKey  = key.map(keyText => doc("name" -> str(submission.errand.name), "key" -> str(keyText), "state" -> inStrings(states)))
    EnqueuePlan(runId, nonce, () => List(doc("$set" -> doc(enqueueFields(submission, payload, runId, key.filter(_ => strict), key, after, nonce)*))), byKey, states)

  private def insertRuns(session: Option[ClientSession], fresh: Vector[(Submission[?], FiniteDuration, BsonValue, EnqueuePlan)])(using F: Effect[F]): F[Unit] =
    def run(submission: Submission[?], after: FiniteDuration, payload: BsonValue, plan: EnqueuePlan, current: Instant): BsonDocument =
      doc(
        "_id"             -> str(plan.runId.value),
        "name"            -> str(submission.errand.name),
        "payload"         -> payload,
        "state"           -> str("pending"),
        "runAt"           -> new BsonDateTime(current.toEpochMilli + after.toMillis),
        "createdAt"       -> new BsonDateTime(current.toEpochMilli),
        "attempts"        -> int(0),
        "maxAttempts"     -> int(submission.errand.retryPolicy.attempts),
        "retry"           -> encodeRetry(submission.errand.retryPolicy),
        "leaseToken"      -> long(0L),
        "retentionMillis" -> long(submission.errand.retention.getOrElse(retention).toMillis),
        "nonce"           -> str(plan.nonce),
        "enqueues"        -> long(1L),
      )
    if fresh.isEmpty then F.unit
    else
      F.flatMap(now) { current =>
        val documents = fresh.map((submission, after, payload, plan) => run(submission, after, payload, plan, current)).asJava
        val options   = InsertManyOptions().ordered(false)
        F.void(bridge.one {
          session match
            case Some(value) => runsRaw.insertMany(value, documents, options)
            case None        => runsRaw.insertMany(documents, options)
        })
      }

  private def bulkUpsert(session: Option[ClientSession], plans: Vector[EnqueuePlan])(using F: Effect[F]): F[(Set[Int], Set[Int])] =
    def upserted(result: BulkWriteResult): Set[Int] = result.getUpserts.asScala.map(_.getIndex).toSet
    if plans.isEmpty then F.pure((Set.empty, Set.empty))
    else
      val models  = plans.map(plan => UpdateOneModel[BsonDocument](plan.filter, plan.inserted.asJava, UpdateOptions().upsert(true))).asJava
      val options = BulkWriteOptions().ordered(false)
      val written = bridge.one {
        session match
          case Some(value) => runsRaw.bulkWrite(value, models, options)
          case None        => runsRaw.bulkWrite(models, options)
      }
      F.handleErrorWith(F.map(written)(result => (upserted(result), Set.empty[Int]))) {
        case error: MongoBulkWriteException if session.isEmpty && error.getWriteConcernError == null && error.getWriteErrors.asScala.forall(_.getCode == 11000) =>
          F.pure((upserted(error.getWriteResult), error.getWriteErrors.asScala.map(_.getIndex).toSet))
        case error                                                                                                                                              => F.raiseError(error)
      }

  private def alreadyQueued(session: Option[ClientSession], plans: Vector[EnqueuePlan])(using F: Effect[F]): F[Vector[Option[Enqueued]]] =
    if plans.isEmpty then F.pure(Vector.empty)
    else
      val filter = doc("$or" -> arr(plans.map(_.filter)*))
      val found  = bridge.list {
        session match
          case Some(value) => runsRaw.find(value, filter, classOf[BsonDocument])
          case None        => runsRaw.find(filter, classOf[BsonDocument])
      }
      F.map(found) { documents =>
        def text(document: BsonDocument, name: String): Option[String] = Option(document.get(name)).filter(_.isString).map(_.asString.getValue)
        def createdAt(document: BsonDocument): Long                    = Option(document.get("createdAt")).filter(_.isDateTime).fold(0L)(_.asDateTime.getValue)
        plans.map { plan =>
          val candidates = plan.byKey match
            case None        => documents.filter(document => idOf(document).contains(plan.runId.value))
            case Some(byKey) =>
              documents.filter { document =>
                text(document, "name") == text(byKey, "name") && text(document, "key") == text(byKey, "key") && text(document, "state").exists(plan.states.contains)
              }
          candidates.sortBy(document => -createdAt(document)).headOption.flatMap { document =>
            idOf(document).map(id => Enqueued.AlreadyQueued(RunId(id), decodeRunState(document.getString("state").getValue)))
          }
        }
      }

  private val enqueuesField: (String, BsonValue) = "enqueues" -> add(doc("$ifNull" -> arr(field("enqueues"), long(0L))), long(1L))

  private def enqueueWrite(session: Option[ClientSession], filter: BsonDocument, pipeline: List[BsonDocument], upsert: Boolean, nonce: String)(using
      F: Effect[F]
  ): F[Option[Enqueued]] =
    val options = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(upsert)
    F.map(findByUpdate(session, filter, pipeline, options))(_.map { document =>
      val runId = RunId(idOf(document).getOrElse(throw IllegalStateException("a run document has no _id")))
      if document.get("nonce") == str(nonce) then Enqueued.Queued(runId)
      else Enqueued.AlreadyQueued(runId, decodeRunState(document.getString("state").getValue))
    })

  private def enqueueFields[A](
      submission: Submission[A],
      payload: BsonValue,
      runId: RunId,
      strictKey: Option[String],
      key: Option[String],
      after: FiniteDuration,
      nonce: String,
  ): List[(String, BsonValue)] =
    val isNew                                                        = isMissing("createdAt")
    def choose(fieldName: String, newValue: BsonValue): BsonDocument = cond(isNew, newValue, field(fieldName))
    List(
      "_id"             -> choose("_id", litString(runId.value)),
      "name"            -> choose("name", litString(submission.errand.name)),
      "payload"         -> choose("payload", lit(payload)),
      "state"           -> choose("state", litString("pending")),
      "runAt"           -> choose("runAt", add(nowExpr, long(after.toMillis))),
      "createdAt"       -> choose("createdAt", nowExpr),
      "attempts"        -> choose("attempts", int(0)),
      "maxAttempts"     -> choose("maxAttempts", int(submission.errand.retryPolicy.attempts)),
      "retry"           -> choose("retry", lit(encodeRetry(submission.errand.retryPolicy))),
      "leaseToken"      -> choose("leaseToken", long(0L)),
      "retentionMillis" -> choose("retentionMillis", long(submission.errand.retention.getOrElse(retention).toMillis)),
      "nonce"           -> choose("nonce", litString(nonce)),
      enqueuesField,
    ) ++ key.map(value => "key" -> choose("key", litString(value))).toList ++
      strictKey.map(value => "strictKey" -> choose("strictKey", litString(value))).toList

  def scheduleSubmission[A](submission: Submission[A], rule: ScheduleRule, missed: Missed, id: Option[ScheduleId])(using
      F: Effect[F],
      codec: Codec[A, BsonValue],
      tx: TxContext[ClientSession],
  ): F[ScheduleId] =
    val scheduleId = id.map(value => ScheduleId(value.value.trim)).filter(_.value.nonEmpty).getOrElse(ScheduleId(submission.errand.name))
    if scheduleId.value.isEmpty then F.raiseError(IllegalArgumentException("schedule id must not be empty"))
    else if submission.errand.name.trim.isEmpty then F.raiseError(IllegalArgumentException("errand name must not be empty"))
    else
      checkTransaction(tx).flatMap { session =>
        codec.encode(submission.payload) match
          case Left(error)    => F.raiseError(error)
          case Right(payload) =>
            now.flatMap { current =>
              rule.firstAfter(current) match
                case None          => F.raiseError(IllegalArgumentException(s"the schedule rule for '$scheduleId' has no occurrence"))
                case Some(newNext) =>
                  val ruleDoc                           = encodeRule(rule)
                  val retryDoc                          = encodeRetry(submission.errand.retryPolicy)
                  val isNew                             = isMissing("createdAt")
                  val sameDefinition                    = and(
                    eqValue(field("errandName"), litString(submission.errand.name)),
                    eqValue(field("rule"), lit(ruleDoc)),
                    eqValue(field("missed"), litString(missedText(missed))),
                  )
                  val keep                              = cond(isNew, bool(false), sameDefinition)
                  val fields: List[(String, BsonValue)] = List(
                    "errandName"      -> litString(submission.errand.name),
                    "payload"         -> lit(payload),
                    "rule"            -> lit(ruleDoc),
                    "missed"          -> litString(missedText(missed)),
                    "retry"           -> lit(retryDoc),
                    "maxAttempts"     -> int(submission.errand.retryPolicy.attempts),
                    "retentionMillis" -> submission.errand.retention.fold[BsonValue](str("$$REMOVE"))(value => long(value.toMillis)),
                    "createdAt"       -> cond(isNew, nowExpr, field("createdAt")),
                    "updatedAt"       -> nowExpr,
                    "nextAt"          -> cond(keep, field("nextAt"), lit(new BsonDateTime(newNext.toEpochMilli))),
                    "pendingWindow"   -> cond(keep, field("pendingWindow"), str("$$REMOVE")),
                  )
                  val filter                            = doc("_id" -> str(scheduleId.value))
                  val stage                             = doc("$set" -> doc(fields*))
                  val options                           = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)
                  F.map(findByUpdateSchedulesPipeline(session, filter, List(stage), options))(
                    _.fold(scheduleId)(document => idOf(document).map(ScheduleId(_)).getOrElse(scheduleId))
                  )
              end match
            }
      }

  def unschedule(id: ScheduleId)(using F: Effect[F], tx: TxContext[ClientSession]): F[Change] =
    checkTransaction(tx).flatMap { session =>
      deleteOneSchedules(session, doc("_id" -> str(id.value))).map(result => if result.getDeletedCount > 0 then Change.Unscheduled else Change.NotFound)
    }

  def advanceSchedules(of: Set[String], grace: FiniteDuration)(using F: Effect[F]): F[Int] =
    if of.isEmpty then F.pure(0)
    else
      val dueFilter = doc(
        "errandName" -> inStrings(of.toList),
        "$or"        -> arr(
          doc("$expr"         -> doc("$lte" -> arr(field("nextAt"), nowExpr))),
          doc("pendingWindow" -> doc("$exists" -> bool(true))),
        ),
      )
      listSchedules(doc = dueFilter).flatMap { documents =>
        if documents.isEmpty then F.pure(0)
        else
          now.flatMap { current =>
            val (unreadable, readable) = documents.partitionMap(document => readRule(document).map(document -> _))
            val advanced               = readable.foldLeft(F.pure(0)) { case (accumulated, (document, rule)) =>
              F.flatMap(accumulated)(total => F.map(advanceOneSchedule(document, rule, current, grace))(count => total + count))
            }
            if unreadable.isEmpty then advanced else F.flatMap(advanced)(_ => F.raiseError(UnreadableSchedules(unreadable)))
          }
      }

  private def readRule(document: BsonDocument): Either[ScheduleId, ScheduleRule] =
    try Right(decodeRule(document.get("rule").asDocument()))
    catch case NonFatal(_) => Left(ScheduleId(document.getString("_id").getValue))

  private def advanceOneSchedule(document: BsonDocument, rule: ScheduleRule, current: Instant, grace: FiniteDuration)(using F: Effect[F]): F[Int] =
    val scheduleId                                         = ScheduleId(document.getString("_id").getValue)
    val missed                                             = decodeMissed(document.getString("missed").getValue)
    val retry                                              = decodeRetry(document.get("retry").asDocument(), intValue(document, "maxAttempts"))
    val errandName                                         = document.getString("errandName").getValue
    val savedWindow                                        =
      if document.containsKey("pendingWindow") && document.get("pendingWindow").isDocument then Some(decodeWindow(document.get("pendingWindow").asDocument()))
      else None
    val windowF: F[Option[(BsonDocument, ScheduleWindow)]] = savedWindow match
      case Some(window) => F.pure(Some(encodeWindow(window) -> window))
      case None         =>
        val from      = instantOf(document, "nextAt")
        val window    = ScheduleWindow(from, current, grace)
        val windowDoc = encodeWindow(window)
        val filter    = doc(
          "_id"           -> str(scheduleId.value),
          "nextAt"        -> new BsonDateTime(from.toEpochMilli),
          "pendingWindow" -> doc("$exists" -> bool(false)),
        )
        val update    = doc("$set" -> doc("pendingWindow" -> windowDoc))
        val options   = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)
        findByUpdateSchedules(None, filter, update, options).map(_.map(_ => windowDoc -> window))
    windowF.flatMap {
      case None                      => F.pure(0)
      case Some((windowDoc, window)) =>
        val advanced = ScheduleMath.advanceChunk(rule, missed, window.grace, window.from, window.through, ScheduleMath.DefaultChunk)
        val payload  = document.get("payload")
        F.foreach(advanced.occurrences) { instant =>
          val occurrenceId = RunIds.occurrenceId(scheduleId, instant)
          val runDoc       = doc(
            "_id"             -> str(occurrenceId.value),
            "name"            -> str(errandName),
            "payload"         -> payload,
            "state"           -> str("pending"),
            "runAt"           -> new BsonDateTime(current.toEpochMilli),
            "createdAt"       -> new BsonDateTime(current.toEpochMilli),
            "attempts"        -> int(0),
            "maxAttempts"     -> int(retry.attempts),
            "retry"           -> encodeRetry(retry),
            "leaseToken"      -> long(0L),
            "retentionMillis" -> long(if document.containsKey("retentionMillis") then longValue(document, "retentionMillis") else retention.toMillis),
          )
          upsertOccurrence(occurrenceId, runDoc)
        }.flatMap { _ =>
          advanced.nextAt match
            case None       =>
              advanced.nextFrom match
                case None           => F.pure(0)
                case Some(nextFrom) =>
                  val nextWindow = encodeWindow(window.copy(from = nextFrom))
                  val update     = doc("$set" -> doc("pendingWindow" -> nextWindow))
                  val filter     = doc("_id" -> str(scheduleId.value), "pendingWindow" -> windowDoc)
                  updateSchedules(None, filter, update).map(_ => 1)
            case Some(next) =>
              val update = doc(
                "$set"   -> doc("nextAt" -> new BsonDateTime(next.toEpochMilli)),
                "$unset" -> doc("pendingWindow" -> str("")),
              )
              val filter = doc("_id" -> str(scheduleId.value), "pendingWindow" -> windowDoc)
              updateSchedules(None, filter, update).map(_ => 1)
        }
    }

  def actionable(of: Set[String], includeExpired: Boolean)(using F: Effect[F]): F[List[String]] =
    if of.isEmpty then F.pure(Nil)
    else
      now.flatMap { current =>
        val pendingFilter = doc(
          "state" -> str("pending"),
          "name"  -> inStrings(of.toList),
          "runAt" -> doc("$lte" -> new BsonDateTime(current.toEpochMilli)),
        )
        val pendingF      = distinctNames(pendingFilter)
        if !includeExpired then pendingF
        else
          val expiredFilter = doc(
            "state"      -> str("running"),
            "name"       -> inStrings(of.toList),
            "leaseUntil" -> doc("$lte" -> new BsonDateTime(current.toEpochMilli)),
          )
          F.flatMap(distinctNames(expiredFilter))(expired => F.map(pendingF)(pending => (pending ++ expired).distinct))
      }

  def take(upTo: Int, of: Set[String], worker: WorkerId, lease: FiniteDuration, includeExpired: Boolean)(using
      F: Effect[F]
  ): F[List[Claimed[BsonValue]]] =
    if upTo <= 0 || of.isEmpty then F.pure(Nil)
    else if lease.toMillis <= 0 then F.raiseError(IllegalArgumentException("lease must be positive"))
    else
      val leaseMs        = lease.toMillis
      val leaseUntil     = add(nowExpr, long(leaseMs))
      val claimPipeline  = List(
        doc(
          "$set" -> doc(
            "state"      -> litString("running"),
            "attempts"   -> doc("$add" -> arr(field("attempts"), int(1))),
            "leaseToken" -> doc("$add" -> arr(doc("$ifNull" -> arr(field("leaseToken"), long(0L))), long(1L))),
            "owner"      -> litString(worker.value),
            "leaseUntil" -> leaseUntil,
            "startedAt"  -> nowExpr,
          )
        )
      )
      val pendingFilter  = doc(
        "state" -> str("pending"),
        "name"  -> inStrings(of.toList),
        "$expr" -> doc(
          "$and" -> arr(
            doc("$lte" -> arr(field("runAt"), nowExpr)),
            doc("$lt"  -> arr(field("attempts"), field("maxAttempts"))),
          )
        ),
      )
      val expiredFilter  = doc(
        "state" -> str("running"),
        "name"  -> inStrings(of.toList),
        "$expr" -> doc(
          "$and" -> arr(
            doc("$lte" -> arr(field("leaseUntil"), nowExpr)),
            doc("$lt"  -> arr(field("attempts"), field("maxAttempts"))),
          )
        ),
      )
      val pendingOptions = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).sort(doc("runAt" -> int(1), "_id" -> int(1)))
      val expiredOptions = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).sort(doc("leaseUntil" -> int(1), "_id" -> int(1)))

      val claimOne: F[Option[BsonDocument]] =
        if includeExpired then
          F.flatMap(findByUpdate(None, expiredFilter, claimPipeline, expiredOptions)) {
            case some @ Some(_) => F.pure(some)
            case None           => findByUpdate(None, pendingFilter, claimPipeline, pendingOptions)
          }
        else findByUpdate(None, pendingFilter, claimPipeline, pendingOptions)

      def settle(results: List[Either[Throwable, Option[BsonDocument]]]): F[List[Claimed[BsonValue]]] =
        val claimed = results.collect { case Right(Some(document)) => toClaimed(document) }
        results.collectFirst { case Left(error) => error } match
          case Some(error) if claimed.isEmpty => F.raiseError(error)
          case _                              => F.pure(claimed)

      def joinAll(fibers: List[Fiber[F, Either[Throwable, Option[BsonDocument]]]], done: List[Either[Throwable, Option[BsonDocument]]]): F[List[Claimed[BsonValue]]] =
        fibers match
          case Nil           => settle(done.reverse)
          case fiber :: rest => F.flatMap(fiber.join)(result => joinAll(rest, result :: done))

      def startAll(remaining: Int, fibers: List[Fiber[F, Either[Throwable, Option[BsonDocument]]]]): F[List[Claimed[BsonValue]]] =
        if remaining <= 0 then joinAll(fibers.reverse, Nil)
        else F.flatMap(F.start(F.attempt(claimOne)))(fiber => startAll(remaining - 1, fiber :: fibers))

      if upTo == 1 then F.flatMap(F.attempt(claimOne))(result => settle(List(result)))
      else startAll(upTo, Nil)

  def extend(claim: Claimed[BsonValue], by: FiniteDuration)(using F: Effect[F]): F[LeaseResult] =
    val filter   = runningFilter(claim)
    val until    = add(nowExpr, long(by.toMillis))
    val pipeline = List(doc("$set" -> doc("leaseUntil" -> until)))
    findByUpdate(None, filter, pipeline, FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)).map {
      case Some(document) => LeaseResult.Extended(instantOf(document, "leaseUntil"))
      case None           => LeaseResult.Late
    }

  def finish(claim: Claimed[BsonValue])(using F: Effect[F]): F[LeaseResult] =
    val pipeline = List(
      doc(
        "$set" -> doc(
          "state"      -> litString("done"),
          "finishedAt" -> nowExpr,
          "expiresAt"  -> add(nowExpr, long(claim.retention.getOrElse(retention).toMillis)),
        ),
      ),
      unset((List("owner", "leaseUntil") ++ (if dropPayloadOnFinish then List("payload") else Nil))*),
    )
    findByUpdate(None, runningFilter(claim), pipeline, FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)).map {
      case Some(_) => LeaseResult.Accepted
      case None    => LeaseResult.Late
    }

  def fail(claim: Claimed[BsonValue], failure: Failure, retryIn: Option[FiniteDuration])(using F: Effect[F]): F[LeaseResult] =
    val errorDoc = encodeFailure(failure)
    val pipeline = retryIn match
      case Some(delay) =>
        List(
          doc(
            "$set" -> doc(
              "state"     -> litString("pending"),
              "runAt"     -> add(nowExpr, long(math.max(0L, delay.toMillis))),
              "lastError" -> lit(errorDoc),
            ),
          ),
          unset("owner", "leaseUntil"),
        )
      case None        =>
        val deadFields = deadRetention match
          case Some(duration) =>
            doc("state" -> litString("dead"), "finishedAt" -> nowExpr, "lastError" -> lit(errorDoc), "expiresAt" -> add(nowExpr, long(duration.toMillis)))
          case None           => doc("state" -> litString("dead"), "finishedAt" -> nowExpr, "lastError" -> lit(errorDoc))
        List(
          doc(
            "$set" -> deadFields,
          ),
          if deadRetention.isDefined then unset("owner", "leaseUntil") else unset("owner", "leaseUntil", "expiresAt"),
        )
    val write    = findByUpdate(None, runningFilter(claim), pipeline, FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)).map {
      case Some(_) => LeaseResult.Accepted
      case None    => LeaseResult.Late
    }
    retryIn match
      case Some(_) =>
        F.handleErrorWith(write) { error =>
          if isDuplicate(error) then supersede(claim) else F.raiseError(error)
        }
      case None    => write

  def returnNow(claim: Claimed[BsonValue])(using F: Effect[F]): F[LeaseResult] =
    val pipeline = List(
      doc(
        "$set" -> doc(
          "state"    -> litString("pending"),
          "runAt"    -> nowExpr,
          "attempts" -> cond(
            doc("$gt"       -> arr(doc("$subtract" -> arr(field("attempts"), int(1))), int(0))),
            doc("$subtract" -> arr(field("attempts"), int(1))),
            int(0),
          ),
        ),
      ),
      unset("owner", "leaseUntil", "expiresAt"),
    )
    F.handleErrorWith(
      findByUpdate(None, runningFilter(claim), pipeline, FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)).map {
        case Some(_) => LeaseResult.Accepted
        case None    => LeaseResult.Late
      }
    ) { error =>
      if isDuplicate(error) then supersede(claim) else F.raiseError(error)
    }

  private def supersede(claim: Claimed[BsonValue])(using F: Effect[F]): F[LeaseResult] =
    val failure  = encodeFailure(Failure(FailureKind.Cancelled, "superseded by a newer pending run for the same key"))
    val pipeline = List(
      doc(
        "$set" -> doc(
          "state"      -> litString("cancelled"),
          "finishedAt" -> nowExpr,
          "expiresAt"  -> add(nowExpr, long(claim.retention.getOrElse(retention).toMillis)),
          "lastError"  -> lit(failure),
        ),
      ),
      unset("owner", "leaseUntil"),
    )
    findByUpdate(None, runningFilter(claim), pipeline, FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)).map {
      case Some(_) => LeaseResult.Accepted
      case None    => LeaseResult.Late
    }

  def reap(of: Set[String])(using F: Effect[F]): F[Int] =
    if of.isEmpty then F.pure(0)
    else
      val filter     = doc(
        "state" -> str("running"),
        "name"  -> inStrings(of.toList),
        "$expr" -> doc(
          "$and" -> arr(
            doc("$lte" -> arr(field("leaseUntil"), nowExpr)),
            doc("$gte" -> arr(field("attempts"), field("maxAttempts"))),
          )
        ),
      )
      val failure    = encodeFailure(Failure(FailureKind.Abandoned, "lease expired after the last attempt"))
      val deadFields = deadRetention match
        case Some(duration) =>
          doc("state" -> litString("dead"), "finishedAt" -> nowExpr, "lastError" -> lit(failure), "expiresAt" -> add(nowExpr, long(duration.toMillis)))
        case None           => doc("state" -> litString("dead"), "finishedAt" -> nowExpr, "lastError" -> lit(failure))
      val pipeline   = List(
        doc("$set" -> deadFields),
        if deadRetention.isDefined then unset("owner", "leaseUntil") else unset("owner", "leaseUntil", "expiresAt"),
      )
      updateManyRuns(filter, pipeline).map(_.getModifiedCount.toInt)

  def now(using F: Effect[F]): F[Instant] =
    F.map(bridge.one(database.underlying.runCommand(doc("hello" -> int(1)), classOf[BsonDocument]))) { document =>
      if document.containsKey("localTime") && document.get("localTime").isDateTime then instantOf(document, "localTime")
      else Instant.now()
    }

  def deadLetters(by: Option[String], limit: Int, after: Option[DeadCursor])(using F: Effect[F]): F[List[DeadLetter]] =
    if limit <= 0 then F.pure(Nil)
    else
      val base: List[(String, BsonValue)]       = List("state" -> str("dead")) ++ by.map(name => "name" -> str(name)).toList
      val withCursor: List[(String, BsonValue)] = after match
        case None         => base
        case Some(cursor) =>
          base ++ List(
            "$or" -> arr(
              doc("finishedAt" -> doc("$lt" -> new BsonDateTime(cursor.finishedAt.toEpochMilli))),
              doc(
                "finishedAt"   -> new BsonDateTime(cursor.finishedAt.toEpochMilli),
                "_id"          -> doc("$gt" -> str(cursor.id.value)),
              ),
            )
          )
      val publisher                             = runsRaw
        .find(doc(withCursor*), classOf[BsonDocument])
        .sort(doc("finishedAt" -> int(-1), "_id" -> int(1)))
        .limit(limit)
      bridge.list(publisher).map(_.map(toDeadLetter))

  def retryDead(id: RunId)(using F: Effect[F]): F[Change] =
    val filter   = doc("_id" -> str(id.value), "state" -> str("dead"))
    val pipeline = List(
      doc(
        "$set" -> doc(
          "state"    -> litString("pending"),
          "attempts" -> int(0),
          "runAt"    -> nowExpr,
        ),
      ),
      unset("finishedAt", "expiresAt", "owner", "leaseUntil"),
    )
    val options  = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)
    F.handleErrorWith(
      findByUpdate(None, filter, pipeline, options).flatMap {
        case Some(_) => F.pure(Change.Requeued)
        case None    => statusOf(id)
      }
    ) { error =>
      if isDuplicate(error) then F.pure(Change.KeyConflict) else F.raiseError(error)
    }

  def cancel(id: RunId)(using F: Effect[F]): F[Change] =
    val filter   = doc("_id" -> str(id.value), "state" -> doc("$in" -> arr(str("pending"), str("running"), str("dead"))))
    val pipeline = List(
      doc(
        "$set" -> doc(
          "state"      -> litString("cancelled"),
          "finishedAt" -> nowExpr,
          "expiresAt"  -> add(nowExpr, doc("$ifNull" -> arr(field("retentionMillis"), long(retention.toMillis)))),
        ),
      ),
      unset("owner", "leaseUntil"),
    )
    val options  = FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)
    findByUpdate(None, filter, pipeline, options).flatMap {
      case Some(_) => F.pure(Change.Cancelled)
      case None    => statusOf(id)
    }

  def inspect(id: RunId)(using F: Effect[F]): F[Option[Inspected[BsonValue]]] =
    bridge.option(runsRaw.find(doc("_id" -> str(id.value)), classOf[BsonDocument]).first()).map(_.map(toInspected))

  def stats(using F: Effect[F]): F[QueueStats] =
    now.flatMap { current =>
      val readyFilter  = doc("state" -> str("pending"), "runAt" -> doc("$lte" -> new BsonDateTime(current.toEpochMilli)))
      val oldest       = bridge.option(
        runsRaw.find(readyFilter, classOf[BsonDocument]).sort(doc("runAt" -> int(1), "_id" -> int(1))).limit(1).first()
      )
      val readyCount   = bridge.one(runsRaw.countDocuments(readyFilter))
      val runningCount = bridge.one(runsRaw.countDocuments(doc("state" -> str("running"))))
      val deadCount    = bridge.one(runsRaw.countDocuments(doc("state" -> str("dead"))))
      F.flatMap(oldest) { oldestDocument =>
        F.flatMap(readyCount) { ready =>
          F.flatMap(runningCount) { running =>
            F.map(deadCount) { dead =>
              val age =
                oldestDocument.map(document => FiniteDuration(math.max(0L, current.toEpochMilli - instantOf(document, "runAt").toEpochMilli), TimeUnit.MILLISECONDS))
              QueueStats(ready, running, dead, age)
            }
          }
        }
      }
    }

  def findByKey(name: String, key: String)(using F: Effect[F]): F[Option[Inspected[BsonValue]]] =
    bridge
      .option(runsRaw.find(doc("name" -> str(name), "key" -> str(key)), classOf[BsonDocument]).sort(doc("createdAt" -> int(-1), "_id" -> int(-1))).limit(1).first())
      .map(_.map(toInspected))

  def pending(of: Set[String], limit: Int)(using F: Effect[F]): F[List[Inspected[BsonValue]]] =
    if limit <= 0 then F.pure(Nil)
    else
      val filter = doc(List("state" -> str("pending")) ++ (if of.isEmpty then Nil else List("name" -> inStrings(of.toList)))*)
      bridge.list(runsRaw.find(filter, classOf[BsonDocument]).sort(doc("runAt" -> int(1), "_id" -> int(1))).limit(limit)).map(_.map(toInspected))

  def running(of: Set[String], limit: Int)(using F: Effect[F]): F[List[Inspected[BsonValue]]] =
    if limit <= 0 then F.pure(Nil)
    else
      val filter = doc(List("state" -> str("running")) ++ (if of.isEmpty then Nil else List("name" -> inStrings(of.toList)))*)
      bridge.list(runsRaw.find(filter, classOf[BsonDocument]).sort(doc("leaseUntil" -> int(1), "_id" -> int(1))).limit(limit)).map(_.map(toInspected))

  def schedules(of: Set[String], limit: Int)(using F: Effect[F]): F[List[ScheduleInfo]] =
    if limit <= 0 then F.pure(Nil)
    else
      val filter = if of.isEmpty then new BsonDocument() else doc("errandName" -> inStrings(of.toList))
      listSchedules(filter).map { documents =>
        documents.map { document =>
          ScheduleInfo(
            ScheduleId(document.getString("_id").getValue),
            document.getString("errandName").getValue,
            decodeRule(document.get("rule").asDocument()),
            decodeMissed(document.getString("missed").getValue),
            instantOf(document, "nextAt"),
          )
        }
          .sortBy(info => (info.nextAt.toEpochMilli, info.id.value))
          .take(limit)
      }

  def statsByKind(using F: Effect[F]): F[Map[String, QueueStats]] =
    now.flatMap { current =>
      val date                                                         = new BsonDateTime(current.toEpochMilli)
      def grouped(pipeline: List[BsonDocument]): F[List[BsonDocument]] =
        bridge.list(runsRaw.aggregate(pipeline.asJava, classOf[BsonDocument]))
      val readyPipeline                                                = List(
        doc("$match" -> doc("state" -> str("pending"), "runAt" -> doc("$lte" -> date))),
        doc("$group" -> doc("_id" -> str("$name"), "count" -> doc("$sum" -> int(1)), "oldest" -> doc("$min" -> str("$runAt")))),
      )
      val runningPipeline                                              = List(
        doc("$match" -> doc("state" -> str("running"))),
        doc("$group" -> doc("_id" -> str("$name"), "count" -> doc("$sum" -> int(1)))),
      )
      val deadPipeline                                                 = List(
        doc("$match" -> doc("state" -> str("dead"))),
        doc("$group" -> doc("_id" -> str("$name"), "count" -> doc("$sum" -> int(1)))),
      )
      F.flatMap(grouped(readyPipeline)) { readyDocs =>
        F.flatMap(grouped(runningPipeline)) { runningDocs =>
          F.map(grouped(deadPipeline)) { deadDocs =>
            def entries(documents: List[BsonDocument]): Map[String, BsonDocument] =
              documents.map(document => document.getString("_id").getValue -> document).toMap
            def count(document: Option[BsonDocument]): Long                       =
              document.map(_.getNumber("count").longValue()).getOrElse(0L)
            val ready                                                             = entries(readyDocs)
            val running                                                           = entries(runningDocs)
            val dead                                                              = entries(deadDocs)
            (ready.keySet ++ running.keySet ++ dead.keySet).map { name =>
              val age =
                ready.get(name).map(document => FiniteDuration(math.max(0L, current.toEpochMilli - instantOf(document, "oldest").toEpochMilli), TimeUnit.MILLISECONDS))
              name -> QueueStats(count(ready.get(name)), count(running.get(name)), count(dead.get(name)), age)
            }.toMap
          }
        }
      }
    }

  private def statusOf(id: RunId)(using F: Effect[F]): F[Change] =
    bridge.option(runsRaw.find(doc("_id" -> str(id.value)), classOf[BsonDocument]).first()).map {
      case None    => Change.NotFound
      case Some(_) => Change.WrongState
    }

  private def runningFilter(claim: Claimed[BsonValue]): BsonDocument =
    doc("_id" -> str(claim.id.value), "state" -> str("running"), "leaseToken" -> long(claim.leaseToken))

  private def findByUpdate(
      session: Option[ClientSession],
      filter: BsonDocument,
      pipeline: List[BsonDocument],
      options: FindOneAndUpdateOptions,
  ): F[Option[BsonDocument]] =
    bridge.option {
      session match
        case Some(value) => runsRaw.findOneAndUpdate(value, filter, pipeline.asJava, options)
        case None        => runsRaw.findOneAndUpdate(filter, pipeline.asJava, options)
    }

  private def findByUpdateSchedules(
      session: Option[ClientSession],
      filter: BsonDocument,
      update: BsonDocument,
      options: FindOneAndUpdateOptions,
  ): F[Option[BsonDocument]] =
    bridge.option {
      session match
        case Some(value) => schedulesRaw.findOneAndUpdate(value, filter, update, options)
        case None        => schedulesRaw.findOneAndUpdate(filter, update, options)
    }

  private def findByUpdateSchedulesPipeline(
      session: Option[ClientSession],
      filter: BsonDocument,
      pipeline: List[BsonDocument],
      options: FindOneAndUpdateOptions,
  ): F[Option[BsonDocument]] =
    bridge.option {
      session match
        case Some(value) => schedulesRaw.findOneAndUpdate(value, filter, pipeline.asJava, options)
        case None        => schedulesRaw.findOneAndUpdate(filter, pipeline.asJava, options)
    }

  private def updateSchedules(session: Option[ClientSession], filter: BsonDocument, update: BsonDocument)(using F: Effect[F]): F[Unit] =
    F.void(bridge.unit {
      session match
        case Some(value) => schedulesRaw.updateOne(value, filter, update)
        case None        => schedulesRaw.updateOne(filter, update)
    })

  private def deleteOneSchedules(session: Option[ClientSession], filter: BsonDocument): F[DeleteResult] =
    bridge.one {
      session match
        case Some(value) => schedulesRaw.deleteOne(value, filter)
        case None        => schedulesRaw.deleteOne(filter)
    }

  private def listSchedules(doc: BsonDocument): F[List[BsonDocument]] =
    bridge.list(schedulesRaw.find(doc, classOf[BsonDocument]))

  private def distinctNames(filter: BsonDocument): F[List[String]] =
    bridge.list(runsRaw.distinct("name", filter, classOf[String]))

  private def upsertOccurrence(id: RunId, runDocument: BsonDocument)(using F: Effect[F]): F[Unit] =
    val update  = doc("$setOnInsert" -> runDocument)
    val options = UpdateOptions().upsert(true)
    F.void(bridge.unit(runsRaw.updateOne(doc("_id" -> str(id.value)), update, options)))

  private def updateManyRuns(filter: BsonDocument, pipeline: List[BsonDocument]): F[UpdateResult] =
    bridge.one(runsRaw.updateMany(filter, pipeline.asJava))

  private def toClaimed(document: BsonDocument): Claimed[BsonValue] =
    Claimed(
      id = RunId(idOf(document).getOrElse(throw IllegalStateException("a run document has no _id"))),
      name = document.getString("name").getValue,
      payload = if document.containsKey("payload") then document.get("payload") else BsonNull.VALUE,
      attempt = intValue(document, "attempts"),
      maxAttempts = intValue(document, "maxAttempts"),
      retry = decodeRetry(document.get("retry").asDocument(), intValue(document, "maxAttempts")),
      enqueuedAt = instantOf(document, "createdAt"),
      startedAt = if document.containsKey("startedAt") then instantOf(document, "startedAt") else instantOf(document, "runAt"),
      leaseToken = longValue(document, "leaseToken"),
      owner = if document.containsKey("owner") then document.getString("owner").getValue else "",
      retention = if document.containsKey("retentionMillis") then Some(FiniteDuration(longValue(document, "retentionMillis"), TimeUnit.MILLISECONDS)) else None,
    )

  private def toDeadLetter(document: BsonDocument): DeadLetter =
    DeadLetter(
      id = RunId(idOf(document).getOrElse("")),
      name = document.getString("name").getValue,
      attempts = intValue(document, "attempts"),
      lastError = decodeFailure(document),
      finishedAt = instantOf(document, "finishedAt"),
    )

  private def toInspected(document: BsonDocument): Inspected[BsonValue] =
    Inspected(
      id = RunId(idOf(document).getOrElse("")),
      name = document.getString("name").getValue,
      payload = if document.containsKey("payload") then document.get("payload") else BsonNull.VALUE,
      state = decodeRunState(document.getString("state").getValue),
      attempts = intValue(document, "attempts"),
      maxAttempts = intValue(document, "maxAttempts"),
      retry = decodeRetry(document.get("retry").asDocument(), intValue(document, "maxAttempts")),
      enqueuedAt = instantOf(document, "createdAt"),
      runAt = instantOf(document, "runAt"),
      lastError = decodeFailure(document),
      finishedAt = if document.containsKey("finishedAt") then Some(instantOf(document, "finishedAt")) else None,
      key = if document.containsKey("key") then Some(document.getString("key").getValue) else None,
      owner = if document.containsKey("owner") then Some(document.getString("owner").getValue) else None,
      leaseUntil = if document.containsKey("leaseUntil") then Some(instantOf(document, "leaseUntil")) else None,
      startedAt = if document.containsKey("startedAt") then Some(instantOf(document, "startedAt")) else None,
      expiresAt = if document.containsKey("expiresAt") then Some(instantOf(document, "expiresAt")) else None,
    )

  private def decodeRunState(text: String): RunState = text match
    case "pending"   => RunState.Pending
    case "running"   => RunState.Running
    case "done"      => RunState.Done
    case "dead"      => RunState.Dead
    case "cancelled" => RunState.Cancelled
    case other       => throw IllegalArgumentException(s"unknown run state '$other'")

  private def ensureIndexes(using F: Effect[F]): F[Unit] =
    val runIndexes: List[(String, BsonDocument, Option[BsonDocument], Boolean, Option[Long])]      = List(
      ("pending_by_kind", doc("name" -> int(1), "runAt" -> int(1), "_id" -> int(1)), Some(doc("state" -> str("pending"))), false, None),
      ("pending_by_time", doc("runAt" -> int(1), "_id" -> int(1)), Some(doc("state" -> str("pending"))), false, None),
      ("lease", doc("state" -> int(1), "name" -> int(1), "leaseUntil" -> int(1), "_id" -> int(1)), Some(doc("state" -> str("running"))), false, None),
      ("dead_listing", doc("state" -> int(1), "finishedAt" -> int(-1), "_id" -> int(1)), Some(doc("state" -> str("dead"))), false, None),
      ("dead_by_name", doc("state" -> int(1), "name" -> int(1), "finishedAt" -> int(-1), "_id" -> int(1)), Some(doc("state" -> str("dead"))), false, None),
      ("expiresAt", doc("expiresAt" -> int(1)), None, false, Some(0L)),
      ("by_key", doc("name" -> int(1), "key" -> int(1), "createdAt" -> int(-1), "_id" -> int(-1)), Some(doc("key" -> doc("$exists" -> bool(true)))), false, None),
      ("unique_key_pending", doc("name" -> int(1), "key" -> int(1)), Some(doc("state" -> str("pending"), "key" -> doc("$exists" -> bool(true)))), true, None),
      (
        "unique_key_strict",
        doc("name" -> int(1), "strictKey" -> int(1)),
        Some(doc("state" -> doc("$in" -> arr(str("pending"), str("running"))), "strictKey" -> doc("$exists" -> bool(true)))),
        true,
        None,
      ),
    )
    val scheduleIndexes: List[(String, BsonDocument, Option[BsonDocument], Boolean, Option[Long])] = List(
      ("nextAt", doc("nextAt" -> int(1)), None, false, None)
    )
    bridge
      .list(runsRaw.listIndexes(classOf[BsonDocument]))
      .flatMap(existing => F.flatMap(ensureOne(runsRaw, existing, runIndexes))(_ => dropLegacyKeyIndex(existing)))
      .flatMap { _ =>
        bridge.list(schedulesRaw.listIndexes(classOf[BsonDocument])).flatMap { existing =>
          ensureOne(schedulesRaw, existing, scheduleIndexes)
        }
      }

  private def dropLegacyKeyIndex(existing: List[BsonDocument])(using F: Effect[F]): F[Unit] =
    if !existing.exists(_.getString("name").getValue == MongoErrands.LegacyKeyIndex) then F.unit
    else
      F.handleErrorWith(bridge.unit(runsRaw.dropIndex(MongoErrands.LegacyKeyIndex))) {
        case missing: MongoCommandException if missing.getErrorCode == MongoErrands.IndexNotFound => F.unit
        case error                                                                                => F.raiseError(error)
      }

  private def ensureOne(
      collection: RSMongoCollection[BsonDocument],
      existing: List[BsonDocument],
      desired: List[(String, BsonDocument, Option[BsonDocument], Boolean, Option[Long])],
  )(using F: Effect[F]): F[Unit] =
    F.foreach(desired) { case (name, keys, partial, unique, ttl) =>
      existing.find(_.getString("name").getValue == name) match
        case Some(index) =>
          val actualUnique  = index.containsKey("unique") && index.getBoolean("unique").getValue
          val actualPartial = Option.when(index.containsKey("partialFilterExpression"))(index.getDocument("partialFilterExpression"))
          val actualTtl     = Option.when(index.containsKey("expireAfterSeconds"))(index.getNumber("expireAfterSeconds").longValue())
          if index.getDocument("key") != keys || actualUnique != unique || actualPartial != partial || actualTtl != ttl then
            F.raiseError(IndexConflict(s"the index '$name' already exists with different options; drop it or choose another collection name"))
          else F.unit
        case None        =>
          createIndex(collection, name, keys, partial, unique, ttl)
    }

  private def createIndex(
      collection: RSMongoCollection[BsonDocument],
      name: String,
      keys: BsonDocument,
      partial: Option[BsonDocument],
      unique: Boolean,
      ttl: Option[Long],
  )(using F: Effect[F]): F[Unit] =
    val options = IndexOptions().name(name)
    partial.foreach(filter => options.partialFilterExpression(filter): Unit)
    if unique then options.unique(true): Unit
    ttl.foreach(seconds => options.expireAfter(seconds, TimeUnit.SECONDS): Unit)
    F.void(bridge.list(collection.createIndex(keys, options)))

object MongoErrands:
  type Posting[F[*]] = ErrandPosting[F, ClientSession] { type Encoded = BsonValue }

  val DefaultRunsCollection: String      = "errand_runs"
  val DefaultSchedulesCollection: String = "errand_schedules"
  val DefaultRetention: FiniteDuration   = FiniteDuration(7, TimeUnit.DAYS)
  val MinimumWireVersion: Int            = 17

  private val DuplicateKeyRetries = 10
  private val LegacyKeyIndex      = "unique_key_active"
  private val IndexNotFound       = 27

  def create[F[*], S[*]](
      database: MongoDatabase[F, S],
      runsCollection: String = DefaultRunsCollection,
      schedulesCollection: String = DefaultSchedulesCollection,
      keyScope: KeyScope = KeyScope.Pending,
      retention: FiniteDuration = DefaultRetention,
      deadRetention: Option[FiniteDuration] = None,
      dropPayloadOnFinish: Boolean = false,
  )(using F: Effect[F], bridge: RsBridge[F, S]): F[MongoErrands[F, S]] =
    if retention.toMillis < 0 then F.raiseError(InvalidConfiguration("retention must not be negative"))
    else if deadRetention.exists(_.toMillis < 0) then F.raiseError(InvalidConfiguration("deadRetention must not be negative"))
    else
      F.flatMap(bridge.one(database.underlying.runCommand(new BsonDocument("hello", new BsonInt32(1)), classOf[BsonDocument]))) { hello =>
        val wire = if hello.containsKey("maxWireVersion") && hello.get("maxWireVersion").isNumber then hello.getNumber("maxWireVersion").intValue else 0
        if wire < MinimumWireVersion then
          F.raiseError(UnsupportedMongoVersion(s"errand4s needs MongoDB 6.0 or newer (wire version $MinimumWireVersion+), the server reports wire version $wire"))
        else
          val canTransact = hello.containsKey("setName") || (hello.containsKey("msg") && hello.getString("msg").getValue == "isdbgrid")
          val store       =
            new MongoErrands[F, S](database, runsCollection, schedulesCollection, keyScope, retention, deadRetention, dropPayloadOnFinish, canTransact, wire)(using
              bridge
            )
          F.map(store.ensureIndexes)(_ => store)
      }

  def create[F[*], S[*]](database: MongoDatabase[F, S], config: MongoErrandsConfig)(using F: Effect[F], bridge: RsBridge[F, S]): F[MongoErrands[F, S]] =
    create(
      database,
      config.runsCollection,
      config.schedulesCollection,
      config.keyScope,
      config.retention,
      config.deadRetention,
      config.dropPayloadOnFinish,
    )
