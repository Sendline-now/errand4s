package errand4s

import java.time.Instant

import scala.concurrent.duration.{Duration, FiniteDuration}

enum KeyScope:
  case Pending
  case PendingAndRunning

enum RunState:
  case Pending
  case Running
  case Done
  case Dead
  case Cancelled

  def label: String = toString.toLowerCase

enum Enqueued:
  case Queued(runId: RunId)
  case AlreadyQueued(runId: RunId, runState: RunState = RunState.Pending)

  def id: RunId = this match
    case Queued(runId)           => runId
    case AlreadyQueued(runId, _) => runId

  def state: RunState = this match
    case Queued(_)           => RunState.Pending
    case AlreadyQueued(_, s) => s

  def isNew: Boolean = this.isInstanceOf[Queued]

enum LeaseResult:
  case Extended(until: Instant)
  case Accepted
  case Late

enum Change:
  case Requeued
  case Cancelled
  case Unscheduled
  case NotFound
  case WrongState
  case KeyConflict

  def changed: Boolean = this match
    case Requeued | Cancelled | Unscheduled  => true
    case NotFound | WrongState | KeyConflict => false

final case class Claimed[E](
    id: RunId,
    name: String,
    payload: E,
    attempt: Int,
    maxAttempts: Int,
    retry: Retry,
    enqueuedAt: Instant,
    startedAt: Instant,
    leaseToken: Long,
    owner: String,
    retention: Option[FiniteDuration] = None,
)

final case class DeadLetter(
    id: RunId,
    name: String,
    attempts: Int,
    lastError: Option[Failure],
    finishedAt: Instant,
)

final case class DeadCursor(finishedAt: Instant, id: RunId)

final case class ScheduleInfo(id: ScheduleId, errandName: String, rule: ScheduleRule, missed: Missed, nextAt: Instant)

final case class QueueStats(
    ready: Long,
    running: Long,
    dead: Long,
    oldestReadyAge: Option[FiniteDuration],
)

final case class Inspected[E](
    id: RunId,
    name: String,
    payload: E,
    state: RunState,
    attempts: Int,
    maxAttempts: Int,
    retry: Retry,
    enqueuedAt: Instant,
    runAt: Instant,
    lastError: Option[Failure],
    finishedAt: Option[Instant],
    key: Option[String] = None,
    owner: Option[String] = None,
    leaseUntil: Option[Instant] = None,
    startedAt: Option[Instant] = None,
    expiresAt: Option[Instant] = None,
)

trait ErrandPosting[F[*], Tx]:
  type Encoded

  def unitCodec: Codec[Unit, Encoded]

  def scheduleSubmission[A](submission: Submission[A], rule: ScheduleRule, missed: Missed, id: Option[ScheduleId])(using
      Effect[F],
      Codec[A, Encoded],
      TxContext[Tx],
  ): F[ScheduleId]

  def enqueue[A](submission: Submission[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "", id: Option[RunId] = None)(using
      Effect[F],
      Codec[A, Encoded],
      TxContext[Tx],
  ): F[Enqueued]

  def enqueue[A](submission: Submission[A], id: RunId)(using Effect[F], Codec[A, Encoded], TxContext[Tx]): F[Enqueued] =
    enqueue(submission, id = Some(id))

  def enqueueAuto[A](submission: Submission[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "", id: Option[RunId] = None)(using
      Effect[F],
      Codec[A, Encoded],
  ): F[Enqueued] =
    enqueue(submission, after, key, id)(using summon[Effect[F]], summon[Codec[A, Encoded]], TxContext.none)

  def enqueueAuto[A](submission: Submission[A], id: RunId)(using Effect[F], Codec[A, Encoded]): F[Enqueued] =
    enqueueAuto(submission, id = Some(id))

  def enqueue[A](submission: Submission[A], options: EnqueueOptions)(using Effect[F], Codec[A, Encoded], TxContext[Tx]): F[Enqueued] =
    enqueue(submission, options.after, options.key, options.id)

  def enqueueAuto[A](submission: Submission[A], options: EnqueueOptions)(using Effect[F], Codec[A, Encoded]): F[Enqueued] =
    enqueueAuto(submission, options.after, options.key, options.id)

  def enqueueAll[A](entries: Iterable[(Submission[A], EnqueueOptions)])(using F: Effect[F], codec: Codec[A, Encoded], tx: TxContext[Tx]): F[List[Enqueued]] =
    def loop(remaining: List[(Submission[A], EnqueueOptions)], done: List[Enqueued]): F[List[Enqueued]] =
      remaining match
        case Nil                           => F.pure(done.reverse)
        case (submission, options) :: rest => F.flatMap(enqueue(submission, options))(enqueued => loop(rest, enqueued :: done))
    loop(entries.toList, Nil)

  def enqueueAll[A](submissions: Iterable[Submission[A]], after: FiniteDuration = Duration.Zero)(using
      F: Effect[F],
      codec: Codec[A, Encoded],
      tx: TxContext[Tx],
  ): F[List[Enqueued]] =
    if after.toMillis < 0 then F.raiseError(IllegalArgumentException("after must not be negative"))
    else enqueueAll(submissions.map(_ -> EnqueueOptions.default.withAfter(after)))

  def enqueueAllAuto[A](entries: Iterable[(Submission[A], EnqueueOptions)])(using Effect[F], Codec[A, Encoded]): F[List[Enqueued]] =
    enqueueAll(entries)(using summon[Effect[F]], summon[Codec[A, Encoded]], TxContext.none)

  def enqueueAllAuto[A](submissions: Iterable[Submission[A]], after: FiniteDuration = Duration.Zero)(using Effect[F], Codec[A, Encoded]): F[List[Enqueued]] =
    enqueueAll(submissions, after)(using summon[Effect[F]], summon[Codec[A, Encoded]], TxContext.none)

  def schedule[A](submission: Submission[A], rule: ScheduleRule, missed: Missed = Missed.Once, id: Option[ScheduleId] = None)(using
      Effect[F],
      Codec[A, Encoded],
      TxContext[Tx],
  ): F[ScheduleId] =
    scheduleSubmission(submission, rule, missed, id)

  def scheduleAuto[A](submission: Submission[A], rule: ScheduleRule, missed: Missed = Missed.Once, id: Option[ScheduleId] = None)(using
      Effect[F],
      Codec[A, Encoded],
  ): F[ScheduleId] =
    scheduleSubmission(submission, rule, missed, id)(using summon[Effect[F]], summon[Codec[A, Encoded]], TxContext.none)

  def scheduleUnit(errand: Errand[Unit], rule: ScheduleRule, missed: Missed = Missed.Once, id: Option[ScheduleId] = None)(using
      Effect[F],
      TxContext[Tx],
  ): F[ScheduleId] =
    scheduleSubmission(errand(()), rule, missed, id)(using summon[Effect[F]], unitCodec, summon[TxContext[Tx]])

  def scheduleUnitAuto(errand: Errand[Unit], rule: ScheduleRule, missed: Missed = Missed.Once, id: Option[ScheduleId] = None)(using
      Effect[F],
  ): F[ScheduleId] =
    scheduleSubmission(errand(()), rule, missed, id)(using summon[Effect[F]], unitCodec, TxContext.none)

  def unschedule(id: ScheduleId)(using Effect[F], TxContext[Tx]): F[Change]

  def unscheduleAuto(id: ScheduleId)(using Effect[F]): F[Change] =
    unschedule(id)(using summon[Effect[F]], TxContext.none)

  def findByKey(name: String, key: String)(using Effect[F]): F[Option[Inspected[Encoded]]]

trait ErrandExecution[F[*]]:
  type Encoded

  def advanceSchedules(of: Set[String], grace: FiniteDuration)(using Effect[F]): F[Int]

  def actionable(of: Set[String], includeExpired: Boolean)(using Effect[F]): F[List[String]]

  def take(upTo: Int, of: Set[String], worker: WorkerId, lease: FiniteDuration, includeExpired: Boolean)(using Effect[F]): F[List[Claimed[Encoded]]]

  def extend(claim: Claimed[Encoded], by: FiniteDuration)(using Effect[F]): F[LeaseResult]

  def finish(claim: Claimed[Encoded])(using Effect[F]): F[LeaseResult]

  def fail(claim: Claimed[Encoded], failure: Failure, retryIn: Option[FiniteDuration])(using Effect[F]): F[LeaseResult]

  def returnNow(claim: Claimed[Encoded])(using Effect[F]): F[LeaseResult]

  def reap(of: Set[String])(using Effect[F]): F[Int]

  def now(using Effect[F]): F[Instant]

  def deadLetters(by: Option[String], limit: Int, after: Option[DeadCursor])(using Effect[F]): F[List[DeadLetter]]

  def retryDead(id: RunId)(using Effect[F]): F[Change]

  def cancel(id: RunId)(using Effect[F]): F[Change]

  def inspect(id: RunId)(using Effect[F]): F[Option[Inspected[Encoded]]]

  def stats(using Effect[F]): F[QueueStats]

  def pending(of: Set[String], limit: Int)(using Effect[F]): F[List[Inspected[Encoded]]]

  def running(of: Set[String], limit: Int)(using Effect[F]): F[List[Inspected[Encoded]]]

  def schedules(of: Set[String], limit: Int)(using Effect[F]): F[List[ScheduleInfo]]

  def statsByKind(using Effect[F]): F[Map[String, QueueStats]]

  def retryAllDead(name: String, limit: Int = 1000)(using F: Effect[F]): F[Int] =
    def loop(remaining: List[DeadLetter], count: Int): F[Int] =
      remaining match
        case Nil          => F.pure(count)
        case head :: tail =>
          F.flatMap(retryDead(head.id)) {
            case Change.Requeued => loop(tail, count + 1)
            case _               => loop(tail, count)
          }
    F.flatMap(deadLetters(Some(name), limit, None))(entries => loop(entries, 0))

trait Errands[F[*], Tx] extends ErrandPosting[F, Tx], ErrandExecution[F]:
  type Encoded

  def unscheduleExcept(keep: Set[ScheduleId])(using F: Effect[F], tx: TxContext[Tx]): F[Int] =
    def loop(ids: List[ScheduleId], removed: Int): F[Int] =
      ids match
        case Nil          => F.pure(removed)
        case head :: tail =>
          F.flatMap(unschedule(head)(using F, tx)) {
            case Change.Unscheduled => loop(tail, removed + 1)
            case _                  => loop(tail, removed)
          }
    F.flatMap(schedules(Set.empty, Int.MaxValue))(all => loop(all.map(_.id).filterNot(keep.contains), 0))

  def unscheduleExceptAuto(keep: Set[ScheduleId])(using F: Effect[F]): F[Int] =
    unscheduleExcept(keep)(using F, TxContext.none)

object Keys:
  def normalize(key: String | Option[String]): Option[String] = key match
    case value: String => Option(value).filter(_.nonEmpty)
    case Some(value)   => Option(value).filter(_.nonEmpty)
    case None          => None
