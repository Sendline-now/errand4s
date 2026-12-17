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
  case AlreadyQueued(runId: RunId)

  def id: RunId = this match
    case Queued(runId)        => runId
    case AlreadyQueued(runId) => runId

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
)

trait ErrandPosting[F[*], Tx]:
  type Encoded

  def unitCodec: Codec[Unit, Encoded]

  def scheduleSubmission[A](submission: Submission[A], rule: ScheduleRule, missed: Missed, id: Option[ScheduleId])(using
      Effect[F],
      Codec[A, Encoded],
      TxContext[Tx],
  ): F[ScheduleId]

  def enqueue[A](submission: Submission[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "")(using
      Effect[F],
      Codec[A, Encoded],
      TxContext[Tx],
  ): F[Enqueued]

  def enqueueAuto[A](submission: Submission[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "")(using
      Effect[F],
      Codec[A, Encoded],
  ): F[Enqueued] =
    enqueue(submission, after, key)(using summon[Effect[F]], summon[Codec[A, Encoded]], TxContext.none)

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

  def findByKey(name: String, key: String)(using Effect[F]): F[Option[Inspected[Encoded]]]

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

object Keys:
  def normalize(key: String | Option[String]): Option[String] = key match
    case value: String => Option(value).filter(_.nonEmpty)
    case Some(value)   => Option(value).filter(_.nonEmpty)
    case None          => None
