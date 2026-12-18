package errand4s.testkit

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import errand4s.*

private[errand4s] final class RunnerHooks[F[*]](
    val beforeAdvance: () => F[Unit],
    val beforeActionable: () => F[Unit],
    val beforeTake: () => F[Unit],
    val afterTake: () => F[Unit],
    val beforeFinish: () => F[Unit],
    val beforeExtend: () => F[Unit],
    val beforeReturn: () => F[Unit],
)

private[errand4s] final class Hooked[F[*], Tx, E](inner: Errands[F, Tx] { type Encoded = E }, hooks: RunnerHooks[F]) extends Errands[F, Tx]:
  type Encoded = E

  def unitCodec: Codec[Unit, E] = inner.unitCodec

  def enqueue[A](submission: Submission[A], after: FiniteDuration, key: String | Option[String], id: Option[RunId])(using
      Effect[F],
      Codec[A, E],
      TxContext[Tx],
  ): F[Enqueued] = inner.enqueue(submission, after, key, id)

  def scheduleSubmission[A](submission: Submission[A], rule: ScheduleRule, missed: Missed, id: Option[ScheduleId])(using
      Effect[F],
      Codec[A, E],
      TxContext[Tx],
  ): F[ScheduleId] = inner.scheduleSubmission(submission, rule, missed, id)

  def unschedule(id: ScheduleId)(using Effect[F], TxContext[Tx]): F[Change] = inner.unschedule(id)

  def advanceSchedules(of: Set[String], grace: FiniteDuration)(using F: Effect[F]): F[Int] =
    F.flatMap(hooks.beforeAdvance())(_ => inner.advanceSchedules(of, grace))

  def actionable(of: Set[String], includeExpired: Boolean)(using F: Effect[F]): F[List[String]] =
    F.flatMap(hooks.beforeActionable())(_ => inner.actionable(of, includeExpired))

  def take(upTo: Int, of: Set[String], worker: WorkerId, lease: FiniteDuration, includeExpired: Boolean)(using F: Effect[F]): F[List[Claimed[E]]] =
    F.flatMap(hooks.beforeTake())(_ => F.flatMap(inner.take(upTo, of, worker, lease, includeExpired))(claims => F.map(hooks.afterTake())(_ => claims)))

  def extend(claim: Claimed[E], by: FiniteDuration)(using F: Effect[F]): F[LeaseResult] =
    F.flatMap(hooks.beforeExtend())(_ => inner.extend(claim, by))

  def finish(claim: Claimed[E])(using F: Effect[F]): F[LeaseResult] =
    F.flatMap(hooks.beforeFinish())(_ => inner.finish(claim))

  def fail(claim: Claimed[E], failure: Failure, retryIn: Option[FiniteDuration])(using F: Effect[F]): F[LeaseResult] =
    inner.fail(claim, failure, retryIn)

  def returnNow(claim: Claimed[E])(using F: Effect[F]): F[LeaseResult] =
    F.flatMap(hooks.beforeReturn())(_ => inner.returnNow(claim))

  def reap(of: Set[String])(using F: Effect[F]): F[Int] = inner.reap(of)

  def now(using Effect[F]): F[Instant] = inner.now

  def deadLetters(by: Option[String], limit: Int, after: Option[DeadCursor])(using Effect[F]): F[List[DeadLetter]] = inner.deadLetters(by, limit, after)

  def retryDead(id: RunId)(using Effect[F]): F[Change] = inner.retryDead(id)

  def cancel(id: RunId)(using Effect[F]): F[Change] = inner.cancel(id)

  def inspect(id: RunId)(using Effect[F]): F[Option[Inspected[E]]] = inner.inspect(id)

  def stats(using Effect[F]): F[QueueStats] = inner.stats

  def findByKey(name: String, key: String)(using Effect[F]): F[Option[Inspected[E]]] = inner.findByKey(name, key)

  def pending(of: Set[String], limit: Int)(using Effect[F]): F[List[Inspected[E]]] = inner.pending(of, limit)

  def running(of: Set[String], limit: Int)(using Effect[F]): F[List[Inspected[E]]] = inner.running(of, limit)

  def schedules(of: Set[String], limit: Int)(using Effect[F]): F[List[ScheduleInfo]] = inner.schedules(of, limit)

  def statsByKind(using Effect[F]): F[Map[String, QueueStats]] = inner.statsByKind

private[errand4s] object RunnerHooks:
  def apply[F[*]](
      beforeAdvance: () => F[Unit] = null,
      beforeActionable: () => F[Unit] = null,
      beforeTake: () => F[Unit] = null,
      afterTake: () => F[Unit] = null,
      beforeFinish: () => F[Unit] = null,
      beforeExtend: () => F[Unit] = null,
      beforeReturn: () => F[Unit] = null,
  )(using F: Effect[F]): RunnerHooks[F] =
    def orNothing(hook: () => F[Unit]): () => F[Unit] = Option(hook).getOrElse(() => F.unit)

    new RunnerHooks[F](
      orNothing(beforeAdvance),
      orNothing(beforeActionable),
      orNothing(beforeTake),
      orNothing(afterTake),
      orNothing(beforeFinish),
      orNothing(beforeExtend),
      orNothing(beforeReturn)
    )
  end apply
