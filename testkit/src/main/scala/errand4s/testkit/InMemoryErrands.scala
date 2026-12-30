package errand4s.testkit

import java.time.Instant
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

import scala.concurrent.duration.{Duration, FiniteDuration}
import errand4s.*

private[testkit] final case class RunRecord[E](
    id: RunId,
    name: String,
    payload: E,
    state: RunState,
    runAt: Instant,
    createdAt: Instant,
    attempts: Int,
    maxAttempts: Int,
    retry: Retry,
    leaseToken: Long,
    owner: Option[String],
    leaseUntil: Option[Instant],
    startedAt: Option[Instant],
    key: Option[String],
    lastError: Option[Failure],
    finishedAt: Option[Instant],
    expiresAt: Option[Instant],
    retention: FiniteDuration,
    strict: Boolean = false,
):
  def claimed(worker: String, lease: FiniteDuration, started: Instant): RunRecord[E] =
    copy(
      state = RunState.Running,
      attempts = attempts + 1,
      leaseToken = leaseToken + 1,
      owner = Some(worker),
      leaseUntil = Some(started.plusNanos(lease.toNanos)),
      startedAt = Some(started),
    )

private[testkit] final case class ScheduleRecord[E](
    id: ScheduleId,
    errandName: String,
    payload: E,
    rule: ScheduleRule,
    missed: Missed,
    retry: Retry,
    retention: Option[FiniteDuration],
    nextAt: Instant,
    pendingWindow: Option[ScheduleWindow],
)

private[testkit] final class StoreState[E](val clock: ManualClock, var runs: Map[RunId, RunRecord[E]], var schedules: Map[ScheduleId, ScheduleRecord[E]]):
  val lock = new ReentrantLock()

final class InMemoryTx[E] private[testkit] (
    private[testkit] val state: StoreState[E],
    private[testkit] val baseRuns: Map[RunId, RunRecord[E]],
    private[testkit] val baseSchedules: Map[ScheduleId, ScheduleRecord[E]],
)

final class InMemoryErrands[F[*], E](
    val clock: ManualClock = ManualClock(),
    val keyScope: KeyScope = KeyScope.Pending,
    val retention: FiniteDuration = InMemoryErrands.DefaultRetention,
    val deadRetention: Option[FiniteDuration] = None,
    val dropPayloadOnFinish: Boolean = false,
) extends Errands[F, InMemoryTx[E]]:
  type Encoded = E

  if retention.toMillis < 0 then throw InvalidConfiguration("retention must not be negative")
  if deadRetention.exists(_.toMillis < 0) then throw InvalidConfiguration("deadRetention must not be negative")

  private val global = new StoreState[E](clock, Map.empty, Map.empty)

  def unitCodec: Codec[Unit, E] = new Codec[Unit, E]:
    def encode(value: Unit): Either[CodecException, E]   = Right(null.asInstanceOf[E])
    def decode(encoded: E): Either[CodecException, Unit] = Right(())

  private def normalized(key: String | Option[String]): Option[String] = Keys.normalize(key)

  private def activeForKey(state: StoreState[E], name: String, key: String, exclude: Option[RunId] = None, strict: Boolean = false): Option[RunRecord[E]] =
    state.runs.values.find { run =>
      run.name == name && run.key.contains(key) && !exclude.contains(run.id) && (run.state match
        case RunState.Pending => true
        case RunState.Running => strict
        case _                => false)
    }

  def enqueue[A](submission: Submission[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "", id: Option[RunId] = None)(using
      F: Effect[F],
      codec: Codec[A, E],
      tx: TxContext[InMemoryTx[E]],
  ): F[Enqueued] =
    if submission.errand.name.trim.isEmpty then F.raiseError(IllegalArgumentException("errand name must not be empty"))
    else if after.toMillis < 0 then F.raiseError(IllegalArgumentException("after must not be negative"))
    else
      val keyValue = normalized(key)
      codec.encode(submission.payload) match
        case Left(error)    => F.raiseError(error)
        case Right(encoded) =>
          val state = tx.transaction.map(_.state).getOrElse(global)
          F.delay {
            state.lock.lock()
            try
              val now      = clock.now
              val strict   = submission.errand.effectiveKeyScope(keyScope) == KeyScope.PendingAndRunning
              val enqueued = id.flatMap(state.runs.get) match
                case Some(existing) => Enqueued.AlreadyQueued(existing.id, existing.state)
                case None           =>
                  keyValue.flatMap(value => activeForKey(state, submission.errand.name, value, strict = strict)) match
                    case Some(existing) => Enqueued.AlreadyQueued(existing.id, existing.state)
                    case None           =>
                      val newId = id.getOrElse(RunIds.newId())
                      val run   = RunRecord[E](
                        id = newId,
                        name = submission.errand.name,
                        payload = encoded,
                        state = RunState.Pending,
                        runAt = now.plusNanos(after.toNanos),
                        createdAt = now,
                        attempts = 0,
                        maxAttempts = submission.errand.retryPolicy.attempts,
                        retry = submission.errand.retryPolicy,
                        leaseToken = 0L,
                        strict = strict && keyValue.nonEmpty,
                        owner = None,
                        leaseUntil = None,
                        startedAt = None,
                        key = keyValue,
                        lastError = None,
                        finishedAt = None,
                        expiresAt = None,
                        retention = submission.errand.retention.getOrElse(retention),
                      )
                      state.runs = state.runs.updated(newId, run)
                      Enqueued.Queued(newId)
              LocalWakeup.signal(this)
              enqueued
            finally state.lock.unlock()
          }

  def scheduleSubmission[A](submission: Submission[A], rule: ScheduleRule, missed: Missed, id: Option[ScheduleId])(using
      F: Effect[F],
      codec: Codec[A, E],
      tx: TxContext[InMemoryTx[E]],
  ): F[ScheduleId] =
    val scheduleId = id.map(value => ScheduleId(value.value.trim)).filter(_.value.nonEmpty).getOrElse(ScheduleId(submission.errand.name))
    if scheduleId.value.isEmpty then F.raiseError(IllegalArgumentException("schedule id must not be empty"))
    else
      codec.encode(submission.payload) match
        case Left(error)    => F.raiseError(error)
        case Right(encoded) =>
          val state = tx.transaction.map(_.state).getOrElse(global)
          F.delay {
            state.lock.lock()
            try
              val now        = clock.now
              val existing   = state.schedules.get(scheduleId)
              val keepCursor = existing.exists(rec => rec.errandName == submission.errand.name && rec.rule == rule && rec.missed == missed)
              val nextAt     = if keepCursor then existing.get.nextAt else rule.firstAfter(now).getOrElse(now)
              val record     = ScheduleRecord[E](
                id = scheduleId,
                errandName = submission.errand.name,
                payload = encoded,
                rule = rule,
                missed = missed,
                retry = submission.errand.retryPolicy,
                retention = submission.errand.retention,
                nextAt = nextAt,
                pendingWindow = if keepCursor then existing.get.pendingWindow else None,
              )
              state.schedules = state.schedules.updated(scheduleId, record)
              scheduleId
            finally state.lock.unlock()
          }
      end match

  def unschedule(id: ScheduleId)(using F: Effect[F], tx: TxContext[InMemoryTx[E]]): F[Change] =
    withState(tx) { state =>
      if state.schedules.contains(id) then
        state.schedules = state.schedules.removed(id)
        Change.Unscheduled
      else Change.NotFound
    }

  def advanceSchedules(of: Set[String], grace: FiniteDuration)(using F: Effect[F]): F[Int] =
    F.delay {
      global.lock.lock()
      try
        val now     = clock.now
        var changed = 0
        val ids     = global.schedules.keys.toList
        ids.foreach { id =>
          val record = global.schedules(id)
          if of.contains(record.errandName) then
            val window = record.pendingWindow match
              case Some(saved) => Some(saved)
              case None        => if !record.nextAt.isAfter(now) then Some(ScheduleWindow(record.nextAt, now, grace)) else None
            window.foreach { win =>
              val advanced = ScheduleMath.advanceChunk(record.rule, record.missed, win.grace, win.from, win.through, ScheduleMath.DefaultChunk)
              advanced.occurrences.foreach { instant =>
                val occurrenceId = RunIds.occurrenceId(id, instant)
                if !global.runs.contains(occurrenceId) then
                  val run = RunRecord[E](
                    id = occurrenceId,
                    name = record.errandName,
                    payload = record.payload,
                    state = RunState.Pending,
                    runAt = now,
                    createdAt = now,
                    attempts = 0,
                    maxAttempts = record.retry.attempts,
                    retry = record.retry,
                    leaseToken = 0L,
                    owner = None,
                    leaseUntil = None,
                    startedAt = None,
                    key = None,
                    lastError = None,
                    finishedAt = None,
                    expiresAt = None,
                    retention = record.retention.getOrElse(retention),
                  )
                  global.runs = global.runs.updated(occurrenceId, run)
              }
              advanced.nextAt match
                case Some(next) =>
                  global.schedules = global.schedules.updated(id, record.copy(nextAt = next, pendingWindow = None))
                case None       =>
                  advanced.nextFrom match
                    case Some(nextFrom) =>
                      global.schedules = global.schedules.updated(id, record.copy(pendingWindow = Some(win.copy(from = nextFrom))))
                    case None           =>
                      global.schedules = global.schedules.updated(id, record.copy(pendingWindow = None))
              changed += 1
            }
        }
        changed
      finally global.lock.unlock()
    }

  def actionable(of: Set[String], includeExpired: Boolean)(using F: Effect[F]): F[List[String]] =
    F.delay {
      global.lock.lock()
      try
        val now = clock.now
        global.runs.values
          .filter(run => of.contains(run.name) && claimable(run, now, includeExpired))
          .map(_.name)
          .toSet
          .toList
      finally global.lock.unlock()
    }

  private def claimable(run: RunRecord[E], now: Instant, includeExpired: Boolean): Boolean =
    run.attempts < run.maxAttempts && (run.state match
      case RunState.Pending => !run.runAt.isAfter(now)
      case RunState.Running => includeExpired && run.leaseUntil.exists(until => !until.isAfter(now))
      case _                => false)

  def take(upTo: Int, of: Set[String], worker: WorkerId, lease: FiniteDuration, includeExpired: Boolean)(using
      F: Effect[F]
  ): F[List[Claimed[E]]] =
    if upTo <= 0 then F.pure(Nil)
    else if lease.toMillis <= 0 then F.raiseError(IllegalArgumentException("lease must be positive"))
    else
      F.delay {
        global.lock.lock()
        try
          val now        = clock.now
          val candidates = global.runs.values
            .filter(run => of.contains(run.name) && claimable(run, now, includeExpired))
            .toList
            .sortBy(run => (run.runAt.toEpochMilli, run.id))
            .take(upTo)
          candidates.map { run =>
            val updated = run.claimed(worker.value, lease, now)
            global.runs = global.runs.updated(run.id, updated)
            Claimed(
              id = updated.id,
              name = updated.name,
              payload = updated.payload,
              attempt = updated.attempts,
              maxAttempts = updated.maxAttempts,
              retry = updated.retry,
              enqueuedAt = updated.createdAt,
              startedAt = now,
              leaseToken = updated.leaseToken,
              owner = worker.value,
            )
          }
        finally global.lock.unlock()
      }

  def extend(claim: Claimed[E], by: FiniteDuration)(using F: Effect[F]): F[LeaseResult] =
    withRunning(claim) { (state, run, now) =>
      val until = now.plusNanos(by.toNanos)
      state.runs = state.runs.updated(run.id, run.copy(leaseUntil = Some(until)))
      LeaseResult.Extended(until)
    }

  def finish(claim: Claimed[E])(using F: Effect[F]): F[LeaseResult] =
    withRunning(claim) { (state, run, now) =>
      state.runs = state.runs.updated(
        run.id,
        run.copy(
          state = RunState.Done,
          finishedAt = Some(now),
          expiresAt = Some(now.plusNanos(run.retention.toNanos)),
          payload = if dropPayloadOnFinish then null.asInstanceOf[E] else run.payload,
          owner = None,
          leaseUntil = None,
        ),
      )
      LeaseResult.Accepted
    }

  def fail(claim: Claimed[E], failure: Failure, retryIn: Option[FiniteDuration])(using F: Effect[F]): F[LeaseResult] =
    withRunning(claim) { (state, run, now) =>
      retryIn match
        case Some(delay) =>
          if run.key.exists(key => activeForKey(state, run.name, key, exclude = Some(run.id)).exists(_.state == RunState.Pending)) then
            state.runs = state.runs.updated(run.id, superseded(run, now))
          else
            state.runs = state.runs.updated(
              run.id,
              run.copy(
                state = RunState.Pending,
                runAt = now.plusNanos(math.max(0L, delay.toNanos)),
                owner = None,
                leaseUntil = None,
                lastError = Some(failure),
                expiresAt = None,
              ),
            )
        case None        =>
          state.runs = state.runs.updated(
            run.id,
            run.copy(
              state = RunState.Dead,
              finishedAt = Some(now),
              expiresAt = deadRetention.map(duration => now.plusNanos(duration.toNanos)),
              owner = None,
              leaseUntil = None,
              lastError = Some(failure),
            ),
          )
      LeaseResult.Accepted
    }

  def returnNow(claim: Claimed[E])(using F: Effect[F]): F[LeaseResult] =
    withRunning(claim) { (state, run, now) =>
      if run.key.exists(key => activeForKey(state, run.name, key, exclude = Some(run.id)).exists(_.state == RunState.Pending)) then
        state.runs = state.runs.updated(run.id, superseded(run, now))
      else
        state.runs = state.runs.updated(
          run.id,
          run.copy(
            state = RunState.Pending,
            runAt = now,
            attempts = math.max(0, run.attempts - 1),
            owner = None,
            leaseUntil = None,
            expiresAt = None,
          ),
        )
      LeaseResult.Accepted
    }

  private def superseded(run: RunRecord[E], now: Instant): RunRecord[E] =
    run.copy(
      state = RunState.Cancelled,
      finishedAt = Some(now),
      expiresAt = Some(now.plusNanos(run.retention.toNanos)),
      owner = None,
      leaseUntil = None,
      lastError = Some(Failure(FailureKind.Cancelled, "superseded by a newer pending run for the same key")),
    )

  private def withRunning(claim: Claimed[E])(body: (StoreState[E], RunRecord[E], Instant) => LeaseResult)(using
      F: Effect[F]
  ): F[LeaseResult] =
    F.delay {
      global.lock.lock()
      try
        global.runs.get(claim.id) match
          case Some(run) if run.state == RunState.Running && run.leaseToken == claim.leaseToken =>
            body(global, run, clock.now)
          case _                                                                                => LeaseResult.Late
      finally global.lock.unlock()
    }

  def reap(of: Set[String])(using F: Effect[F]): F[Int] =
    F.delay {
      global.lock.lock()
      try
        val now   = clock.now
        var count = 0
        global.runs.values.toList.foreach { run =>
          if of.contains(run.name) && run.state == RunState.Running && run.attempts >= run.maxAttempts && run.leaseUntil.exists(until => !until.isAfter(now)) then
            global.runs = global.runs.updated(
              run.id,
              run.copy(
                state = RunState.Dead,
                finishedAt = Some(now),
                expiresAt = deadRetention.map(duration => now.plusNanos(duration.toNanos)),
                owner = None,
                leaseUntil = None,
                lastError = Some(Failure(FailureKind.Abandoned, "lease expired after the last attempt")),
              ),
            )
            count += 1
        }
        count
      finally global.lock.unlock()
    }

  def now(using F: Effect[F]): F[Instant] = F.delay(clock.now)

  def deadLetters(by: Option[String], limit: Int, after: Option[DeadCursor])(using F: Effect[F]): F[List[DeadLetter]] =
    F.delay {
      global.lock.lock()
      try
        val all      = global.runs.values.toList
          .filter(run => run.state == RunState.Dead && by.forall(_ == run.name))
          .flatMap(run => run.finishedAt.map(finished => DeadLetter(run.id, run.name, run.attempts, run.lastError, finished)))
          .sortBy(entry => (-entry.finishedAt.toEpochMilli, entry.id))
        val filtered = after match
          case None         => all
          case Some(cursor) =>
            all.dropWhile(entry => entry.finishedAt.isAfter(cursor.finishedAt) || (entry.finishedAt == cursor.finishedAt && entry.id.value <= cursor.id.value))
        filtered.take(math.max(0, limit))
      finally global.lock.unlock()
    }

  def retryDead(id: RunId)(using F: Effect[F]): F[Change] =
    F.delay {
      global.lock.lock()
      try
        global.runs.get(id) match
          case None                                    => Change.NotFound
          case Some(run) if run.state != RunState.Dead => Change.WrongState
          case Some(run)                               =>
            run.key.flatMap(key => activeForKey(global, run.name, key, exclude = Some(run.id), strict = run.strict)) match
              case Some(_) => Change.KeyConflict
              case None    =>
                global.runs = global.runs.updated(
                  id,
                  run.copy(
                    state = RunState.Pending,
                    attempts = 0,
                    runAt = clock.now,
                    owner = None,
                    leaseUntil = None,
                    finishedAt = None,
                    expiresAt = None,
                  ),
                )
                Change.Requeued
      finally global.lock.unlock()
    }

  def cancel(id: RunId)(using F: Effect[F]): F[Change] =
    F.delay {
      global.lock.lock()
      try
        global.runs.get(id) match
          case None                                                                       => Change.NotFound
          case Some(run) if run.state == RunState.Done || run.state == RunState.Cancelled => Change.WrongState
          case Some(run)                                                                  =>
            val now = clock.now
            global.runs = global.runs.updated(
              id,
              run.copy(
                state = RunState.Cancelled,
                finishedAt = Some(now),
                expiresAt = Some(now.plusNanos(run.retention.toNanos)),
                owner = None,
                leaseUntil = None,
              ),
            )
            Change.Cancelled
      finally global.lock.unlock()
    }

  def inspect(id: RunId)(using F: Effect[F]): F[Option[Inspected[E]]] =
    F.delay {
      global.lock.lock()
      try
        global.runs.get(id).map(toInspected)
      finally global.lock.unlock()
    }

  private def toInspected(run: RunRecord[E]): Inspected[E] =
    Inspected(
      id = run.id,
      name = run.name,
      payload = run.payload,
      state = run.state,
      attempts = run.attempts,
      maxAttempts = run.maxAttempts,
      retry = run.retry,
      enqueuedAt = run.createdAt,
      runAt = run.runAt,
      lastError = run.lastError,
      finishedAt = run.finishedAt,
      key = run.key,
      owner = run.owner,
      leaseUntil = run.leaseUntil,
      startedAt = run.startedAt,
      expiresAt = run.expiresAt,
    )

  def stats(using F: Effect[F]): F[QueueStats] =
    F.delay {
      global.lock.lock()
      try
        val now    = clock.now
        val values = global.runs.values.toList
        val ready  = values.filter(run => run.state == RunState.Pending && run.attempts < run.maxAttempts && !run.runAt.isAfter(now))
        val oldest = ready.map(_.runAt).sorted.headOption
        QueueStats(
          ready = ready.size.toLong,
          running = values.count(_.state == RunState.Running).toLong,
          dead = values.count(_.state == RunState.Dead).toLong,
          oldestReadyAge = oldest.map(instant => FiniteDuration(math.max(0L, now.toEpochMilli - instant.toEpochMilli), TimeUnit.MILLISECONDS)),
        )
      finally global.lock.unlock()
    }

  def findByKey(name: String, key: String)(using F: Effect[F]): F[Option[Inspected[E]]] =
    F.delay {
      global.lock.lock()
      try
        global.runs.values
          .filter(run => run.name == name && run.key.contains(key))
          .toList
          .sortBy(run => (-run.createdAt.toEpochMilli, run.id.value))
          .headOption
          .map(toInspected)
      finally global.lock.unlock()
    }

  def pending(of: Set[String], limit: Int)(using F: Effect[F]): F[List[Inspected[E]]] =
    F.delay {
      global.lock.lock()
      try
        global.runs.values
          .filter(run => run.state == RunState.Pending && (of.isEmpty || of.contains(run.name)))
          .toList
          .sortBy(run => (run.runAt.toEpochMilli, run.id.value))
          .take(math.max(0, limit))
          .map(toInspected)
      finally global.lock.unlock()
    }

  def running(of: Set[String], limit: Int)(using F: Effect[F]): F[List[Inspected[E]]] =
    F.delay {
      global.lock.lock()
      try
        global.runs.values
          .filter(run => run.state == RunState.Running && (of.isEmpty || of.contains(run.name)))
          .toList
          .sortBy(run => (run.leaseUntil.map(_.toEpochMilli).getOrElse(Long.MaxValue), run.id.value))
          .take(math.max(0, limit))
          .map(toInspected)
      finally global.lock.unlock()
    }

  def schedules(of: Set[String], limit: Int)(using F: Effect[F]): F[List[ScheduleInfo]] =
    F.delay {
      global.lock.lock()
      try
        global.schedules.values
          .filter(schedule => of.isEmpty || of.contains(schedule.errandName))
          .toList
          .sortBy(schedule => (schedule.nextAt.toEpochMilli, schedule.id.value))
          .take(math.max(0, limit))
          .map(schedule => ScheduleInfo(schedule.id, schedule.errandName, schedule.rule, schedule.missed, schedule.nextAt))
      finally global.lock.unlock()
    }

  def statsByKind(using F: Effect[F]): F[Map[String, QueueStats]] =
    F.delay {
      global.lock.lock()
      try
        val now     = clock.now
        val grouped = global.runs.values.toList.groupBy(_.name)
        grouped.map { case (name, values) =>
          val ready  = values.filter(run => run.state == RunState.Pending && run.attempts < run.maxAttempts && !run.runAt.isAfter(now))
          val oldest = ready.map(_.runAt).sorted.headOption
          name -> QueueStats(
            ready = ready.size.toLong,
            running = values.count(_.state == RunState.Running).toLong,
            dead = values.count(_.state == RunState.Dead).toLong,
            oldestReadyAge = oldest.map(instant => FiniteDuration(math.max(0L, now.toEpochMilli - instant.toEpochMilli), TimeUnit.MILLISECONDS)),
          )
        }.filter { case (_, stats) => stats.ready + stats.running + stats.dead > 0 }
      finally global.lock.unlock()
    }

  def withTransaction[A](body: Option[InMemoryTx[E]] ?=> F[A])(using F: Effect[F]): F[A] =
    F.flatMap(F.delay(snapshot())) { state =>
      val tx = new InMemoryTx[E](state, state.runs, state.schedules)
      F.flatMap(F.attemptAll(F.suspend(body(using Some(tx))))) {
        case Right(value) =>
          F.flatMap(F.delay(commit(tx)))(_ => F.pure(value))
        case Left(error)  =>
          F.raiseError(error)
      }
    }

  private def snapshot(): StoreState[E] =
    global.lock.lock()
    try new StoreState[E](clock, global.runs, global.schedules)
    finally global.lock.unlock()

  private def commit(tx: InMemoryTx[E]): Unit =
    global.lock.lock()
    try
      val changedRuns      = tx.state.runs.filter { case (id, run) => !tx.baseRuns.get(id).contains(run) }
      val removedRuns      = tx.baseRuns.keySet -- tx.state.runs.keySet
      global.runs = (global.runs -- removedRuns ++ changedRuns)
      val changedSchedules = tx.state.schedules.filter { case (id, schedule) => !tx.baseSchedules.get(id).contains(schedule) }
      val removedSchedules = tx.baseSchedules.keySet -- tx.state.schedules.keySet
      global.schedules = (global.schedules -- removedSchedules ++ changedSchedules)
    finally global.lock.unlock()

  private def withState[A](tx: TxContext[InMemoryTx[E]])(body: StoreState[E] => A)(using F: Effect[F]): F[A] =
    val state = tx.transaction.map(_.state).getOrElse(global)
    F.delay {
      state.lock.lock()
      try body(state)
      finally state.lock.unlock()
    }

object InMemoryErrands:
  val DefaultRetention: FiniteDuration = FiniteDuration(7, TimeUnit.DAYS)

  def apply[F[*], E](
      clock: ManualClock = ManualClock(),
      keyScope: KeyScope = KeyScope.Pending,
      retention: FiniteDuration = DefaultRetention,
      deadRetention: Option[FiniteDuration] = None,
      dropPayloadOnFinish: Boolean = false,
  ): InMemoryErrands[F, E] = new InMemoryErrands[F, E](clock, keyScope, retention, deadRetention, dropPayloadOnFinish)
