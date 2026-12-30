package errand4s.testkit

import scala.concurrent.duration.*

import errand4s.*

final class ConformanceSuite[F[*], Tx, A](
    val errands: Errands[F, Tx],
    val advance: FiniteDuration => F[Unit],
    val payloads: List[A],
    val codec: Codec[A, errands.Encoded],
    val lease: FiniteDuration = 100.millis,
    val keyScope: KeyScope = KeyScope.Pending,
    val retention: FiniteDuration = 7.days,
    val deadRetention: Option[FiniteDuration] = None,
    val dropPayloadOnFinish: Boolean = false,
)(using F: Effect[F], tx: TxContext[Tx]):

  def run: F[List[String]] =
    val prefix                                                                            = s"conformance-${RunIds.newId().value.take(8)}"
    val checks: List[(String, F[Unit])]                                                   = List(
      "take increments attempts and finish records done"                        -> basic(prefix),
      "after delays eligibility"                                                -> delayed(prefix),
      "reclaim increments the token and rejects the old owner"                  -> leaseReclaim(prefix),
      "returnNow returns the attempt and keeps the run claimable"               -> returnedAttempt(prefix),
      "finish is accepted after expiry when nobody reclaimed"                   -> finishAfterExpiry(prefix),
      "a duplicate pending key returns the existing run"                        -> pendingKey(prefix),
      "a running key is allowed only in the strict scope"                       -> runningKey(prefix),
      "a finished run releases its key"                                         -> finishReleasesKey(prefix),
      "a cancelled run releases its key"                                        -> cancelReleasesKey(prefix),
      "cancel moves pending to cancelled and is not repeatable"                 -> cancelPending(prefix),
      "cancelling a running claim invalidates its token"                        -> cancelRunning(prefix),
      "a retry delay turns a failure into a later pending run"                  -> failRetryDelay(prefix),
      "a permanent failure becomes a dead letter"                               -> failPermanent(prefix),
      "finish is accepted once and rejected the second time"                    -> finishTwice(prefix),
      "retryDead moves a dead run back to pending with zero attempts"           -> retryDead(prefix),
      "retryDead reports KeyConflict when a pending run holds the key"          -> retryDeadKeyConflict(prefix),
      "cancelling a dead run removes it from the dead-letter listing"           -> cancelDead(prefix),
      "deadLetters filters by name and pages with its cursor"                   -> deadLettersPaging(prefix),
      "only known kinds are actionable, taken or reaped"                        -> unknownKind(prefix),
      "reap buries an expired last attempt as abandoned"                        -> reapAbandoned(prefix),
      "actionable includes expired leases only on request"                      -> actionableExpired(prefix),
      "stats counts ready and running runs"                                     -> stats(prefix),
      "a keyed failure yields to the fresh pending run"                         -> keyedFailureYields(prefix),
      "a keyed returnNow yields to the fresh pending run"                       -> keyedReturnYields(prefix),
      "a schedule creates its occurrence and unschedule removes the definition" -> scheduleLifecycle(prefix),
      "unknown ids produce NotFound and None"                                   -> unknownIds(prefix),
      "findByKey returns the latest run with a name and key"                    -> findByKey(prefix),
      "pending and running lists filter by kind"                                -> lists(prefix),
      "schedules lists the stored definitions"                                  -> listSchedules(prefix),
      "statsByKind reports per-kind queues"                                     -> statsByKind(prefix),
      "retryAllDead requeues every dead run of a kind"                          -> retryAllDead(prefix),
      "a caller-chosen id is queued once and then reports the state of its run" -> callerId(prefix),
      "a caller-chosen id yields to the pending run that holds its key"         -> callerIdKeyHolder(prefix),
      "enqueueAll queues new runs and reports queued ones, in order"            -> enqueueAll(prefix),
      "a run expires after the store retention unless its errand sets one"      -> runRetention(prefix),
      "a dead run expires only when deadRetention is set"                       -> deadExpiry(prefix),
      "a finished run keeps its payload unless dropPayloadOnFinish is set"      -> finishedPayload(prefix),
      "a schedule occurrence expires after the retention of its errand"         -> scheduleRetention(prefix),
      "a strict errand and a pending-only errand share one store"               -> mixedKeyScopes(prefix),
      "statsByKind counts each kind and leaves out kinds with nothing to count" -> statsByKindDetail(prefix),
      "runDue handles the due runs and returns how many it claimed"             -> runDue(prefix),
    )
    def loop(remaining: List[(String, F[Unit])], failures: List[String]): F[List[String]] =
      remaining match
        case Nil                  => F.pure(failures.reverse)
        case (name, body) :: tail =>
          F.flatMap(F.attemptAll(body)) {
            case Right(_)  => loop(tail, failures)
            case Left(err) => loop(tail, s"$name: ${Option(err.getMessage).getOrElse(err.getClass.getName)}" :: failures)
          }
    loop(checks, Nil)

  private def ensure(condition: Boolean, message: String): Unit =
    if !condition then throw AssertionError(message)

  private def payload: A =
    payloads.headOption.getOrElse(throw IllegalArgumentException("the conformance suite needs at least one payload"))

  private def errand(name: String, attempts: Int = 3): Errand[A] =
    Errand[A](name).retry(Backoff.fixed(0.millis), attempts = attempts)

  private def enqueue(errand: Errand[A], after: FiniteDuration = Duration.Zero, key: String | Option[String] = "", id: Option[RunId] = None): F[Enqueued] =
    errands.enqueue(errand(payload), after, key, id)(using F, codec, tx)

  private def take(
      name: String,
      worker: String = "conformance-worker",
      lease: FiniteDuration = this.lease,
      includeExpired: Boolean = false,
      upTo: Int = 10
  ): F[List[Claimed[errands.Encoded]]] =
    errands.take(upTo, Set(name), WorkerId(worker), lease, includeExpired)

  private def takeOne(
      name: String,
      worker: String = "conformance-worker",
      lease: FiniteDuration = this.lease,
      includeExpired: Boolean = false
  ): F[Claimed[errands.Encoded]] =
    F.flatMap(take(name, worker, lease, includeExpired)) { claims =>
      ensure(claims.size == 1, s"expected one claim for $name, got ${claims.size}")
      F.pure(claims.head)
    }

  private def basic(prefix: String): F[Unit] =
    val name = s"$prefix-basic"
    val job  = errand(name, attempts = 2)
    for
      enqueued  <- enqueue(job)
      claim     <- takeOne(name)
      _          = ensure(claim.id == enqueued.id, "the claimed id differs from the enqueued id")
      _          = ensure(claim.attempt == 1, s"expected attempt 1, got ${claim.attempt}")
      _          = ensure(claim.leaseToken == 1L, s"expected lease token 1, got ${claim.leaseToken}")
      finished  <- errands.finish(claim)
      _          = ensure(finished == LeaseResult.Accepted, s"finish was not accepted: $finished")
      inspected <- errands.inspect(enqueued.id)
      _          = ensure(inspected.exists(_.state == RunState.Done), s"the run is not done: $inspected")
    yield ()

  private def delayed(prefix: String): F[Unit] =
    val name = s"$prefix-delayed"
    for
      enqueued <- enqueue(errand(name), after = lease)
      early    <- take(name)
      _         = ensure(early.isEmpty, "a delayed run was eligible before after")
      _        <- advance(lease + 50.millis)
      claims   <- take(name)
      _         = ensure(claims.map(_.id) == List(enqueued.id), "a delayed run was not claimable after its delay")
      _        <- errands.finish(claims.head)
    yield ()

  private def leaseReclaim(prefix: String): F[Unit] =
    val name = s"$prefix-lease"
    for
      _      <- enqueue(errand(name))
      first  <- takeOne(name, worker = "owner-one", lease = lease)
      _      <- advance(lease + 50.millis)
      second <- takeOne(name, worker = "owner-two", lease = lease, includeExpired = true)
      _       = ensure(second.leaseToken == first.leaseToken + 1, "reclaim did not increment the lease token")
      _       = ensure(second.attempt == 2, s"reclaim should be attempt 2, got ${second.attempt}")
      late   <- errands.finish(first)
      _       = ensure(late == LeaseResult.Late, s"the old owner was not rejected: $late")
      result <- errands.finish(second)
      _       = ensure(result == LeaseResult.Accepted, s"the new owner was rejected: $result")
    yield ()

  private def returnedAttempt(prefix: String): F[Unit] =
    val name = s"$prefix-return"
    for
      _      <- enqueue(errand(name, attempts = 1))
      first  <- takeOne(name)
      result <- errands.returnNow(first)
      _       = ensure(result == LeaseResult.Accepted, s"returnNow was not accepted: $result")
      second <- takeOne(name)
      _       = ensure(second.attempt == 1, s"returnNow did not give the attempt back: ${second.attempt}")
      _       = ensure(second.leaseToken == first.leaseToken + 1, "the token did not advance on the new claim")
      _      <- errands.finish(second)
    yield ()

  private def finishAfterExpiry(prefix: String): F[Unit] =
    val name = s"$prefix-expiry-finish"
    for
      enqueued  <- enqueue(errand(name))
      claim     <- takeOne(name, lease = lease)
      _         <- advance(lease + 50.millis)
      result    <- errands.finish(claim)
      _          = ensure(result == LeaseResult.Accepted, s"a lone finisher after expiry was rejected: $result")
      inspected <- errands.inspect(enqueued.id)
      _          = ensure(inspected.exists(_.state == RunState.Done), "the lone finisher did not mark the run done")
    yield ()

  private def pendingKey(prefix: String): F[Unit] =
    val name = s"$prefix-key-pending"
    for
      first     <- enqueue(errand(name), key = "same")
      duplicate <- enqueue(errand(name), key = "same")
      _          = ensure(duplicate == Enqueued.AlreadyQueued(first.id), s"duplicate pending key was not deduplicated: $duplicate")
    yield ()

  private def runningKey(prefix: String): F[Unit] =
    val name = s"$prefix-key-running"
    for
      first  <- enqueue(errand(name), key = "same")
      claim  <- takeOne(name)
      second <- enqueue(errand(name), key = "same")
      _       = keyScope match
                  case KeyScope.Pending           => ensure(second != Enqueued.AlreadyQueued(first.id), "a running pending-only key blocked a fresh run")
                  case KeyScope.PendingAndRunning =>
                    ensure(second == Enqueued.AlreadyQueued(first.id, RunState.Running), "a strict-scope running key did not block a fresh run")
      _      <- errands.finish(claim)
    yield ()

  private def finishReleasesKey(prefix: String): F[Unit] =
    val name = s"$prefix-key-finish"
    for
      first  <- enqueue(errand(name), key = "same")
      claim  <- takeOne(name)
      _      <- errands.finish(claim)
      second <- enqueue(errand(name), key = "same")
      _       = ensure(second.id != first.id, "finish did not release the key")
      _       = ensure(second.isInstanceOf[Enqueued.Queued], "a new run after finish was not Queued")
    yield ()

  private def cancelReleasesKey(prefix: String): F[Unit] =
    val name = s"$prefix-key-cancel"
    for
      first  <- enqueue(errand(name), key = "same")
      _      <- errands.cancel(first.id)
      second <- enqueue(errand(name), key = "same")
      _       = ensure(second.id != first.id, "cancel did not release the key")
      _       = ensure(second.isInstanceOf[Enqueued.Queued], "a new run after cancel was not Queued")
    yield ()

  private def cancelPending(prefix: String): F[Unit] =
    val name = s"$prefix-cancel-pending"
    for
      queued    <- enqueue(errand(name))
      first     <- errands.cancel(queued.id)
      _          = ensure(first == Change.Cancelled, s"cancel pending returned $first")
      inspected <- errands.inspect(queued.id)
      _          = ensure(inspected.exists(_.state == RunState.Cancelled), s"cancel pending state was $inspected")
      second    <- errands.cancel(queued.id)
      _          = ensure(second == Change.WrongState, s"second cancel returned $second")
    yield ()

  private def cancelRunning(prefix: String): F[Unit] =
    val name = s"$prefix-cancel-running"
    for
      queued <- enqueue(errand(name))
      claim  <- takeOne(name)
      result <- errands.cancel(queued.id)
      _       = ensure(result == Change.Cancelled, s"cancel running returned $result")
      late   <- errands.finish(claim)
      _       = ensure(late == LeaseResult.Late, s"a cancelled claim was still allowed to finish: $late")
    yield ()

  private def failRetryDelay(prefix: String): F[Unit] =
    val name = s"$prefix-fail-retry"
    for
      queued    <- enqueue(errand(name))
      claim     <- takeOne(name)
      result    <- errands.fail(claim, Failure(FailureKind.Handler, "try later"), Some(lease))
      _          = ensure(result == LeaseResult.Accepted, s"fail retry returned $result")
      inspected <- errands.inspect(queued.id)
      _          = ensure(inspected.exists(_.state == RunState.Pending), s"a retryable failure did not become pending: $inspected")
      early     <- take(name)
      _          = ensure(early.isEmpty, "a retry became claimable before its backoff delay")
      _         <- advance(lease + 50.millis)
      again     <- takeOne(name)
      _          = ensure(again.attempt == 2, s"expected the retry to be attempt 2, got ${again.attempt}")
      _         <- errands.finish(again)
    yield ()

  private def failPermanent(prefix: String): F[Unit] =
    val name = s"$prefix-fail-permanent"
    for
      queued    <- enqueue(errand(name))
      claim     <- takeOne(name)
      result    <- errands.fail(claim, Failure(FailureKind.Permanent, "never"), None)
      _          = ensure(result == LeaseResult.Accepted, s"fail permanent returned $result")
      inspected <- errands.inspect(queued.id)
      _          = ensure(inspected.exists(_.state == RunState.Dead), s"a permanent failure did not become dead: $inspected")
      _          = ensure(inspected.flatMap(_.lastError).exists(_.kind == FailureKind.Permanent), "the permanent reason was not stored")
      dead      <- errands.deadLetters(Some(name), 10, None)
      _          = ensure(dead.exists(_.id == queued.id), "the dead run was not listed")
    yield ()

  private def finishTwice(prefix: String): F[Unit] =
    val name = s"$prefix-finish-twice"
    for
      _      <- enqueue(errand(name))
      claim  <- takeOne(name)
      first  <- errands.finish(claim)
      second <- errands.finish(claim)
      _       = ensure(first == LeaseResult.Accepted, s"first finish returned $first")
      _       = ensure(second == LeaseResult.Late, s"second finish returned $second")
    yield ()

  private def retryDead(prefix: String): F[Unit] =
    val name = s"$prefix-retry-dead"
    for
      queued    <- enqueue(errand(name))
      claim     <- takeOne(name)
      _         <- errands.fail(claim, Failure(FailureKind.Permanent, "never"), None)
      result    <- errands.retryDead(queued.id)
      _          = ensure(result == Change.Requeued, s"retryDead returned $result")
      inspected <- errands.inspect(queued.id)
      _          = ensure(inspected.exists(_.state == RunState.Pending), s"retryDead did not make the run pending: $inspected")
      _          = ensure(inspected.exists(_.attempts == 0), "retryDead did not reset attempts")
      second    <- errands.retryDead(queued.id)
      _          = ensure(second == Change.WrongState, s"retryDead on pending returned $second")
    yield ()

  private def retryDeadKeyConflict(prefix: String): F[Unit] =
    val name = s"$prefix-retry-key-conflict"
    for
      first     <- enqueue(errand(name), key = "same")
      claim     <- takeOne(name)
      _         <- errands.fail(claim, Failure(FailureKind.Permanent, "never"), None)
      fresh     <- enqueue(errand(name), key = "same")
      result    <- errands.retryDead(first.id)
      _          = ensure(fresh.id != first.id, "the dead key was still held in the index")
      _          = ensure(result == Change.KeyConflict, s"retryDead with a pending key returned $result")
      inspected <- errands.inspect(first.id)
      _          = ensure(inspected.exists(_.state == RunState.Dead), "a KeyConflict changed the dead run")
    yield ()

  private def cancelDead(prefix: String): F[Unit] =
    val name = s"$prefix-cancel-dead"
    for
      queued <- enqueue(errand(name))
      claim  <- takeOne(name)
      _      <- errands.fail(claim, Failure(FailureKind.Permanent, "never"), None)
      _      <- errands.cancel(queued.id)
      listed <- errands.deadLetters(Some(name), 10, None)
      _       = ensure(listed.isEmpty, s"a cancelled run remained in deadLetters: $listed")
    yield ()

  private def deadLettersPaging(prefix: String): F[Unit] =
    val nameA = s"$prefix-dead-page-a"
    val nameB = s"$prefix-dead-page-b"
    for
      first  <- enqueue(errand(nameA))
      claim  <- takeOne(nameA)
      _      <- errands.fail(claim, Failure(FailureKind.Permanent, "first"), None)
      second <- enqueue(errand(nameA))
      claim2 <- takeOne(nameA)
      _      <- errands.fail(claim2, Failure(FailureKind.Permanent, "second"), None)
      other  <- enqueue(errand(nameB))
      claimB <- takeOne(nameB)
      _      <- errands.fail(claimB, Failure(FailureKind.Permanent, "other"), None)
      all    <- errands.deadLetters(Some(nameA), 10, None)
      _       = ensure(all.map(_.id).toSet == Set(first.id, second.id), s"deadLetters by name returned ${all.map(_.id)}")
      _       = ensure(!all.exists(_.id == other.id), "deadLetters by name included another kind")
      page1  <- errands.deadLetters(Some(nameA), 1, None)
      _       = ensure(page1.size == 1, s"expected one page entry, got ${page1.size}")
      page2  <- errands.deadLetters(Some(nameA), 1, page1.headOption.map(entry => DeadCursor(entry.finishedAt, entry.id)))
      _       = ensure(page2.nonEmpty && page2.head.id != page1.head.id, "the dead cursor repeated the first entry")
      _       = ensure(all.forall(entry => entry.name == nameA), "deadLetters by name returned a wrong name")
    yield ()

  private def unknownKind(prefix: String): F[Unit] =
    val known   = s"$prefix-known"
    val unknown = s"$prefix-unknown"
    for
      unseen    <- enqueue(errand(unknown))
      _         <- enqueue(errand(known))
      action    <- errands.actionable(Set(known), includeExpired = true)
      _          = ensure(!action.contains(unknown), "actionable included an unknown kind")
      claims    <- take(known)
      _          = ensure(claims.forall(_.name == known), "take returned an unknown kind")
      _         <- errands.reap(Set(known))
      inspected <- errands.inspect(unseen.id)
      _          = ensure(inspected.exists(_.state == RunState.Pending), s"an unknown kind was changed: $inspected")
      _         <- errands.finish(claims.head)
    yield ()

  private def reapAbandoned(prefix: String): F[Unit] =
    val name = s"$prefix-reap"
    for
      queued    <- enqueue(errand(name, attempts = 1))
      claim     <- takeOne(name, lease = lease)
      _         <- advance(lease + 50.millis)
      count     <- errands.reap(Set(name))
      _          = ensure(count >= 1, s"reap did not see the expired last attempt: $count")
      inspected <- errands.inspect(queued.id)
      _          = ensure(inspected.exists(_.state == RunState.Dead), s"the expired last attempt was not dead: $inspected")
      _          = ensure(inspected.flatMap(_.lastError).exists(_.kind == FailureKind.Abandoned), "the abandoned reason was not stored")
      late      <- errands.finish(claim)
      _          = ensure(late == LeaseResult.Late, "a reaped claim was still allowed to finish")
    yield ()

  private def actionableExpired(prefix: String): F[Unit] =
    val name = s"$prefix-actionable"
    for
      _           <- enqueue(errand(name))
      due         <- errands.actionable(Set(name), includeExpired = false)
      _            = ensure(due.contains(name), "a due pending run was not actionable")
      claim       <- takeOne(name, lease = lease)
      _           <- advance(lease + 50.millis)
      without     <- errands.actionable(Set(name), includeExpired = false)
      _            = ensure(!without.contains(name), "an expired lease was actionable without includeExpired")
      withExpired <- errands.actionable(Set(name), includeExpired = true)
      _            = ensure(withExpired.contains(name), "an expired lease was not actionable with includeExpired")
      _           <- errands.finish(claim)
    yield ()

  private def stats(prefix: String): F[Unit] =
    val name = s"$prefix-stats"
    for
      _      <- enqueue(errand(name))
      before <- errands.stats
      _       = ensure(before.ready >= 1L, s"stats did not count a ready run: $before")
      _       = ensure(before.oldestReadyAge.nonEmpty, "stats did not report the oldest ready age")
      claim  <- takeOne(name)
      during <- errands.stats
      _       = ensure(during.running >= 1L, s"stats did not count a running run: $during")
      _      <- errands.finish(claim)
    yield ()

  private def keyedFailureYields(prefix: String): F[Unit] =
    val name = s"$prefix-keyed-fail"
    if keyScope != KeyScope.Pending then F.unit
    else
      for
        old       <- enqueue(errand(name), key = "same")
        claim     <- takeOne(name)
        fresh     <- enqueue(errand(name), key = "same")
        _          = ensure(fresh.id != old.id, "the default scope did not queue a fresh keyed run")
        result    <- errands.fail(claim, Failure(FailureKind.Handler, "retry"), Some(lease))
        _          = ensure(result == LeaseResult.Accepted, s"a keyed failure with a fresh pending run returned $result")
        inspected <- errands.inspect(old.id)
        _          = ensure(inspected.exists(_.state == RunState.Cancelled), s"the old keyed run was not cancelled: $inspected")
        _          = ensure(inspected.flatMap(_.lastError).exists(_.kind == FailureKind.Cancelled), "the old keyed run has no superseded reason")
      yield ()

  private def keyedReturnYields(prefix: String): F[Unit] =
    val name = s"$prefix-keyed-return"
    if keyScope != KeyScope.Pending then F.unit
    else
      for
        old       <- enqueue(errand(name), key = "same")
        claim     <- takeOne(name)
        fresh     <- enqueue(errand(name), key = "same")
        _          = ensure(fresh.id != old.id, "the default scope did not queue a fresh keyed run")
        result    <- errands.returnNow(claim)
        _          = ensure(result == LeaseResult.Accepted, s"a keyed returnNow with fresh pending returned $result")
        inspected <- errands.inspect(old.id)
        _          = ensure(inspected.exists(_.state == RunState.Cancelled), s"the old keyed run was not cancelled: $inspected")
        _          = ensure(inspected.flatMap(_.lastError).exists(_.kind == FailureKind.Cancelled), "the old keyed run has no superseded reason")
      yield ()

  private def scheduleLifecycle(prefix: String): F[Unit] =
    val name  = s"$prefix-schedule"
    val id    = s"$prefix-schedule-id"
    val every = lease * 10
    for
      scheduled <- errands.schedule(errand(name)(payload), Every(every), Missed.Once, Some(ScheduleId(id)))(using F, codec, tx)
      _          = ensure(scheduled == ScheduleId(id), s"the schedule id was $scheduled")
      _         <- advance(every + 50.millis)
      advanced  <- errands.advanceSchedules(Set(name), 1.minute)
      _          = ensure(advanced >= 1, s"advanceSchedules processed $advanced definitions")
      idle      <- errands.advanceSchedules(Set(name), 1.minute)
      _          = ensure(idle == 0, s"a second advance processed $idle definitions")
      after     <- errands.stats
      _          = ensure(after.ready >= 1L, s"the schedule did not create a ready run: $after")
      removed   <- errands.unschedule(ScheduleId(id))(using F, tx)
      _          = ensure(removed == Change.Unscheduled, s"unschedule returned $removed")
      again     <- errands.unschedule(ScheduleId(id))(using F, tx)
      _          = ensure(again == Change.NotFound, s"unschedule twice returned $again")
    yield ()

  private def unknownIds(prefix: String): F[Unit] =
    val id = s"$prefix-missing"
    for
      inspected <- errands.inspect(RunId(id))
      _          = ensure(inspected.isEmpty, "inspect found a missing id")
      cancelled <- errands.cancel(RunId(id))
      _          = ensure(cancelled == Change.NotFound, s"cancel missing returned $cancelled")
      retried   <- errands.retryDead(RunId(id))
      _          = ensure(retried == Change.NotFound, s"retryDead missing returned $retried")
    yield ()

  private def findByKey(prefix: String): F[Unit] =
    val name = s"$prefix-find-key"
    for
      first   <- enqueue(errand(name), key = "K")
      found   <- errands.findByKey(name, "K")
      _        = ensure(found.map(_.id) == Some(first.id), s"findByKey returned $found")
      missing <- errands.findByKey(name, "missing")
      _        = ensure(missing.isEmpty, "findByKey found a run for another key")
    yield ()

  private def lists(prefix: String): F[Unit] =
    val name  = s"$prefix-lists"
    val other = s"$prefix-lists-other"
    for
      first        <- enqueue(errand(name))
      second       <- enqueue(errand(other))
      pending      <- errands.pending(Set(name), 10)
      _             = ensure(pending.map(_.id) == List(first.id), s"pending filter returned ${pending.map(_.id)}")
      claim        <- takeOne(name)
      running      <- errands.running(Set(name), 10)
      _             = ensure(running.map(_.id) == List(first.id), s"running filter returned ${running.map(_.id)}")
      pending2     <- errands.pending(Set(name), 10)
      _             = ensure(pending2.isEmpty, "a running run stayed in the pending list")
      otherPending <- errands.pending(Set(other), 10)
      _             = ensure(otherPending.map(_.id) == List(second.id), "pending filter included another kind")
      _            <- errands.finish(claim)
    yield ()

  private def listSchedules(prefix: String): F[Unit] =
    val name = s"$prefix-list-schedules"
    val id   = s"$prefix-list-schedules-id"
    for
      _     <- errands.schedule(errand(name)(payload), Every(lease), Missed.Once, Some(ScheduleId(id)))(using F, codec, tx)
      found <- errands.schedules(Set(name), 10)
      _      = ensure(found.exists(info => info.id == ScheduleId(id) && info.errandName == name), s"schedules returned $found")
      _     <- errands.unschedule(ScheduleId(id))(using F, tx)
    yield ()

  private def statsByKind(prefix: String): F[Unit] =
    val name = s"$prefix-stats-kind"
    for
      _      <- enqueue(errand(name))
      byKind <- errands.statsByKind
      _       = ensure(byKind.get(name).exists(_.ready >= 1L), s"statsByKind did not report $name: $byKind")
    yield ()

  private def retryAllDead(prefix: String): F[Unit] =
    val name = s"$prefix-retry-all-dead"
    for
      first   <- enqueue(errand(name))
      claim   <- takeOne(name)
      _       <- errands.fail(claim, Failure(FailureKind.Permanent, "never"), None)
      second  <- enqueue(errand(name))
      claim2  <- takeOne(name)
      _       <- errands.fail(claim2, Failure(FailureKind.Permanent, "never"), None)
      count   <- errands.retryAllDead(name)
      _        = ensure(count == 2, s"retryAllDead returned $count")
      pending <- errands.pending(Set(name), 10)
      _        = ensure(pending.map(_.id).toSet == Set(first.id, second.id), "retryAllDead did not requeue both runs")
    yield ()

  private def callerId(prefix: String): F[Unit] =
    val name = s"$prefix-caller-id"
    val id   = RunId(s"$prefix-caller-id-run")
    for
      first     <- enqueue(errand(name), id = Some(id))
      _          = ensure(first == Enqueued.Queued(id), s"the first enqueue by id returned $first")
      pending   <- enqueue(errand(name), id = Some(id))
      _          = ensure(pending == Enqueued.AlreadyQueued(id, RunState.Pending), s"a second enqueue of a pending id returned $pending")
      claim     <- takeOne(name)
      running   <- enqueue(errand(name), id = Some(id))
      _          = ensure(running == Enqueued.AlreadyQueued(id, RunState.Running), s"an enqueue of a running id returned $running")
      held      <- errands.extend(claim, lease)
      _          = ensure(held != LeaseResult.Late, "an enqueue of a running id took the lease from its owner")
      _         <- errands.finish(claim)
      done      <- enqueue(errand(name), key = "after-done", id = Some(id))
      _          = ensure(done == Enqueued.AlreadyQueued(id, RunState.Done), s"an enqueue of a finished id with a key returned $done")
      again     <- take(name)
      _          = ensure(again.isEmpty, s"an enqueue of a finished id queued it again: ${again.map(_.id)}")
      inspected <- errands.inspect(id)
      _          = ensure(inspected.exists(run => run.state == RunState.Done && run.attempts == 1), s"the finished run changed: $inspected")
      _          = ensure(inspected.exists(_.key.isEmpty), s"an enqueue of a finished id wrote its key: $inspected")
    yield ()

  private def callerIdKeyHolder(prefix: String): F[Unit] =
    val name  = s"$prefix-caller-id-key"
    val held  = RunId(s"$prefix-caller-id-held")
    val fresh = RunId(s"$prefix-caller-id-fresh")
    for
      holder    <- enqueue(errand(name), key = "same")
      byId      <- enqueue(errand(name), key = "same", id = Some(held))
      _          = ensure(byId == Enqueued.AlreadyQueued(holder.id, RunState.Pending), s"an id with a held key returned $byId")
      missing   <- errands.inspect(held)
      _          = ensure(missing.isEmpty, s"an id with a held key was stored: $missing")
      created   <- enqueue(errand(name), key = "other", id = Some(fresh))
      _          = ensure(created == Enqueued.Queued(fresh), s"a new id with a free key returned $created")
      inspected <- errands.inspect(fresh)
      _          = ensure(inspected.exists(_.key.contains("other")), s"the keyed run by id lost its key: $inspected")
    yield ()

  private def enqueueAll(prefix: String): F[Unit] =
    val name                                                = s"$prefix-enqueue-all"
    val id                                                  = RunId(s"$prefix-enqueue-all-run")
    def keyed(key: String): (Submission[A], EnqueueOptions) = errand(name)(payload) -> EnqueueOptions.default.withKey(key)
    def byId: (Submission[A], EnqueueOptions)               = errand(name)(payload) -> EnqueueOptions.default.withId(id)
    val batch                                               = List(errand(name)(payload) -> EnqueueOptions.default, keyed("held"), keyed("fresh"), keyed("fresh"), byId, byId)
    for
      holder  <- enqueue(errand(name), key = "held")
      empty   <- errands.enqueueAll(List.empty[(Submission[A], EnqueueOptions)])(using F, codec, tx)
      _        = ensure(empty.isEmpty, s"an empty batch returned $empty")
      results <- errands.enqueueAll(batch)(using F, codec, tx)
      _        = results match
                   case List(Enqueued.Queued(_), held, fresh @ Enqueued.Queued(_), again, first, second) =>
                     ensure(held == Enqueued.AlreadyQueued(holder.id), s"a held key in a batch returned $held")
                     ensure(again == Enqueued.AlreadyQueued(fresh.id), s"a key repeated in a batch returned $again")
                     ensure(first == Enqueued.Queued(id), s"a new id in a batch returned $first")
                     ensure(second == Enqueued.AlreadyQueued(id), s"an id repeated in a batch returned $second")
                   case other                                                                            => throw AssertionError(s"a batch returned $other")
      plain   <- errands.inspect(results.head.id)
      _        = ensure(plain.exists(run => run.state == RunState.Pending && run.attempts == 0 && run.maxAttempts == 3), s"a new run from a batch was stored as $plain")
      later   <- errands.enqueueAll(List(errand(name)(payload)), 1.hour)(using F, codec, tx)
      _        = ensure(later.forall(_.isNew) && later.size == 1, s"a delayed batch returned $later")
      claims  <- take(name)
      _        = ensure(claims.size == 4, s"a batch of six with two repeats and one delayed run left ${claims.size} runs to take instead of 4")
    yield ()

  private def expiresAfter(inspected: Option[Inspected[errands.Encoded]], duration: FiniteDuration): Boolean =
    inspected.exists(run => run.finishedAt.nonEmpty && run.expiresAt == run.finishedAt.map(_.plusMillis(duration.toMillis)))

  private def runRetention(prefix: String): F[Unit] =
    val plain = errand(s"$prefix-retention")
    val short = errand(s"$prefix-retention-short").withRetention(1.hour)
    for
      first     <- enqueue(plain)
      claim     <- takeOne(plain.name)
      _         <- errands.finish(claim)
      done      <- errands.inspect(first.id)
      _          = ensure(expiresAfter(done, retention), s"a finished run did not expire after the store retention: $done")
      second    <- enqueue(short)
      shortly   <- takeOne(short.name)
      _         <- errands.finish(shortly)
      shortDone <- errands.inspect(second.id)
      _          = ensure(expiresAfter(shortDone, 1.hour), s"a finished run did not expire after its errand's retention: $shortDone")
      third     <- enqueue(short)
      _         <- errands.cancel(third.id)
      cancelled <- errands.inspect(third.id)
      _          = ensure(expiresAfter(cancelled, 1.hour), s"a cancelled run did not expire after its errand's retention: $cancelled")
    yield ()

  private def deadExpiry(prefix: String): F[Unit] =
    val name = s"$prefix-dead-expiry"
    for
      queued <- enqueue(errand(name))
      claim  <- takeOne(name)
      _      <- errands.fail(claim, Failure(FailureKind.Permanent, "never"), None)
      dead   <- errands.inspect(queued.id)
      _       = deadRetention match
                  case Some(duration) => ensure(expiresAfter(dead, duration), s"a dead run did not expire after deadRetention: $dead")
                  case None           => ensure(dead.exists(_.expiresAt.isEmpty), s"a dead run expires without deadRetention: $dead")
    yield ()

  private def finishedPayload(prefix: String): F[Unit] =
    val name = s"$prefix-finished-payload"
    for
      queued <- enqueue(errand(name))
      claim  <- takeOne(name)
      _      <- errands.finish(claim)
      done   <- errands.inspect(queued.id)
      kept    = done.exists(run => codec.encode(payload).toOption.contains(run.payload))
      _       = ensure(kept != dropPayloadOnFinish, s"dropPayloadOnFinish is $dropPayloadOnFinish, but the payload was kept: $kept")
    yield ()

  private def scheduleRetention(prefix: String): F[Unit] =
    val job = errand(s"$prefix-schedule-retention").withRetention(1.hour)
    val id  = ScheduleId(s"$prefix-schedule-retention-id")
    for
      _      <- errands.schedule(job(payload), Every(lease), Missed.Once, Some(id))(using F, codec, tx)
      _      <- advance(lease + 50.millis)
      _      <- errands.advanceSchedules(Set(job.name), 1.minute)
      _      <- errands.unschedule(id)(using F, tx)
      claims <- take(job.name)
      _       = ensure(claims.nonEmpty, "the schedule created no occurrence")
      _      <- F.foreach(claims)(claim => F.void(errands.finish(claim)))
      first  <- errands.inspect(claims.head.id)
      _       = ensure(expiresAfter(first, 1.hour), s"a schedule occurrence did not expire after its errand's retention: $first")
    yield ()

  private def mixedKeyScopes(prefix: String): F[Unit] =
    val plain  = errand(s"$prefix-scope-plain").withKeyScope(KeyScope.Pending)
    val strict = errand(s"$prefix-scope-strict").withKeyScope(KeyScope.PendingAndRunning)
    for
      _           <- enqueue(plain, key = "same")
      _           <- enqueue(strict, key = "same")
      plainClaim  <- takeOne(plain.name)
      strictClaim <- takeOne(strict.name)
      plainNext   <- enqueue(plain, key = "same")
      strictNext  <- enqueue(strict, key = "same")
      _            = ensure(plainNext.isNew, s"a running pending-only key blocked a fresh run: $plainNext")
      _            = ensure(strictNext == Enqueued.AlreadyQueued(strictClaim.id, RunState.Running), s"a running strict key did not block: $strictNext")
      _           <- errands.finish(plainClaim)
      _           <- errands.finish(strictClaim)
      strictAfter <- enqueue(strict, key = "same")
      _            = ensure(strictAfter.isNew, s"a finished strict key was not released: $strictAfter")
    yield ()

  private def statsByKindDetail(prefix: String): F[Unit] =
    val busy     = s"$prefix-kinds-busy"
    val finished = s"$prefix-kinds-finished"
    for
      _       <- enqueue(errand(busy))
      _       <- enqueue(errand(busy))
      _       <- enqueue(errand(busy))
      running <- F.map(take(busy, upTo = 1))(_.head)
      failing <- F.map(take(busy, upTo = 1))(_.head)
      _       <- errands.fail(failing, Failure(FailureKind.Permanent, "never"), None)
      _       <- enqueue(errand(finished))
      done    <- takeOne(finished)
      _       <- errands.finish(done)
      byKind  <- errands.statsByKind
      counted  = byKind.get(busy).map(stats => (stats.ready, stats.running, stats.dead))
      _        = ensure(counted == Some((1L, 1L, 1L)), s"statsByKind counted $counted for a kind with one ready, one running and one dead run")
      _        = ensure(byKind.get(busy).exists(_.oldestReadyAge.nonEmpty), "statsByKind did not report the oldest ready age")
      _        = ensure(!byKind.contains(finished), s"statsByKind listed a kind with only finished runs: ${byKind.get(finished)}")
      _       <- errands.finish(running)
    yield ()

  private def runDue(prefix: String): F[Unit] =
    val job = errand(s"$prefix-run-due", attempts = 1)
    for
      first   <- enqueue(job)
      second  <- enqueue(job)
      later   <- enqueue(job, after = 1.hour)
      claimed <- Runner(errands).handle(job)(_ => F.unit)(using F, codec).runDue
      _        = ensure(claimed == 2, s"runDue claimed $claimed runs instead of the two due ones")
      states  <- F.map(errands.inspect(first.id))(_.map(_.state))
      states2 <- F.map(errands.inspect(second.id))(_.map(_.state))
      waiting <- F.map(errands.inspect(later.id))(_.map(_.state))
      _        = ensure(states == Some(RunState.Done) && states2 == Some(RunState.Done), s"runDue left the due runs $states and $states2")
      _        = ensure(waiting == Some(RunState.Pending), s"runDue touched a run that was not due: $waiting")
    yield ()
