package errand4s

import java.util.concurrent.{CompletableFuture, ConcurrentHashMap}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import java.util.concurrent.TimeUnit

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.jdk.CollectionConverters.given
import scala.util.control.NonFatal

private[errand4s] trait Handler[F[*], E]:
  def name: String
  def concurrent: Int
  def timeout: Option[FiniteDuration]
  def lease: Option[FiniteDuration]
  def invoke(claim: Claimed[E]): Either[Failure, F[Unit]]
  def onDead(claim: Claimed[E], failure: Failure): F[Unit]

private[errand4s] final class InFlight[F[*], E](val handler: Handler[F, E], val claim: Claimed[E]):
  val done     = new AtomicBoolean(false)
  val released = new AtomicBoolean(false)
  val fiber    = new AtomicReference[Fiber[F, Unit]](null)

  def release(): Boolean = released.compareAndSet(false, true)

enum TimeoutAction:
  case Retry
  case Dead

private[errand4s] final class RunnerState[F[*], E](handlers: List[Handler[F, E]], val observers: List[RunnerObserver[F]], val limit: Int = Int.MaxValue):
  val stopping       = new AtomicBoolean(false)
  val graceOver      = new AtomicBoolean(false)
  val taking         = new AtomicBoolean(false)
  val reclaiming     = new AtomicBoolean(false)
  val nextReclaim    = new AtomicLong(Long.MinValue)
  val nextAdvance    = new AtomicLong(Long.MinValue)
  val wake           = new AtomicBoolean(false)
  val waiter         = new AtomicReference[CompletableFuture[Unit]](null)
  val claimed        = new AtomicInteger(0)
  val active         = ConcurrentHashMap.newKeySet[InFlight[F, E]]()
  private val counts = new ConcurrentHashMap[String, AtomicInteger]()

  handlers.foreach(handler => counts.put(handler.name, new AtomicInteger(0)))

  def activeFor(name: String): Int =
    val count = counts.get(name)
    if count == null then 0 else count.get()

  def register(handler: Handler[F, E], claim: Claimed[E]): InFlight[F, E] =
    val id       = handler.name
    val counter  = counts.get(id)
    if counter != null then counter.incrementAndGet(): Unit
    val inFlight = new InFlight(handler, claim)
    active.add(inFlight): Unit
    inFlight

  def done(inFlight: InFlight[F, E]): Unit =
    inFlight.done.set(true): Unit
    if active.remove(inFlight) then
      val counter = counts.get(inFlight.handler.name)
      if counter != null then counter.decrementAndGet(): Unit
      wakeUp()

  def wakeUp(): Unit =
    wake.set(true)
    val waiting = waiter.get()
    if waiting != null then waiting.complete(()): Unit

final class Runner[F[*], E] private (
    val errands: ErrandExecution[F] { type Encoded = E },
    private[errand4s] val handlers: List[Handler[F, E]],
    val pollEvery: FiniteDuration,
    val reclaimEvery: FiniteDuration,
    val missedGrace: FiniteDuration,
    val shutdownGrace: FiniteDuration,
    val lease: FiniteDuration,
    val writeRetryEvery: FiniteDuration,
    val observers: List[RunnerObserver[F]],
    val handlerTimeout: Option[FiniteDuration],
    val timeoutAction: TimeoutAction = TimeoutAction.Retry,
):

  def handle[A](
      errand: Errand[A],
      concurrent: Int = 1,
      timeout: FiniteDuration | Option[FiniteDuration] = Duration.Zero,
      lease: FiniteDuration | Option[FiniteDuration] = Duration.Zero,
      onDead: Option[(Run[A], Failure) => F[Unit]] = None,
  )(body: Run[A] => F[Unit])(using
      F: Effect[F],
      codec: Codec[A, E],
  ): Runner[F, E] =
    if errand.name.trim.isEmpty then throw InvalidConfiguration("errand name must not be empty")
    if concurrent < 1 then throw InvalidConfiguration("concurrent must be at least 1")
    val effTimeout   = Runner.handlerSetting(timeout, "timeout")
    val effLease     = Runner.handlerSetting(lease, "lease")
    if handlers.exists(_.name == errand.name) then throw DuplicateHandler(errand.name)
    val requested    = concurrent
    val deadCallback = onDead
    val bound        = new Handler[F, E]:
      val name: String                                         = errand.name
      val concurrent: Int                                      = requested
      val timeout: Option[FiniteDuration]                      = effTimeout
      val lease: Option[FiniteDuration]                        = effLease
      def invoke(claim: Claimed[E]): Either[Failure, F[Unit]]  =
        try
          codec.decode(claim.payload) match
            case Left(error)    =>
              Left(Runner.undecodable(error))
            case Right(payload) =>
              val run = Run(claim.id, claim.name, payload, claim.attempt, claim.maxAttempts, claim.enqueuedAt, claim.startedAt)
              Right(F.suspend(body(run)))
        catch case NonFatal(error) => Left(Runner.undecodable(error))
      def onDead(claim: Claimed[E], failure: Failure): F[Unit] =
        deadCallback match
          case None         => F.unit
          case Some(notify) =>
            val decoded =
              try codec.decode(claim.payload)
              catch case NonFatal(error) => Left(CodecException(Option(error.getMessage).getOrElse(error.getClass.getName), error))
            decoded match
              case Left(_)        => F.unit
              case Right(payload) =>
                val run = Run(claim.id, claim.name, payload, claim.attempt, claim.maxAttempts, claim.enqueuedAt, claim.startedAt)
                F.suspend(notify(run, failure))
    new Runner(
      errands,
      handlers :+ bound,
      pollEvery,
      reclaimEvery,
      missedGrace,
      shutdownGrace,
      Runner.this.lease,
      writeRetryEvery,
      observers,
      handlerTimeout,
      timeoutAction
    )

  def handleWith[A](errand: Errand[A], options: HandlerOptions)(body: Run[A] => F[Unit])(using
      F: Effect[F],
      codec: Codec[A, E],
  ): Runner[F, E] =
    handle(errand, options.concurrent, options.timeout, options.lease)(body)

  def handleWith[A](errand: Errand[A], options: HandlerOptions, onDead: (Run[A], Failure) => F[Unit])(body: Run[A] => F[Unit])(using
      F: Effect[F],
      codec: Codec[A, E],
  ): Runner[F, E] =
    handle(errand, options.concurrent, options.timeout, options.lease, Some(onDead))(body)

  def pollEvery(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis > 0, "pollEvery must be positive")
    new Runner(errands, handlers, duration, reclaimEvery, missedGrace, shutdownGrace, lease, writeRetryEvery, observers, handlerTimeout, timeoutAction)

  def reclaimEvery(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis > 0, "reclaimEvery must be positive")
    new Runner(errands, handlers, pollEvery, duration, missedGrace, shutdownGrace, lease, writeRetryEvery, observers, handlerTimeout, timeoutAction)

  def missedGrace(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis >= 0, "missedGrace must not be negative")
    new Runner(errands, handlers, pollEvery, reclaimEvery, duration, shutdownGrace, lease, writeRetryEvery, observers, handlerTimeout, timeoutAction)

  def shutdownGrace(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis >= 0, "shutdownGrace must not be negative")
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, duration, lease, writeRetryEvery, observers, handlerTimeout, timeoutAction)

  def lease(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis > 0, "lease must be positive")
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, duration, writeRetryEvery, observers, handlerTimeout, timeoutAction)

  def writeRetryEvery(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis > 0, "writeRetryEvery must be positive")
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, lease, duration, observers, handlerTimeout, timeoutAction)

  def observe(observer: RunnerObserver[F]): Runner[F, E] =
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, lease, writeRetryEvery, observers :+ observer, handlerTimeout, timeoutAction)

  def withHandlerTimeout(duration: FiniteDuration): Runner[F, E] =
    require(duration.toMillis > 0, "handlerTimeout must be positive")
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, lease, writeRetryEvery, observers, Some(duration), timeoutAction)

  def withoutHandlerTimeout: Runner[F, E] =
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, lease, writeRetryEvery, observers, None, timeoutAction)

  def deadOnTimeout: Runner[F, E] =
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, lease, writeRetryEvery, observers, handlerTimeout, TimeoutAction.Dead)

  def retryOnTimeout: Runner[F, E] =
    new Runner(errands, handlers, pollEvery, reclaimEvery, missedGrace, shutdownGrace, lease, writeRetryEvery, observers, handlerTimeout, TimeoutAction.Retry)

  def onEvent(listener: RunnerEvent => F[Unit]): Runner[F, E] =
    observe(RunnerObserver(listener))

  def run(using F: Effect[F]): F[Unit] =
    if handlers.map(_.name).distinct.length != handlers.length then F.raiseError(DuplicateHandler("duplicate"))
    else
      F.suspend {
        val state        = new RunnerState[F, E](handlers, observers)
        val names        = handlers.map(_.name).toSet
        val worker       = WorkerId(s"${hostname()}:${ProcessHandle.current().pid()}:${RunIds.newId()}")
        val registration = LocalWakeup.register(errands.asInstanceOf[AnyRef], () => state.wakeUp())
        detached(F.guarantee(loop(state, names, worker))(F.guarantee(shutdown(state))(F.delay(registration.close(): Unit))))
      }

  def runDue(using F: Effect[F]): F[Int] = runDue(Runner.RunDueLimit)

  def runDue(maxClaims: Int)(using F: Effect[F]): F[Int] =
    if maxClaims < 1 then F.raiseError(InvalidConfiguration("maxClaims must be at least 1"))
    else
      F.suspend {
        val state               = new RunnerState[F, E](handlers, observers, maxClaims)
        val names               = handlers.map(_.name).toSet
        val worker              = WorkerId(s"${hostname()}:${ProcessHandle.current().pid()}:${RunIds.newId()}")
        val waitActive: F[Unit] =
          repeat {
            if state.active.isEmpty then F.pure(true)
            else F.map(F.sleep(FiniteDuration(5, TimeUnit.MILLISECONDS)))(_ => false)
          }
        val steps: F[Unit]      =
          repeat {
            F.flatMap(F.delay { state.nextReclaim.set(Long.MinValue); state.nextAdvance.set(Long.MinValue) }) { _ =>
              F.flatMap(pollOnce(state, names, worker)) { claimed =>
                F.map(waitActive)(_ => !claimed || state.claimed.get() >= maxClaims)
              }
            }
          }
        F.map(detached(F.guarantee(steps)(shutdown(state))))(_ => state.claimed.get())
      }

  private def detached(running: F[Unit])(using F: Effect[F]): F[Unit] =
    F.bracketCase(F.startDetached(running))(_.join) {
      case (fiber, ExitCase.Canceled) => fiber.cancel
      case _                          => F.unit
    }

  private def repeat(turn: => F[Boolean])(using F: Effect[F]): F[Unit] =
    F.tailRecM(())(_ => F.map(turn)(finished => if finished then Right(()) else Left(())))

  private def hostname(): String =
    try java.net.InetAddress.getLocalHost.getHostName
    catch case NonFatal(_) => "localhost"

  private def slotPause: FiniteDuration =
    val millis = math.max(1L, math.min(10L, pollEvery.toMillis))
    FiniteDuration(millis, TimeUnit.MILLISECONDS)

  private def loop(state: RunnerState[F, E], names: Set[String], worker: WorkerId)(using F: Effect[F]): F[Unit] =
    repeat {
      if state.stopping.get() then F.pure(true)
      else F.map(turn(state, names, worker))(_ => false)
    }

  private def turn(state: RunnerState[F, E], names: Set[String], worker: WorkerId)(using F: Effect[F]): F[Unit] =
    val freeTotal = handlers.foldLeft(0)((total, handler) => total + math.max(0, handler.concurrent - state.activeFor(handler.name)))
    if freeTotal == 0 && !state.active.isEmpty then F.flatMap(advanceWhileBusy(state, names))(_ => sleepWithWake(state, slotPause))
    else
      val polled: F[Option[Boolean]] = Effect.recoverAll(F.map(pollOnce(state, names, worker))(claimed => Option(claimed))) { error =>
        F.flatMap(notify(state, RunnerEvent.PollFailed(error)))(_ => F.delay { state.nextReclaim.set(Long.MinValue); None })
      }
      F.flatMap(polled) {
        case Some(true) => F.unit
        case _          => F.flatMap(pollPause)(pause => if state.stopping.get() then F.unit else sleepWithWake(state, pause))
      }

  private def pollPause(using F: Effect[F]): F[FiniteDuration] =
    F.map(Effect.randomDouble) { random =>
      val base   = pollEvery.toNanos.toDouble
      val factor = 0.8 + 0.2 * random
      FiniteDuration(math.max(1L, (base * factor).toLong), TimeUnit.NANOSECONDS)
    }

  private def sleepWithWake(state: RunnerState[F, E], duration: FiniteDuration)(using F: Effect[F]): F[Unit] =
    F.suspend {
      val signal = new CompletableFuture[Unit]()
      state.waiter.set(signal)
      if state.wake.getAndSet(false) then F.unit
      else
        signal.completeOnTimeout((), math.max(1L, duration.toNanos), TimeUnit.NANOSECONDS): Unit
        F.map(F.fromCompletableFuture(signal))(_ => state.wake.set(false))
    }

  private def pollOnce(state: RunnerState[F, E], names: Set[String], worker: WorkerId)(using F: Effect[F]): F[Boolean] =
    F.flatMap(F.monotonic) { now =>
      val includeExpired = now.toNanos >= state.nextReclaim.get()
      if includeExpired then state.nextReclaim.set(now.toNanos + reclaimEvery.toNanos): Unit
      val wasReclaiming  = includeExpired && state.reclaiming.getAndSet(false)
      val reaped         =
        if includeExpired
        then F.flatMap(errands.reap(names))(count => if count > 0 then notify(state, RunnerEvent.Abandoned(count)) else F.unit)
        else F.unit
      F.flatMap(reaped) { _ =>
        F.flatMap(advanceWhenDue(state, names, now)) { _ =>
          F.flatMap(if names.size == 1 then F.pure(names.toList) else errands.actionable(names, includeExpired)) { actionable =>
            val known                                                          = actionable.filter(names.contains)
            def fillAll(remaining: List[String], claimed: Boolean): F[Boolean] =
              remaining match
                case Nil          => F.pure(claimed)
                case head :: tail =>
                  F.flatMap(fill(state, head, worker, includeExpired, wasReclaiming))(didClaim => fillAll(tail, claimed || didClaim))
            fillAll(known, false)
          }
        }
      }
    }

  private def advanceWhileBusy(state: RunnerState[F, E], names: Set[String])(using F: Effect[F]): F[Unit] =
    Effect.recoverAll(F.flatMap(F.monotonic)(advanceWhenDue(state, names, _)))(error => notify(state, RunnerEvent.PollFailed(error)))

  private def advanceWhenDue(state: RunnerState[F, E], names: Set[String], now: FiniteDuration)(using F: Effect[F]): F[Unit] =
    F.suspend {
      if now.toNanos < state.nextAdvance.get() then F.unit
      else
        state.nextAdvance.set(now.toNanos + pollEvery.toNanos)
        advance(state, names)
    }

  private def advance(state: RunnerState[F, E], names: Set[String])(using F: Effect[F]): F[Unit] =
    Effect.recoverAll(F.void(errands.advanceSchedules(names, missedGrace))) {
      case unreadable: UnreadableSchedules => notify(state, RunnerEvent.PollFailed(unreadable))
      case error                           => F.raiseError(error)
    }

  private def reclaimAgain(state: RunnerState[F, E]): Unit =
    state.reclaiming.set(true)
    state.nextReclaim.set(Long.MinValue)

  private def fill(state: RunnerState[F, E], name: String, worker: WorkerId, includeExpired: Boolean, wasReclaiming: Boolean)(using
      F: Effect[F]
  ): F[Boolean] =
    handlers.find(_.name == name) match
      case None          => F.pure(false)
      case Some(handler) =>
        val free = math.min(handler.concurrent - state.activeFor(name), state.limit - state.claimed.get())
        if free <= 0 then
          F.delay {
            if wasReclaiming then reclaimAgain(state)
            false
          }
        else
          val taking  = F.guarantee(
            F.flatMap(errands.take(free, Set(name), worker, handler.lease.getOrElse(lease), includeExpired)) { claims =>
              if includeExpired && claims.exists(_.attempt > 1) then reclaimAgain(state)
              val begin = if state.stopping.get() then (claim: Claimed[E]) => F.void(F.attemptAll(errands.returnNow(claim))) else startClaim(state, handler, _)
              F.map(F.foreach(claims)(begin))(_ => claims.nonEmpty)
            }
          )(F.delay(state.taking.set(false): Unit))
          val started = F.uncancelable {
            F.flatMap(F.delay(state.taking.set(true): Unit)) { _ =>
              F.onError(F.start(F.uncancelable(taking)))(_ => F.delay(state.taking.set(false): Unit))
            }
          }
          F.flatMap(started)(_.join)

  private def startClaim(state: RunnerState[F, E], handler: Handler[F, E], claim: Claimed[E])(using F: Effect[F]): F[Unit] =
    F.suspend {
      val inFlight = state.register(handler, claim)
      if state.graceOver.get() && inFlight.release() then F.flatMap(F.attemptAll(errands.returnNow(claim)))(_ => F.delay(state.done(inFlight)))
      else
        state.claimed.incrementAndGet(): Unit
        val task    = runClaim(state, handler, claim, inFlight)
        val claimed = RunnerEvent.Claimed(claim.name, claim.id, claim.attempt, claim.maxAttempts)
        F.flatMap(notify(state, claimed)) { _ =>
          F.flatMap(F.attemptAll(F.start(task))) {
            case Right(fiber) =>
              F.suspend {
                inFlight.fiber.set(fiber)
                if inFlight.released.get() then cancelHandler(inFlight) else F.unit
              }
            case Left(error)  =>
              F.flatMap(F.attemptAll(errands.returnNow(claim)))(_ => F.flatMap(F.delay(state.done(inFlight): Unit))(_ => F.raiseError(error)))
          }
        }
    }

  private def cancelHandler(inFlight: InFlight[F, E])(using F: Effect[F]): F[Unit] =
    F.suspend {
      val fiber = inFlight.fiber.getAndSet(null)
      if fiber == null then F.unit else F.void(F.attemptAll(F.start(F.void(F.attemptAll(fiber.cancel)))))
    }

  private def runClaim(state: RunnerState[F, E], handler: Handler[F, E], claim: Claimed[E], inFlight: InFlight[F, E])(using
      F: Effect[F]
  ): F[Unit] =
    F.guarantee(F.suspend(if inFlight.released.get() then F.unit else runClaimBody(state, handler, claim, inFlight)))(F.delay(state.done(inFlight): Unit))

  private def runClaimBody(state: RunnerState[F, E], handler: Handler[F, E], claim: Claimed[E], inFlight: InFlight[F, E])(using
      F: Effect[F]
  ): F[Unit] =
    invoke(handler, claim) match
      case Left(failure) => recordFailure(state, handler, claim, failure, None, FiniteDuration(0, TimeUnit.NANOSECONDS), "errand4s.CodecException")
      case Right(action) =>
        F.flatMap(F.monotonic) { started =>
          val attempt = handler.timeout.orElse(handlerTimeout) match
            case None        => outcomeOf(action)
            case Some(limit) =>
              F.flatMap(F.race(outcomeOf(action), F.sleep(limit))) {
                case Left(outcome) => F.pure(outcome)
                case Right(_)      => F.pure(Left(HandlerTimedOut(limit)))
              }
          F.flatMap(F.race(attempt, keepLease(claim, handler.lease.getOrElse(lease)))) {
            case Left(Right(()))                          =>
              F.flatMap(F.monotonic) { ended =>
                val event = RunnerEvent.Done(claim.name, claim.id, claim.attempt, claim.maxAttempts, ended - started)
                persistAndRecord(state, claim, errands.finish(claim), event, handler.lease.getOrElse(lease), F.unit)
              }
            case Left(Left(_)) if inFlight.released.get() => F.unit
            case Left(Left(error))                        =>
              F.flatMap(F.monotonic) { ended =>
                onFailure(state, handler, claim, error, ended - started)
              }
            case Right(LeaseResult.Late)                  =>
              notify(state, RunnerEvent.LeaseLost(claim.name, claim.id, claim.attempt, claim.maxAttempts))
            case Right(_)                                 => F.unit
          }
        }

  private def outcomeOf(action: F[Unit])(using F: Effect[F]): F[Either[Throwable, Unit]] =
    F.attemptAll {
      F.bracketCase(F.start(F.suspend(action)))(_.join) {
        case (fiber, ExitCase.Canceled) => fiber.cancel
        case _                          => F.unit
      }
    }

  private def invoke(handler: Handler[F, E], claim: Claimed[E]): Either[Failure, F[Unit]] =
    try handler.invoke(claim)
    catch case NonFatal(error) => Left(Runner.undecodable(error))

  private def persistAndRecord(
      state: RunnerState[F, E],
      claim: Claimed[E],
      result: => F[LeaseResult],
      event: RunnerEvent,
      leaseDuration: FiniteDuration,
      afterAccepted: F[Unit]
  )(using
      F: Effect[F]
  ): F[Unit] =
    F.flatMap(keepLeaseWhile(claim, persistOutcome(result), leaseDuration)) {
      case LeaseResult.Accepted => F.flatMap(notify(state, event))(_ => afterAccepted)
      case _                    => notify(state, RunnerEvent.LeaseLost(claim.name, claim.id, claim.attempt, claim.maxAttempts))
    }

  private def keepLeaseWhile(claim: Claimed[E], outcome: F[LeaseResult], leaseDuration: FiniteDuration)(using F: Effect[F]): F[LeaseResult] =
    F.map(F.race(outcome, keepLease(claim, leaseDuration))) {
      case Left(result) => result
      case Right(_)     => LeaseResult.Late
    }

  private def persistOutcome(action: => F[LeaseResult])(using F: Effect[F]): F[LeaseResult] =
    F.tailRecM(()) { _ =>
      Effect.recoverAll(F.map(F.suspend(action))(result => Right(result): Either[Unit, LeaseResult])) { _ =>
        F.map(F.sleep(writeRetryEvery))(_ => Left(()))
      }
    }

  private def keepLease(claim: Claimed[E], leaseDuration: FiniteDuration)(using F: Effect[F]): F[LeaseResult] =
    val pause = FiniteDuration(math.max(1L, leaseDuration.toMillis / 3), TimeUnit.MILLISECONDS)
    F.flatMap(F.monotonic) { start =>
      F.tailRecM((start + leaseDuration, pause)) { (confirmedUntil, wait) =>
        F.flatMap(F.sleep(wait)) { _ =>
          F.flatMap(F.monotonic) { asked =>
            if asked >= confirmedUntil then F.pure(Right(LeaseResult.Late))
            else
              F.map(F.race(F.attemptAll(F.suspend(errands.extend(claim, leaseDuration))), F.sleep(confirmedUntil - asked))) {
                case Left(Right(LeaseResult.Late)) => Right(LeaseResult.Late)
                case Left(Right(_))                => Left((asked + leaseDuration, pause))
                case Left(Left(_))                 => Left((confirmedUntil, if writeRetryEvery < pause then writeRetryEvery else pause))
                case Right(_)                      => Right(LeaseResult.Late)
              }
          }
        }
      }
    }

  private def onFailure(state: RunnerState[F, E], handler: Handler[F, E], claim: Claimed[E], error: Throwable, duration: FiniteDuration)(using
      F: Effect[F]
  ): F[Unit] =
    error match
      case timedOut: HandlerTimedOut if timeoutAction == TimeoutAction.Dead =>
        val message = Option(timedOut.getMessage).getOrElse("handler timed out")
        recordFailure(state, handler, claim, Failure(FailureKind.Handler, Runner.truncate(message)), None, duration, timedOut.getClass.getName)
      case permanent: Permanent                                             =>
        val message    = Option(permanent.cause).flatMap(cause => Option(cause.getMessage)).getOrElse("permanent failure")
        val errorClass = Option(permanent.cause).map(_.getClass.getName).getOrElse(permanent.getClass.getName)
        recordFailure(state, handler, claim, Failure(FailureKind.Permanent, Runner.truncate(message)), None, duration, errorClass)
      case other                                                            =>
        val message    = Option(other.getMessage).getOrElse(other.getClass.getName)
        val errorClass = other.getClass.getName
        if claim.attempt >= claim.maxAttempts then
          recordFailure(state, handler, claim, Failure(FailureKind.Handler, Runner.truncate(message)), None, duration, errorClass)
        else
          F.flatMap(Effect.randomDouble) { random =>
            val delay = claim.retry.backoff.delayFor(claim.attempt, random)
            recordFailure(state, handler, claim, Failure(FailureKind.Handler, Runner.truncate(message)), Some(delay), duration, errorClass)
          }

  private def recordFailure(
      state: RunnerState[F, E],
      handler: Handler[F, E],
      claim: Claimed[E],
      failure: Failure,
      retryIn: Option[FiniteDuration],
      duration: FiniteDuration,
      errorClass: String
  )(using
      F: Effect[F]
  ): F[Unit] =
    val event: RunnerEvent = retryIn match
      case Some(delay) => RunnerEvent.Retried(claim.name, claim.id, claim.attempt, claim.maxAttempts, duration, delay, errorClass)
      case None        => RunnerEvent.Dead(claim.name, claim.id, claim.attempt, claim.maxAttempts, duration, failure.kind, errorClass)
    val leaseDuration      = handler.lease.getOrElse(lease)
    val afterAccepted      = if retryIn.isEmpty then callOnDead(state, handler, claim, failure) else F.unit
    persistAndRecord(state, claim, errands.fail(claim, failure, retryIn), event, leaseDuration, afterAccepted)

  private def callOnDead(state: RunnerState[F, E], handler: Handler[F, E], claim: Claimed[E], failure: Failure)(using F: Effect[F]): F[Unit] =
    Effect.recoverAll(F.suspend(handler.onDead(claim, failure))) { error =>
      notify(state, RunnerEvent.OnDeadFailed(claim.name, claim.id, error.getClass.getName))
    }

  private def notify(state: RunnerState[F, E], event: RunnerEvent)(using F: Effect[F]): F[Unit] =
    F.foreach(state.observers) { observer =>
      Effect.recoverAll(F.suspend(observer.onEvent(event)))(_ => F.unit)
    }

  private def shutdown(state: RunnerState[F, E])(using F: Effect[F]): F[Unit] =
    F.flatMap(F.delay(state.stopping.set(true): Unit)) { _ =>
      F.flatMap(F.monotonic) { started =>
        val deadline = started.toNanos + shutdownGrace.toNanos
        repeat {
          F.flatMap(F.monotonic) { now =>
            if !state.taking.get() && state.active.isEmpty then F.pure(true)
            else if now.toNanos >= deadline then F.map(cancelRemaining(state))(_ => true)
            else F.map(F.sleep(FiniteDuration(10, TimeUnit.MILLISECONDS)))(_ => false)
          }
        }
      }
    }

  private def cancelRemaining(state: RunnerState[F, E])(using F: Effect[F]): F[Unit] = F.suspend {
    state.graceOver.set(true)
    val remaining = state.active.iterator().asScala.filterNot(_.done.get()).toList
    val unsettled = new AtomicInteger(remaining.size)

    def waitUntil(deadline: FiniteDuration): F[Unit] =
      repeat {
        F.flatMap(F.monotonic) { now =>
          if (unsettled.get() <= 0 && !state.taking.get()) || now >= deadline then F.pure(true)
          else F.map(F.sleep(FiniteDuration(10, TimeUnit.MILLISECONDS)))(_ => false)
        }
      }

    val releasing = F.foreach(remaining) { inFlight =>
      F.void(F.attemptAll(F.start(F.guarantee(release(state, inFlight))(F.delay(unsettled.decrementAndGet(): Unit)))))
    }
    F.flatMap(releasing)(_ => F.flatMap(F.monotonic)(now => waitUntil(now + Runner.LongestReturn)))
  }

  private def release(state: RunnerState[F, E], inFlight: InFlight[F, E])(using F: Effect[F]): F[Unit] =
    F.suspend {
      val claim = inFlight.claim
      if !inFlight.release() then F.unit
      else
        F.flatMap(cancelHandler(inFlight)) { _ =>
          F.flatMap(F.attemptAll(errands.returnNow(claim))) {
            case Right(LeaseResult.Accepted) => notify(state, RunnerEvent.Returned(claim.name, claim.id, claim.attempt, claim.maxAttempts))
            case _                           => F.unit
          }
        }
    }

object Runner:
  private val LongestReturn = FiniteDuration(5, TimeUnit.SECONDS)
  private val LongestError  = 1000

  val RunDueLimit: Int = 10000

  private def truncate(message: String): String = message.take(LongestError)

  private def handlerSetting(value: FiniteDuration | Option[FiniteDuration], setting: String): Option[FiniteDuration] =
    val chosen = value match
      case duration: FiniteDuration         => Option.when(duration != Duration.Zero)(duration)
      case explicit: Option[FiniteDuration] => explicit
    chosen.map(HandlerOptions.checked(_, setting))

  private def undecodable(error: Throwable): Failure =
    Failure(FailureKind.Decode, truncate(Option(error.getMessage).getOrElse(error.getClass.getName)))

  def apply[F[*], Tx](errands: Errands[F, Tx]): Runner[F, errands.Encoded] =
    new Runner(
      errands.asInstanceOf[ErrandExecution[F] { type Encoded = errands.Encoded }],
      Nil,
      FiniteDuration(1, TimeUnit.SECONDS),
      FiniteDuration(30, TimeUnit.SECONDS),
      FiniteDuration(1, TimeUnit.MINUTES),
      FiniteDuration(30, TimeUnit.SECONDS),
      FiniteDuration(30, TimeUnit.SECONDS),
      FiniteDuration(100, TimeUnit.MILLISECONDS),
      Nil,
      None,
    )

  def on[F[*], E](errands: ErrandExecution[F] { type Encoded = E }): Runner[F, E] =
    new Runner(
      errands,
      Nil,
      FiniteDuration(1, TimeUnit.SECONDS),
      FiniteDuration(30, TimeUnit.SECONDS),
      FiniteDuration(1, TimeUnit.MINUTES),
      FiniteDuration(30, TimeUnit.SECONDS),
      FiniteDuration(30, TimeUnit.SECONDS),
      FiniteDuration(100, TimeUnit.MILLISECONDS),
      Nil,
      None,
    )
