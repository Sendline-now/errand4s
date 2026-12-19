package errand4s.runtime.rapid

import java.util.concurrent.{CompletableFuture, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

import rapid.Task

import errand4s.{Effect, ExitCase, Fiber}

trait TaskToEffectInstance:

  given rapidEffect: Effect[Task] = new Effect[Task]:
    def pure[A](a: A): Task[A]                                            = Task.pure(a)
    def delay[A](a: => A): Task[A]                                        = Task(a)
    def map[A, B](fa: Task[A])(f: A => B): Task[B]                        = fa.map(f)
    def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]              = fa.flatMap(f)
    def raiseError[A](error: Throwable): Task[A]                          = Task.error(error)
    def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A] = fa.handleError(f)

    override def suspend[A](fa: => Task[A]): Task[A] = Task.defer(fa)

    override def sleep(duration: FiniteDuration): Task[Unit] = Task.sleep(duration)

    override def await(signal: CompletableFuture[Unit]): Task[Unit] =
      if TaskToEffectInstance.waitsOnThreads then Task(signal.get())
      else super.await(signal)

    override def monotonic: Task[FiniteDuration] =
      Task.defer {
        if Thread.interrupted()
        then Task.error(InterruptedException("the fiber was cancelled"))
        else Task.pure(FiniteDuration(System.nanoTime(), TimeUnit.NANOSECONDS))
      }

    override def start[A](fa: Task[A]): Task[Fiber[Task, A]] =
      fa.start.map { fiber =>
        val done = AtomicBoolean(false)
        fiber.onComplete(_ => done.set(true))

        new Fiber[Task, A]:
          def join: Task[A]      = TaskToEffectInstance.interruptibly(done.get())(fiber.join)
          def cancel: Task[Unit] = fiber.cancel.flatMap(_ => fiber.join.attempt.map(_ => ()))
      }

    override def race[A, B](first: Task[A], second: Task[B]): Task[Either[A, B]] =
      first.start.flatMap { one =>
        second.start.flatMap { other =>
          val settled = Task.completable[Either[A, B]]
          val done    = AtomicBoolean(false)

          def settle(outcome: Try[Either[A, B]]): Unit =
            settled.complete(outcome): Unit
            done.set(true): Unit

          one.onComplete(outcome => settle(outcome.map(Left(_))))
          other.onComplete(outcome => settle(outcome.map(Right(_))))

          TaskToEffectInstance.interruptibly(done.get())(settled).attempt.flatMap(outcome => one.cancel.flatMap(_ => other.cancel).map(_ => outcome.get))
        }
      }

    def guaranteeCase[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] =
      fa.attempt.flatMap { outcome =>
        val exitCase = outcome match
          case Success(_)                       => ExitCase.Succeeded
          case Failure(_: InterruptedException) => ExitCase.Canceled
          case Failure(error)                   => ExitCase.Errored(error)

        val finalized = runFinalizer(exitCase, finalizer)

        val ended = exitCase match
          case ExitCase.Canceled => finalized.start.flatMap(_.join)
          case _                 => finalized

        ended.map(_ => outcome.get)
      }

object TaskToEffectInstance extends TaskToEffectInstance:
  private val VirtualThreadsSince: Int      = 21
  private val ShortestPause: FiniteDuration = FiniteDuration(1, TimeUnit.MILLISECONDS)
  private val LongestPause: FiniteDuration  = FiniteDuration(50, TimeUnit.MILLISECONDS)

  private val waitsOnThreads: Boolean = Runtime.version.feature >= VirtualThreadsSince

  private def interruptibly[A](isDone: => Boolean)(result: => Task[A]): Task[A] =
    def waiting(pause: FiniteDuration): Task[A] =
      Task.defer {
        if waitsOnThreads || isDone
        then result
        else Task.sleep(pause).flatMap(_ => waiting((pause * 2).min(LongestPause)))
      }

    waiting(ShortestPause)
  end interruptibly

trait RapidInstances extends TaskToEffectInstance

object RapidInstances extends RapidInstances
