package errand4s.runtime.cats

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Outcome}

import errand4s.{Effect, ExitCase, Fiber}

trait AsyncToEffectInstance:
  given asyncEffect: [F[*]] => (F: Async[F]) => Effect[F] = new Effect[F]:
    def pure[A](a: A): F[A]                                      = F.pure(a)
    def delay[A](a: => A): F[A]                                  = F.delay(a)
    def map[A, B](fa: F[A])(f: A => B): F[B]                     = F.map(fa)(f)
    def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]              = F.flatMap(fa)(f)
    def raiseError[A](error: Throwable): F[A]                    = F.raiseError(error)
    def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A] = F.handleErrorWith(fa)(f)

    override def suspend[A](fa: => F[A]): F[A]                   = F.defer(fa)
    override def attempt[A](fa: F[A]): F[Either[Throwable, A]]   = F.attempt(fa)
    override def monotonic: F[FiniteDuration]                    = F.monotonic
    override def sleep(duration: FiniteDuration): F[Unit]        = F.sleep(duration)
    override def uncancelable[A](fa: F[A]): F[A]                 = F.uncancelable(_ => fa)
    override def await(signal: CompletableFuture[Unit]): F[Unit] = F.fromCompletableFuture(F.pure(signal))

    override def race[A, B](first: F[A], second: F[B]): F[Either[A, B]] = F.race(first, second)

    override def start[A](fa: F[A]): F[Fiber[F, A]] =
      F.map(F.start(fa)) { fiber =>
        new Fiber[F, A]:
          def join: F[A]      =
            F.flatMap(fiber.join) {
              case Outcome.Succeeded(value) => value
              case Outcome.Errored(error)   => F.raiseError(error)
              case Outcome.Canceled()       => F.raiseError(new java.util.concurrent.CancellationException("fiber was cancelled"))
            }
          def cancel: F[Unit] = fiber.cancel
      }

    def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A] =
      F.guaranteeCase(fa)(outcome => runFinalizer(AsyncToEffectInstance.exitCaseOf(outcome), finalizer))

    override def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B] =
      F.bracketCase(acquire)(use) { (a, outcome) =>
        runFinalizer(AsyncToEffectInstance.exitCaseOf(outcome), exitCase => release(a, exitCase))
      }

object AsyncToEffectInstance extends AsyncToEffectInstance:
  private def exitCaseOf[F[*], A](outcome: Outcome[F, Throwable, A]): ExitCase =
    outcome match
      case Outcome.Succeeded(_) => ExitCase.Succeeded
      case Outcome.Errored(err) => ExitCase.Errored(err)
      case Outcome.Canceled()   => ExitCase.Canceled

trait CatsInstances extends AsyncToEffectInstance

object CatsInstances extends CatsInstances
