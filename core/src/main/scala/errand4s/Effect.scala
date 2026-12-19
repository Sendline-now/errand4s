package errand4s

import java.util.concurrent.TimeUnit
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ThreadLocalRandom

import scala.annotation.implicitNotFound
import scala.concurrent.duration.FiniteDuration

enum ExitCase:
  case Succeeded
  case Errored(error: Throwable)
  case Canceled

trait Fiber[F[*], A]:
  def join: F[A]
  def cancel: F[Unit]

@implicitNotFound(
  "No errand4s.Effect[${F}]. Import the instances of the runtime you use: errand4s.runtime.cats.CatsInstances.given, " +
    "errand4s.runtime.zio.ZioInstances.given, errand4s.runtime.kyo.KyoInstances.given or errand4s.runtime.rapid.RapidInstances.given."
)
trait Effect[F[*]]:
  def pure[A](a: A): F[A]
  def delay[A](a: => A): F[A]
  def map[A, B](fa: F[A])(f: A => B): F[B]
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]
  def raiseError[A](error: Throwable): F[A]
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]
  def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A]
  def race[A, B](first: F[A], second: F[B]): F[Either[A, B]]
  def start[A](fa: F[A]): F[Fiber[F, A]]
  def uncancelable[A](fa: F[A]): F[A] = fa

  protected final def runFinalizer(exitCase: ExitCase, finalizer: ExitCase => F[Unit]): F[Unit] =
    handleErrorWith(finalizer(exitCase)) { finalizerError =>
      exitCase match
        case ExitCase.Succeeded         => raiseError(finalizerError)
        case ExitCase.Canceled          => unit
        case ExitCase.Errored(original) =>
          if original ne finalizerError
          then delay(original.addSuppressed(finalizerError))
          else unit
    }

  def monotonic: F[FiniteDuration] = delay(FiniteDuration(System.nanoTime(), TimeUnit.NANOSECONDS))

  def sleep(duration: FiniteDuration): F[Unit] = delay(TimeUnit.NANOSECONDS.sleep(duration.toNanos))

  def await(signal: CompletableFuture[Unit]): F[Unit] =
    suspend(if signal.isDone then unit else flatMap(sleep(FiniteDuration(1, TimeUnit.MILLISECONDS)))(_ => await(signal)))

  def randomDouble: F[Double] = delay(ThreadLocalRandom.current().nextDouble())

  def suspend[A](fa: => F[A]): F[A] = flatMap(delay(()))(_ => fa)
  def unit: F[Unit]                 = pure(())
  def void[A](fa: F[A]): F[Unit]    = map(fa)(_ => ())

  def attempt[A](fa: F[A]): F[Either[Throwable, A]] =
    handleErrorWith(map(fa)(a => Right(a): Either[Throwable, A]))(error => pure(Left(error)))

  def guarantee[A](fa: F[A])(finalizer: F[Unit]): F[A] = guaranteeCase(fa)(_ => finalizer)

  def onError[A](fa: F[A])(f: Throwable => F[Unit]): F[A] =
    guaranteeCase(fa) {
      case ExitCase.Succeeded      => unit
      case ExitCase.Canceled       => unit
      case ExitCase.Errored(error) => f(error)
    }

  def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B] =
    flatMap(acquire)(a => guaranteeCase(suspend(use(a)))(exitCase => release(a, exitCase)))

  def bracket[A, B](acquire: F[A])(use: A => F[B])(release: A => F[Unit]): F[B] =
    bracketCase(acquire)(use)((a, _) => release(a))

  def foreach[A](values: List[A])(f: A => F[Unit]): F[Unit] =
    values match
      case Nil          => unit
      case head :: tail => flatMap(f(head))(_ => foreach(tail)(f))

object Effect:
  inline def apply[F[*]](using F: Effect[F]): F.type = F

  def traverse_[F[*], A](values: Iterable[A])(f: A => F[Unit])(using F: Effect[F]): F[Unit] =
    values.foldLeft(F.unit)((acc, value) => F.flatMap(acc)(_ => f(value)))

  def foreach[F[*], A](values: List[A])(f: A => F[Unit])(using F: Effect[F]): F[Unit] =
    values match
      case Nil          => F.unit
      case head :: tail => F.flatMap(f(head))(_ => foreach(tail)(f))

  def whenA[F[*]](condition: Boolean)(action: => F[Unit])(using F: Effect[F]): F[Unit] =
    if condition then action else F.unit
