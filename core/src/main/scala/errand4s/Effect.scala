package errand4s

import java.util.concurrent.ThreadLocalRandom

export bridge4s.{ExitCase, Fiber}

type Effect[F[*]] = bridge4s.AsyncEffect[F]

object Effect:
  inline def apply[F[*]](using F: Effect[F]): F.type = F

  def traverse_[F[*], A](values: Iterable[A])(f: A => F[Unit])(using F: Effect[F]): F[Unit] = F.foreach(values)(f)

  def foreach[F[*], A](values: List[A])(f: A => F[Unit])(using F: Effect[F]): F[Unit] = F.foreach(values)(f)

  def whenA[F[*]](condition: Boolean)(action: => F[Unit])(using F: Effect[F]): F[Unit] = F.whenA(condition)(action)

  private[errand4s] def randomDouble[F[*]](using F: Effect[F]): F[Double] = F.delay(ThreadLocalRandom.current().nextDouble())

  private[errand4s] def recoverAll[F[*], A](fa: F[A])(f: Throwable => F[A])(using F: Effect[F]): F[A] =
    F.flatMap(F.attemptAll(fa)) {
      case Right(value) => F.pure(value)
      case Left(error)  => f(error)
    }
