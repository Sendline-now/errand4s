package errand4s.testkit

import cats.effect.IO
import cats.effect.unsafe.IORuntime

import errand4s.runtime.cats.CatsInstances.given

final class CatsRunnerSpec extends RunnerBehaviour[IO]("cats-effect"):
  def run[A](fa: IO[A]): A   = fa.unsafeRunSync()(using IORuntime.global)
  def never: IO[Unit]        = IO.never
  def cancelItself: IO[Unit] = IO.canceled
