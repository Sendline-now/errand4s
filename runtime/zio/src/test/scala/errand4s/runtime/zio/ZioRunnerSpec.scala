package errand4s.runtime.zio

import zio.{Runtime, Task, Unsafe, ZIO}

import errand4s.testkit.RunnerBehaviour

import errand4s.runtime.zio.ZioInstances.given

final class ZioRunnerSpec extends RunnerBehaviour[Task]("ZIO"):
  def run[A](fa: Task[A]): A   = Unsafe.unsafe(unsafe ?=> Runtime.default.unsafe.run(fa).getOrThrow())
  def never: Task[Unit]        = ZIO.never
  def cancelItself: Task[Unit] = ZIO.interrupt
