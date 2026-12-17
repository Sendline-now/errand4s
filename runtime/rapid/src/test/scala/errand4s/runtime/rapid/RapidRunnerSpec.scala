package errand4s.runtime.rapid

import scala.concurrent.duration.*

import rapid.Task

import errand4s.testkit.RunnerBehaviour

import errand4s.runtime.rapid.RapidInstances.given

final class RapidRunnerSpec extends RunnerBehaviour[Task]("rapid"):
  def run[A](fa: Task[A]): A   = fa.sync()
  def never: Task[Unit]        = Task.sleep(1.hour)
  def cancelItself: Task[Unit] = Task.error(InterruptedException("cancelled"))
