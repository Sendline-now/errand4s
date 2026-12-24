package errand4s

import scala.concurrent.duration.FiniteDuration

enum RunnerEvent:
  case Claimed(name: String, runId: RunId, attempt: Int, maxAttempts: Int)
  case Done(name: String, runId: RunId, attempt: Int, maxAttempts: Int, duration: FiniteDuration)
  case Retried(name: String, runId: RunId, attempt: Int, maxAttempts: Int, duration: FiniteDuration, delay: FiniteDuration, errorClass: String)
  case Dead(name: String, runId: RunId, attempt: Int, maxAttempts: Int, duration: FiniteDuration, reason: FailureKind, errorClass: String)
  case LeaseLost(name: String, runId: RunId, attempt: Int, maxAttempts: Int)
  case Returned(name: String, runId: RunId, attempt: Int, maxAttempts: Int)
  case Abandoned(count: Int)
  case OnDeadFailed(name: String, runId: RunId, errorClass: String)
  case PollFailed(error: Throwable)

trait RunnerObserver[F[*]]:
  def onEvent(event: RunnerEvent): F[Unit]

object RunnerObserver:
  def apply[F[*]](f: RunnerEvent => F[Unit]): RunnerObserver[F] = new RunnerObserver[F]:
    def onEvent(event: RunnerEvent): F[Unit] = f(event)
