package errand4s.logging

import logging4s.core.{Loggable, Logging}

import errand4s.{RunnerEvent, RunnerObserver}

final case class ErrandLogRecord(
    event: String,
    errand: String,
    runId: String,
    attempt: Int,
    maxAttempts: Int,
    durationMs: Long = 0L,
    outcome: String = "",
    errorClass: String = "",
) derives Loggable

final class ErrandLogging[F[*]](logger: Logging[F]):
  def claimed(errand: String, runId: String, attempt: Int, maxAttempts: Int): F[Unit] =
    logger.debug("errand claimed", ErrandLogRecord("claimed", errand, runId, attempt, maxAttempts))

  def done(errand: String, runId: String, attempt: Int, maxAttempts: Int, durationMs: Long): F[Unit] =
    logger.info("errand done", ErrandLogRecord("done", errand, runId, attempt, maxAttempts, durationMs, "ok"))

  def retry(errand: String, runId: String, attempt: Int, maxAttempts: Int, durationMs: Long, errorClass: String = ""): F[Unit] =
    logger.info("errand retry", ErrandLogRecord("retry", errand, runId, attempt, maxAttempts, durationMs, "retry", errorClass))

  def dead(errand: String, runId: String, attempt: Int, maxAttempts: Int, durationMs: Long, outcome: String = "dead", errorClass: String = ""): F[Unit] =
    logger.warn("errand dead", ErrandLogRecord("dead", errand, runId, attempt, maxAttempts, durationMs, outcome, errorClass))

  def leaseLost(errand: String, runId: String, attempt: Int, maxAttempts: Int): F[Unit] =
    logger.warn("errand lease lost", ErrandLogRecord("lease-lost", errand, runId, attempt, maxAttempts))

  def cancelObserved(errand: String, runId: String, attempt: Int, maxAttempts: Int): F[Unit] =
    logger.info("errand cancelled", ErrandLogRecord("cancel-observed", errand, runId, attempt, maxAttempts))

  def shutdownReturned(errand: String, runId: String, attempt: Int, maxAttempts: Int): F[Unit] =
    logger.info("errand returned at shutdown", ErrandLogRecord("shutdown-return", errand, runId, attempt, maxAttempts))

  def abandoned(count: Int): F[Unit] =
    logger.warn("errands abandoned", ErrandLogRecord("abandoned", "", "", 0, 0, 0L, s"$count dead"))

  def onDeadFailed(errand: String, runId: String, errorClass: String): F[Unit] =
    logger.warn("errand onDead failed", ErrandLogRecord("on-dead-failed", errand, runId, 0, 0, errorClass = errorClass))

  def pollFailed(error: Throwable): F[Unit] =
    logger.warn("errand poll failed", ErrandLogRecord("poll-failed", "", "", 0, 0, errorClass = error.getClass.getName))

  def observer: RunnerObserver[F] = new RunnerObserver[F]:
    def onEvent(event: RunnerEvent): F[Unit] = event match
      case RunnerEvent.Claimed(name, runId, attempt, maxAttempts)                            =>
        claimed(name, runId.value, attempt, maxAttempts)
      case RunnerEvent.Done(name, runId, attempt, maxAttempts, duration)                     =>
        done(name, runId.value, attempt, maxAttempts, duration.toMillis)
      case RunnerEvent.Retried(name, runId, attempt, maxAttempts, duration, _, errorClass)   =>
        retry(name, runId.value, attempt, maxAttempts, duration.toMillis, errorClass)
      case RunnerEvent.Dead(name, runId, attempt, maxAttempts, duration, reason, errorClass) =>
        dead(name, runId.value, attempt, maxAttempts, duration.toMillis, reason.toString.toLowerCase, errorClass)
      case RunnerEvent.LeaseLost(name, runId, attempt, maxAttempts)                          =>
        leaseLost(name, runId.value, attempt, maxAttempts)
      case RunnerEvent.Returned(name, runId, attempt, maxAttempts)                           =>
        shutdownReturned(name, runId.value, attempt, maxAttempts)
      case RunnerEvent.Abandoned(count)                                                      =>
        abandoned(count)
      case RunnerEvent.OnDeadFailed(name, runId, errorClass)                                 =>
        onDeadFailed(name, runId.value, errorClass)
      case RunnerEvent.PollFailed(error)                                                     =>
        pollFailed(error)

object ErrandLogging:
  def apply[F[*]](using logger: Logging[F]): ErrandLogging[F] = new ErrandLogging[F](logger)
