package errand4s.metrics4s

import scala.concurrent.duration.{Duration, FiniteDuration}

import metrics4s.{Allocated, Buckets, Counter, CounterOf, Dispatch, Gauge, Histogram, HistogramOf, Metrics, NoLabels, Observation}

import errand4s.{Effect, Errands, QueueStats, RunnerEvent, RunnerObserver}

object ErrandMetricDefinitions:
  val readyOldestAgeSeconds = Gauge.seconds("errand_ready_oldest_age_seconds", "Age of the oldest ready errand")
  val ready                 = Gauge("errand_ready", "Ready errands")
  val running               = Gauge("errand_running", "Running errands")
  val dead                  = Gauge("errand_dead", "Dead errands")
  val attempts              = Counter("errand_attempts", "Errand attempts taken")
  val retries               = Counter("errand_retries", "Errand retries scheduled")
  val runs                  = Counter("errand_runs", "Errand handler completions")
  val runDuration           = Histogram.seconds("errand_run_duration_seconds", "Errand handler duration", Buckets.Normal)
  val leaseLosses           = Counter("errand_lease_losses", "Errand claims whose lease was lost")
  val abandoned             = Counter("errand_abandoned", "Errands buried because their lease expired on the last attempt")

final class ErrandMetrics[F[*]] private (
    val attempts: CounterOf[F, Long, NoLabels],
    val retries: CounterOf[F, Long, NoLabels],
    val runs: CounterOf[F, Long, NoLabels],
    val runDuration: HistogramOf[F, FiniteDuration, NoLabels],
    val leaseLosses: CounterOf[F, Long, NoLabels],
    val abandoned: CounterOf[F, Long, NoLabels],
):
  def recordAttempt(): F[Unit]                                         = attempts.inc()
  def recordRetry(): F[Unit]                                           = retries.inc()
  def recordRun(duration: FiniteDuration)(using F: Effect[F]): F[Unit] =
    F.flatMap(runs.inc())(_ => runDuration.observe(duration))
  def recordLeaseLoss(): F[Unit]                                       = leaseLosses.inc()
  def recordAbandoned(count: Int): F[Unit]                             = abandoned.add(NoLabels, count.toLong)

  def observer(using F: Effect[F]): RunnerObserver[F] = new RunnerObserver[F]:
    def onEvent(event: RunnerEvent): F[Unit] = event match
      case RunnerEvent.Claimed(_, _, _, _)           => recordAttempt()
      case RunnerEvent.Retried(_, _, _, _, _, _)     => recordRetry()
      case RunnerEvent.Done(_, _, _, _, duration)    => recordRun(duration)
      case RunnerEvent.Dead(_, _, _, _, duration, _) => recordRun(duration)
      case RunnerEvent.LeaseLost(_, _, _, _)         => recordLeaseLoss()
      case RunnerEvent.Returned(_, _, _, _)          => F.unit
      case RunnerEvent.Abandoned(count)              => recordAbandoned(count)
      case RunnerEvent.PollFailed(_)                 => F.unit

object ErrandMetrics:
  def create[F[*]](using metrics: Metrics[F], F: Effect[F]): F[ErrandMetrics[F]] =
    F.flatMap(metrics.register(ErrandMetricDefinitions.attempts)) { attempts =>
      F.flatMap(metrics.register(ErrandMetricDefinitions.retries)) { retries =>
        F.flatMap(metrics.register(ErrandMetricDefinitions.runs)) { runs =>
          F.flatMap(metrics.register(ErrandMetricDefinitions.runDuration)) { duration =>
            F.flatMap(metrics.register(ErrandMetricDefinitions.leaseLosses)) { losses =>
              F.map(metrics.register(ErrandMetricDefinitions.abandoned)) { abandoned =>
                new ErrandMetrics[F](attempts, retries, runs, duration, losses, abandoned)
              }
            }
          }
        }
      }
    }

object ErrandGauges:
  def observe[F[*], Tx](errands: Errands[F, Tx], timeout: FiniteDuration = FiniteDuration(5, java.util.concurrent.TimeUnit.SECONDS))(using
      metrics: Metrics[F],
      F: Effect[F],
      dispatch: Dispatch[F],
  ): Allocated[F, Unit] =
    metrics.observeAllF(errands.stats, timeout)(
      Observation(ErrandMetricDefinitions.readyOldestAgeSeconds)((stats: QueueStats, out) => out.report(stats.oldestReadyAge.getOrElse(Duration.Zero))),
      Observation(ErrandMetricDefinitions.ready)((stats: QueueStats, out) => out.report(stats.ready.toDouble)),
      Observation(ErrandMetricDefinitions.running)((stats: QueueStats, out) => out.report(stats.running.toDouble)),
      Observation(ErrandMetricDefinitions.dead)((stats: QueueStats, out) => out.report(stats.dead.toDouble)),
    )
