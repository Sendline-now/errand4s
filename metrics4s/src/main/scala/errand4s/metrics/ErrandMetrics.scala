package errand4s.metrics

import scala.concurrent.duration.{Duration, FiniteDuration}

import metrics4s.{Allocated, Buckets, Counter, CounterOf, Dispatch, Gauge, Histogram, HistogramOf, LabelValue, Labels, Metrics, NoLabels, Observation}

import errand4s.{Effect, Errands, QueueStats, RunnerEvent, RunnerObserver}

final case class ErrandLabel(value: String)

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
      case RunnerEvent.Claimed(_, _, _, _)              => recordAttempt()
      case RunnerEvent.Retried(_, _, _, _, _, _, _)     => recordRetry()
      case RunnerEvent.Done(_, _, _, _, duration)       => recordRun(duration)
      case RunnerEvent.Dead(_, _, _, _, duration, _, _) => recordRun(duration)
      case RunnerEvent.LeaseLost(_, _, _, _)            => recordLeaseLoss()
      case RunnerEvent.Returned(_, _, _, _)             => F.unit
      case RunnerEvent.Abandoned(count)                 => recordAbandoned(count)
      case RunnerEvent.OnDeadFailed(_, _, _)            => F.unit
      case RunnerEvent.PollFailed(_)                    => F.unit

object ErrandMetrics:
  private[metrics] def errandLabels(names: List[String]): Labels[ErrandLabel] =
    given LabelValue[ErrandLabel] = LabelValue.enumerated(names.map(ErrandLabel(_)))(_.value)
    Labels.single[ErrandLabel]("errand")

  def create[F[*]](names: List[String])(using metrics: Metrics[F], F: Effect[F]): F[LabelledErrandMetrics[F]] =
    LabelledErrandMetrics.create(names)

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

  def observe[F[*], Tx](errands: Errands[F, Tx], names: List[String], timeout: FiniteDuration)(using
      metrics: Metrics[F],
      F: Effect[F],
      dispatch: Dispatch[F],
  ): Allocated[F, Unit] =
    val labels        = ErrandMetrics.errandLabels(names)
    val definedLabels = labels
    metrics.observeAllF(errands.statsByKind, timeout)(
      Observation(ErrandMetricDefinitions.readyOldestAgeSeconds.labelled(using definedLabels))((stats: Map[String, QueueStats], out) =>
        names.foreach(name => out.report(ErrandLabel(name), stats.get(name).flatMap(_.oldestReadyAge).getOrElse(Duration.Zero)))
      ),
      Observation(ErrandMetricDefinitions.ready.labelled(using definedLabels))((stats: Map[String, QueueStats], out) =>
        names.foreach(name => out.report(ErrandLabel(name), stats.get(name).map(_.ready.toDouble).getOrElse(0.0)))
      ),
      Observation(ErrandMetricDefinitions.running.labelled(using definedLabels))((stats: Map[String, QueueStats], out) =>
        names.foreach(name => out.report(ErrandLabel(name), stats.get(name).map(_.running.toDouble).getOrElse(0.0)))
      ),
      Observation(ErrandMetricDefinitions.dead.labelled(using definedLabels))((stats: Map[String, QueueStats], out) =>
        names.foreach(name => out.report(ErrandLabel(name), stats.get(name).map(_.dead.toDouble).getOrElse(0.0)))
      ),
    )

  def observe[F[*], Tx](errands: Errands[F, Tx], names: List[String])(using
      metrics: Metrics[F],
      F: Effect[F],
      dispatch: Dispatch[F],
  ): Allocated[F, Unit] =
    observe(errands, names, FiniteDuration(5, java.util.concurrent.TimeUnit.SECONDS))

final class LabelledErrandMetrics[F[*]] private (
    val names: List[String],
    val attempts: CounterOf[F, Long, ErrandLabel],
    val retries: CounterOf[F, Long, ErrandLabel],
    val runs: CounterOf[F, Long, ErrandLabel],
    val runDuration: HistogramOf[F, FiniteDuration, ErrandLabel],
    val leaseLosses: CounterOf[F, Long, ErrandLabel],
    val abandoned: CounterOf[F, Long, NoLabels],
):
  private val known = names.toSet

  def recordAbandoned(count: Int): F[Unit] = abandoned.add(NoLabels, count.toLong)

  def recordAttempt(errand: String)(using F: Effect[F]): F[Unit] =
    if known.contains(errand) then attempts.inc(ErrandLabel(errand)) else F.unit

  def recordRetry(errand: String)(using F: Effect[F]): F[Unit] =
    if known.contains(errand) then retries.inc(ErrandLabel(errand)) else F.unit

  def recordRun(errand: String, duration: FiniteDuration)(using F: Effect[F]): F[Unit] =
    if known.contains(errand) then F.flatMap(runs.inc(ErrandLabel(errand)))(_ => runDuration.observe(ErrandLabel(errand), duration)) else F.unit

  def recordLeaseLoss(errand: String)(using F: Effect[F]): F[Unit] =
    if known.contains(errand) then leaseLosses.inc(ErrandLabel(errand)) else F.unit

  def observer(using F: Effect[F]): RunnerObserver[F] = new RunnerObserver[F]:
    def onEvent(event: RunnerEvent): F[Unit] = event match
      case RunnerEvent.Claimed(name, _, _, _)              => recordAttempt(name)
      case RunnerEvent.Retried(name, _, _, _, _, _, _)     => recordRetry(name)
      case RunnerEvent.Done(name, _, _, _, duration)       => recordRun(name, duration)
      case RunnerEvent.Dead(name, _, _, _, duration, _, _) => recordRun(name, duration)
      case RunnerEvent.LeaseLost(name, _, _, _)            => recordLeaseLoss(name)
      case RunnerEvent.Returned(_, _, _, _)                => F.unit
      case RunnerEvent.Abandoned(count)                    => recordAbandoned(count)
      case RunnerEvent.OnDeadFailed(_, _, _)               => F.unit
      case RunnerEvent.PollFailed(_)                       => F.unit

object LabelledErrandMetrics:
  def create[F[*]](names: List[String])(using metrics: Metrics[F], F: Effect[F]): F[LabelledErrandMetrics[F]] =
    val labels = ErrandMetrics.errandLabels(names)
    def defs   = (
      ErrandMetricDefinitions.attempts.labelled(using labels),
      ErrandMetricDefinitions.retries.labelled(using labels),
      ErrandMetricDefinitions.runs.labelled(using labels),
      ErrandMetricDefinitions.runDuration.labelled(using labels),
      ErrandMetricDefinitions.leaseLosses.labelled(using labels),
    )
    val d      = defs
    F.flatMap(metrics.register(d._1)) { attempts =>
      F.flatMap(metrics.register(d._2)) { retries =>
        F.flatMap(metrics.register(d._3)) { runs =>
          F.flatMap(metrics.register(d._4)) { duration =>
            F.flatMap(metrics.register(d._5)) { losses =>
              F.map(metrics.register(ErrandMetricDefinitions.abandoned)) { abandoned =>
                new LabelledErrandMetrics[F](names, attempts, retries, runs, duration, losses, abandoned)
              }
            }
          }
        }
      }
    }
