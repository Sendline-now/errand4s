package errand4s.grafana

import metrics4s.GaugeDef
import metrics4s.grafana.{Dashboard, Panel, Pods, Query, Row, ServiceFilter, Stat, Stats, Target}

import errand4s.metrics.ErrandMetricDefinitions

object ErrandDashboard:
  private def perErrand(gauge: GaugeDef[?, ?]): String =
    s"max by (errand) (${Query.selector(gauge.name.value)})"

  private def total(gauge: GaugeDef[?, ?]): Stat =
    Stat.custom(gauge.help, "short", s"`${gauge.name.value}`: ${gauge.help}, summed over errands.")(
      Target(s"sum(${perErrand(gauge)})", Set(gauge.name.value))
    )

  private def byErrand(gauge: GaugeDef[?, ?], title: String, unit: String): Panel =
    Panel
      .custom(title, unit, s"`${gauge.name.value}`: ${gauge.help}, per errand. Every pod reports the same database value.")(
        Target(perErrand(gauge), "{{errand}}", Set(gauge.name.value))
      )
      .fromZero

  private val stats: Stats =
    Stats(
      Stat.gauge(ErrandMetricDefinitions.readyOldestAgeSeconds, Pods.Max).titled("Oldest ready age"),
      total(ErrandMetricDefinitions.ready),
      total(ErrandMetricDefinitions.running),
      total(ErrandMetricDefinitions.dead),
    )

  val rows: List[Row] = List(
    Row("Is the queue moving?")(
      byErrand(ErrandMetricDefinitions.readyOldestAgeSeconds, "Oldest ready age", "s"),
      byErrand(ErrandMetricDefinitions.ready, ErrandMetricDefinitions.ready.help, "short"),
      byErrand(ErrandMetricDefinitions.running, ErrandMetricDefinitions.running.help, "short"),
      byErrand(ErrandMetricDefinitions.dead, ErrandMetricDefinitions.dead.help, "short"),
    ),
    Row("Processing")(
      Panel.rate(ErrandMetricDefinitions.attempts),
      Panel.rate(ErrandMetricDefinitions.retries),
      Panel.rate(ErrandMetricDefinitions.runs),
      Panel.rate(ErrandMetricDefinitions.leaseLosses),
      Panel.rate(ErrandMetricDefinitions.abandoned),
      Panel.latency(ErrandMetricDefinitions.runDuration),
    ),
  )

  val dashboard: Dashboard =
    Dashboard("errand4s", "errand4s", "errands", ServiceFilter.regex(".*"))((stats :: rows)*)
