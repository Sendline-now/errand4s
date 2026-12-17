package errand4s.grafana

import metrics4s.grafana.{Dashboard, Panel, Pods, Row, ServiceFilter, Stat, Stats}

import errand4s.metrics.ErrandMetricDefinitions

object ErrandDashboard:
  private val stats: Stats =
    Stats(
      Stat.gauge(ErrandMetricDefinitions.readyOldestAgeSeconds, Pods.Max).titled("Oldest ready age"),
      Stat.gauge(ErrandMetricDefinitions.ready, Pods.Max),
      Stat.gauge(ErrandMetricDefinitions.running, Pods.Max),
      Stat.gauge(ErrandMetricDefinitions.dead, Pods.Max),
    )

  val rows: List[Row] = List(
    Row("Is the queue moving?")(
      Panel.gauge(ErrandMetricDefinitions.readyOldestAgeSeconds, Pods.Max).titled("Oldest ready age").fromZero,
      Panel.gauge(ErrandMetricDefinitions.ready, Pods.Max).fromZero,
      Panel.gauge(ErrandMetricDefinitions.running, Pods.Max).fromZero,
      Panel.gauge(ErrandMetricDefinitions.dead, Pods.Max).fromZero,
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
