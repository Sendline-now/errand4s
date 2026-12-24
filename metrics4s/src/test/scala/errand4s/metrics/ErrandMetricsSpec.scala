package errand4s.metrics

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import metrics4s.Metrics
import metrics4s.testkit.MetricsTestkit

import errand4s.Errand
import errand4s.{RunId, RunnerEvent}
import errand4s.testkit.{InMemoryErrands, InMemoryTx, ManualClock}

import errand4s.runtime.cats.CatsInstances.given
import metrics4s.runtime.cats.CatsInstances.given
import errand4s.testkit.InMemoryInstances.given

final class ErrandMetricsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  "ErrandMetrics" should {
    "register counters and a histogram and record through them" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      for
        metrics <- ErrandMetrics.create[IO]
        _       <- metrics.recordAttempt()
        _       <- metrics.recordRetry()
        _       <- metrics.recordLeaseLoss()
        _       <- metrics.recordRun(50.millis)
      yield
        testkit.value(ErrandMetricDefinitions.attempts) shouldBe Some(1.0)
        testkit.value(ErrandMetricDefinitions.retries) shouldBe Some(1.0)
        testkit.value(ErrandMetricDefinitions.leaseLosses) shouldBe Some(1.0)
        testkit.value(ErrandMetricDefinitions.runs) shouldBe Some(1.0)
        testkit.histogram(ErrandMetricDefinitions.runDuration).map(_.count) shouldBe Some(1L)
    }

    "read the database gauges at scrape time through the store" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      val clock         = ManualClock()
      val errands       = InMemoryErrands[IO, Any](clock)
      for
        _           <- errands.enqueueAuto(Errand[String]("probe")("payload"))
        allocated    = ErrandGauges.observe[IO, InMemoryTx[Any]](errands)
        pair        <- allocated.allocate
        (_, release) = pair
        ready        = testkit.value(ErrandMetricDefinitions.ready)
        dead         = testkit.value(ErrandMetricDefinitions.dead)
        _           <- release
      yield
        ready shouldBe Some(1.0)
        dead shouldBe Some(0.0)
    }

    "read the database gauges per errand through statsByKind, with zero for an errand that has nothing" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      val errands       = InMemoryErrands[IO, Any](ManualClock())
      val names         = List("probe", "idle")
      val labels        = ErrandMetrics.errandLabels(names)
      for
        _           <- errands.enqueueAuto(Errand[String]("probe")("one"))
        _           <- errands.enqueueAuto(Errand[String]("probe")("two"))
        pair        <- ErrandGauges.observe[IO, InMemoryTx[Any]](errands, names).allocate
        (_, release) = pair
        probe        = testkit.value(ErrandMetricDefinitions.ready.labelled(using labels), ErrandLabel("probe"))
        idle         = testkit.value(ErrandMetricDefinitions.ready.labelled(using labels), ErrandLabel("idle"))
        _           <- release
      yield
        probe shouldBe Some(2.0)
        idle shouldBe Some(0.0)
    }

    "map Runner events through its observer" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      for
        metrics <- ErrandMetrics.create[IO]
        observer = metrics.observer
        _       <- observer.onEvent(RunnerEvent.Claimed("letter", RunId("id"), 1, 3))
        _       <- observer.onEvent(RunnerEvent.Retried("letter", RunId("id"), 1, 3, 5.millis, 1.second, "java.lang.RuntimeException"))
        _       <- observer.onEvent(RunnerEvent.Done("letter", RunId("id"), 2, 3, 7.millis))
        _       <- observer.onEvent(RunnerEvent.Dead("letter", RunId("id"), 2, 3, 9.millis, errand4s.FailureKind.Handler, "java.lang.RuntimeException"))
        _       <- observer.onEvent(RunnerEvent.LeaseLost("letter", RunId("id"), 2, 3))
      yield
        testkit.value(ErrandMetricDefinitions.attempts) shouldBe Some(1.0)
        testkit.value(ErrandMetricDefinitions.retries) shouldBe Some(1.0)
        testkit.value(ErrandMetricDefinitions.runs) shouldBe Some(2.0)
        testkit.value(ErrandMetricDefinitions.leaseLosses) shouldBe Some(1.0)
        testkit.histogram(ErrandMetricDefinitions.runDuration).map(_.count) shouldBe Some(2L)
    }

    "keep a bounded label per registered errand" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      for
        metrics <- ErrandMetrics.create[IO](List("letter", "account-pass"))
        _       <- metrics.recordAttempt("letter")
        _       <- metrics.recordRun("account-pass", 250.millis)
        _       <- metrics.recordAttempt("not-registered")
      yield
        testkit.value(metrics.attempts.definition, ErrandLabel("letter")) shouldBe Some(1.0)
        testkit.value(metrics.attempts.definition, ErrandLabel("account-pass")) shouldBe Some(0.0)
        testkit.histogram(metrics.runDuration.definition, ErrandLabel("account-pass")).map(_.count) shouldBe Some(1L)
    }

    "count abandoned runs as one unlabelled total when the other metrics carry the errand label" in {
      val testkit       = MetricsTestkit()
      given Metrics[IO] = testkit.metrics[IO]
      for
        metrics <- ErrandMetrics.create[IO](List("letter"))
        _       <- metrics.observer.onEvent(RunnerEvent.Abandoned(2))
        _       <- metrics.observer.onEvent(RunnerEvent.Abandoned(1))
      yield testkit.value(ErrandMetricDefinitions.abandoned) shouldBe Some(3.0)
    }
  }
