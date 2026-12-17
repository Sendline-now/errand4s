package errand4s.grafana

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

final class ErrandDashboardSpec extends AnyWordSpec, Matchers:
  "ErrandDashboard" should {
    "render and use max for the database gauges" in {
      val rendered = ErrandDashboard.dashboard.render.fold(error => fail(error.toString), identity)
      rendered should include("max(errand_ready{")
      rendered should include("max(errand_running{")
      rendered should include("max(errand_dead{")
      rendered should include("max(errand_ready_oldest_age_seconds{")
      rendered should not include "sum(errand_ready{"
      rendered should not include "sum(errand_running{"
      rendered should not include "sum(errand_dead{"
      rendered should not include "sum(errand_ready_oldest_age_seconds{"
    }
  }
