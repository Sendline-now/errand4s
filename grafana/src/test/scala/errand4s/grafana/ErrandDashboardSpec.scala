package errand4s.grafana

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

final class ErrandDashboardSpec extends AnyWordSpec, Matchers:
  "ErrandDashboard" should {
    "take the largest database gauge per errand, since every pod reports the same value" in {
      val rendered = ErrandDashboard.dashboard.render.fold(error => fail(error.toString), identity)
      rendered should include("max by (errand) (errand_ready{")
      rendered should include("max by (errand) (errand_running{")
      rendered should include("max by (errand) (errand_dead{")
      rendered should include("max by (errand) (errand_ready_oldest_age_seconds{")
      rendered should not include "sum(errand_ready{"
      rendered should not include "max(errand_ready{"
    }

    "sum the per-errand queues for the totals at the top" in {
      val rendered = ErrandDashboard.dashboard.render.fold(error => fail(error.toString), identity)
      rendered should include("sum(max by (errand) (errand_ready{")
      rendered should include("sum(max by (errand) (errand_running{")
      rendered should include("sum(max by (errand) (errand_dead{")
      rendered should include("max(errand_ready_oldest_age_seconds{")
    }
  }
