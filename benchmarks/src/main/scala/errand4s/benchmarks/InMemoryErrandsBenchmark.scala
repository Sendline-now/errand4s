package errand4s.benchmarks

import java.util.concurrent.TimeUnit

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole

import errand4s.*
import errand4s.testkit.{InMemoryErrands, InMemoryInstances, ManualClock}

import errand4s.testkit.InMemoryInstances.given
import errand4s.runtime.cats.CatsInstances.given

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
class InMemoryErrandsBenchmark:
  private val F       = summon[Effect[IO]]
  private val clock   = ManualClock()
  private val errands = InMemoryErrands[IO, Any](clock)
  private val errand  = Errand[String]("bench")

  @Benchmark
  def enqueueTakeFinish(blackhole: Blackhole): Unit =
    val program = F.void(errands.enqueueAuto(errand("payload"))) *>
      errands.take(1, Set("bench"), WorkerId("bench-worker"), 30.seconds, includeExpired = false).flatMap { claims =>
        F.foreach(claims)(claim => F.void(errands.finish(claim)))
      }
    blackhole.consume(program.unsafeRunSync())
