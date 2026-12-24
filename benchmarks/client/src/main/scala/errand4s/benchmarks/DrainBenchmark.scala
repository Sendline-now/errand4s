package errand4s.benchmarks

import java.util.concurrent.TimeUnit

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.SingleShotTime))
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 10)
@Fork(2)
class DrainBenchmark:
  @Param(Array("floor", "errand4s-cats", "jobrunr", "errand4s-zio", "errand4s-rapid", "errand4s-kyo", "errand4s-memory"))
  var stack: String = uninitialized

  @Param(Array("1", "8"))
  var slots: Int = uninitialized

  private val arrivals = Arrivals()

  private var admin: Admin = uninitialized
  private var queue: Stack = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    queue = Stack.named(stack, admin)
    Checks.runs(queue)

  @Setup(Level.Iteration)
  def fill(): Unit = Drain.fill(queue, arrivals, slots)

  @TearDown(Level.Iteration)
  def stop(): Unit = queue.stopWorker()

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    queue.close()
    admin.close()

  @Benchmark def runThousand(): Long = Drain.settle(queue, arrivals)
