package errand4s.benchmarks

import java.util.concurrent.TimeUnit

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.SingleShotTime))
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 1)
@Measurement(iterations = 5)
@Fork(1)
class TwoErrandsBenchmark:
  @Param(Array("one", "two"))
  var errands: String = uninitialized

  @Param(Array("1", "8"))
  var slots: Int = uninitialized

  private val arrivals = Arrivals()

  private var admin: Admin = uninitialized
  private var queue: Stack = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    queue = CatsStacks.mongo(admin, sameProcess = true, idleNeighbour = errands == "two")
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
