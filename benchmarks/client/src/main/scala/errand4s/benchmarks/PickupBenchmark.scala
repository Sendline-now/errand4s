package errand4s.benchmarks

import java.util.concurrent.{ThreadLocalRandom, TimeUnit}

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.SingleShotTime))
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5)
@Measurement(iterations = 30)
@Fork(3)
class PickupBenchmark:
  @Param(Array("errand4s-same-process", "errand4s-other-process", "jobrunr"))
  var stack: String = uninitialized

  private val letter   = Letter.numbered(42)
  private val arrivals = Arrivals()

  private var admin: Admin = uninitialized
  private var queue: Stack = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    queue = Stack.named(stack, admin)
    Checks.runs(queue)
    queue.startWorker(1, arrivals.arrive)

  @Setup(Level.Iteration)
  def waitAtRandom(): Unit =
    arrivals.expect(1)
    Thread.sleep(ThreadLocalRandom.current().nextLong(Stack.pollInterval(stack).toMillis))

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    queue.close()
    admin.close()

  @Benchmark
  def enqueueToStart(): Unit =
    queue.enqueueOne(letter): Unit
    arrivals.awaitFirst()
