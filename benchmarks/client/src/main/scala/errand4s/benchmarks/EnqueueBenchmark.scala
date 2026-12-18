package errand4s.benchmarks

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
class EnqueueBenchmark:
  @Param(Array("floor", "errand4s-cats", "jobrunr", "errand4s-zio", "errand4s-rapid", "errand4s-kyo", "errand4s-memory"))
  var stack: String = uninitialized

  private val letters = Vector.tabulate(1000)(Letter.numbered)
  private val hundred = letters.take(100).toList
  private val counter = AtomicInteger(0)

  private var admin: Admin = uninitialized
  private var queue: Stack = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    queue = Stack.named(stack, admin)
    Checks.enqueues(queue)

  @Setup(Level.Iteration)
  def clear(): Unit =
    queue.clear()
    queue.enqueueExisting(letters(0)): Unit

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    queue.close()
    admin.close()

  @Benchmark def enqueueOne(): Any      = queue.enqueueOne(letters(counter.getAndIncrement() % letters.size))
  @Benchmark def enqueueHundred(): Any  = queue.enqueueMany(hundred)
  @Benchmark def enqueueExisting(): Any = queue.enqueueExisting(letters(1))
