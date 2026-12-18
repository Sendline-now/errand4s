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
class TransactionBenchmark:
  @Param(Array("floor", "errand4s-cats", "errand4s-zio", "errand4s-rapid", "errand4s-kyo"))
  var stack: String = uninitialized

  private val letters = Vector.tabulate(1000)(Letter.numbered)
  private val counter = AtomicInteger(0)

  private var admin: Admin = uninitialized
  private var queue: Stack = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = Admin()
    queue = Stack.named(stack, admin)
    Checks.transactions(queue, admin)

  @Setup(Level.Iteration)
  def clear(): Unit = queue.clear()

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    queue.close()
    admin.close()

  @Benchmark def enqueueInTransaction(): Any = queue.enqueueInTransaction(letters(counter.getAndIncrement() % letters.size))
