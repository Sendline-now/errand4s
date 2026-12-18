package errand4s.benchmarks

object Checks:

  def enqueues(queue: Stack): Unit =
    queue.clear()
    queue.enqueueOne(Letter.numbered(1)): Unit
    queue.enqueueMany(List.tabulate(100)(Letter.numbered)): Unit
    queue.enqueueExisting(Letter.numbered(2)): Unit
    queue.enqueueExisting(Letter.numbered(3)): Unit
    val waiting = queue.waiting()
    require(waiting == 102, s"after 102 new jobs and one repeated key the queue holds $waiting jobs")
    queue.clear()

  def transactions(queue: Stack, admin: Admin): Unit =
    queue.clear()
    queue.enqueueInTransaction(Letter.numbered(1)): Unit
    val waiting = queue.waiting()
    val letters = admin.count(Stack.Database, Stack.Letters)
    require(waiting == 1 && letters == 1, s"one transaction left $waiting jobs and $letters letters")
    queue.clear()

  def runs(queue: Stack): Unit =
    val arrivals = Arrivals()
    val sent     = List.tabulate(3)(n => Letter.numbered(n + 10))
    queue.clear()
    queue.enqueueMany(sent): Unit
    arrivals.expect(sent.size)
    queue.startWorker(1, arrivals.arrive)
    Drain.settle(queue, arrivals)
    queue.stopWorker()
    require(arrivals.letters.sortBy(_.id) == sent, s"the handler saw ${arrivals.letters} instead of $sent")
    queue.clear()

object Drain:
  val Backlog: List[Letter] = List.tabulate(1000)(Letter.numbered)

  def fill(queue: Stack, arrivals: Arrivals, slots: Int): Unit =
    queue.clear()
    queue.enqueueMany(Backlog): Unit
    arrivals.expect(Backlog.size)
    queue.startWorker(slots, arrivals.arrive)
    arrivals.awaitFirst()

  def settle(queue: Stack, arrivals: Arrivals): Long =
    arrivals.awaitAll()
    var left = queue.waiting()
    while left > 0 do
      Thread.sleep(1)
      left = queue.waiting()
    left
