# Benchmarks

[← back to the README](README.md)

There is one JMH suite,
[`InMemoryErrandsBenchmark`](benchmarks/src/main/scala/errand4s/benchmarks/InMemoryErrandsBenchmark.scala). It measures
`enqueue`, `take` and `finish` of one run on the in-memory store with cats-effect: the bookkeeping, without a database.

```bash
sbt "benchmarks/Jmh/run .*InMemoryErrandsBenchmark.*"
```

No throughput is published, because the number that matters is your MongoDB's. A run costs three small writes there:
the enqueue, the claim and the outcome, plus a renewal every third of the lease for long handlers.

What is measured is how the queries scale. With a million finished runs in the collection a claim examines one index
key. The plans are in [MongoDB](docs/mongodb.md#measured-query-plans).
