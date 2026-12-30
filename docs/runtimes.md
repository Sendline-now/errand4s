# Runtimes

[← back to the README](../README.md) · [all guides](README.md)

`errand4s.Effect[F]` is `bridge4s.AsyncEffect[F]`, from [bridge4s](https://github.com/Sendline-now/bridge4s). mongo4s uses
the same one, so an application imports one set of instances.

## With MongoDB

| Runtime | Module | Effect | Import | Acquire the client with |
| --- | --- | --- | --- | --- |
| cats-effect | `mongo4s-cats` | any `F` with `Async` | `mongo4s.cats.CatsInstances.given` | `mongo4s.cats.MongoClientResource` |
| ZIO | `mongo4s-zio` | `zio.Task` | `mongo4s.zio.ZioInstances.given` | `mongo4s.zio.MongoClientResource` |
| Kyo | `mongo4s-kyo` | `A < (Async & Abort[Throwable])` | `mongo4s.kyo.KyoInstances.given` | `mongo4s.kyo.MongoClientResource` |
| rapid | `mongo4s-rapid` | `rapid.Task` | `mongo4s.rapid.RapidInstances.given` | `mongo4s.rapid.MongoClientResource` |
| ox | `mongo4s-ox` | `Direct[A]`, which is `Ox ?=> A` | `mongo4s.ox.OxInstances.given` | `mongo4s.ox.MongoClientResource` |

Add `import errand4s.mongo.MongoInstances.given` for the codecs. The mongo4s guide
[Runtimes](https://github.com/Sendline-now/mongo4s/blob/main/docs/runtimes.md#acquiring-the-client) shows how to acquire the
client on each.

## Without MongoDB

For the in-memory store, or a store of your own:

| Module | Import | JDK |
| --- | --- | --- |
| `errand4s-cats` | `errand4s.runtime.cats.CatsInstances.given` | 17 |
| `errand4s-zio` | `errand4s.runtime.zio.ZioInstances.given` | 17 |
| `errand4s-kyo` | `errand4s.runtime.kyo.KyoInstances.given` | 25 |
| `errand4s-rapid` | `errand4s.runtime.rapid.RapidInstances.given` | 17, better 21 |
| `errand4s-ox` | `errand4s.runtime.ox.OxInstances.given` | 21 |

## Direct style on ox

Inside `supervised` a call returns its result, and a handler is a function that returns `Unit`:

```scala
import ox.{forkDiscard, supervised}

supervised {
  val client  = MongoClientResource.fromConnectionString("mongodb://localhost:27017")
  val errands = MongoErrands.create[Direct, DirectFlow](client.getDatabase("app"))

  forkDiscard(Runner(errands).handle(sendLetter)(run => mailer.send(run.payload)).run)
  serve(errands)
}
```

When the scope ends, the Runner takes no more work and gives the running handlers `shutdownGrace`, as on every runtime.

## Canceling a handler

A handler that runs out of its `timeout`, loses its lease or outlives `shutdownGrace` is canceled, and the Runner waits for
its finalizers. On `rapid` and `ox` canceling interrupts a thread, which code busy on the CPU does not notice. Such a handler may
finish after its lease was lost. Its `finish` is then `Late`, and the fencing token keeps a wrong write out of the database.

Before JDK 21 `rapid` has no virtual threads, and every handler that waits holds a thread of a small pool.

## A runtime of your own

[Write an instance](https://github.com/Sendline-now/bridge4s/blob/main/docs/testing.md#write-an-instance) of
`bridge4s.AsyncEffect[F]`. The Mongo store also needs the `StreamBridge` of bridge4s, from which mongo4s makes its
`RsBridge[F, S]`. Run `ConformanceSuite` over `InMemoryErrands[F, Encoded]` as a first test.
