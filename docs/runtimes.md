# Runtimes

[← back to the README](../README.md) · [all guides](README.md)

`errand4s-core` has no effect library in it. A runtime module provides `given errand4s.Effect[F]`, and the Mongo
store additionally needs the mongo4s runtime instances for its client and reactive-streams bridge.

| Module | Effect | Import | Notes |
| --- | --- | --- | --- |
| `errand4s-cats` | any `F` with `cats.effect.kernel.Async` | `errand4s.runtime.cats.CatsInstances.given` | |
| `errand4s-zio` | `zio.Task` | `errand4s.runtime.zio.ZioInstances.given` | |
| `errand4s-kyo` | `A < (Async & Abort[Throwable])`, alias `KIO[A]` | `errand4s.runtime.kyo.KyoInstances.given` | needs JDK 25 |
| `errand4s-rapid` | `rapid.Task` | `errand4s.runtime.rapid.RapidInstances.given` | JDK 21 or newer is better |

A Mongo application imports both the mongo4s instances (which it already needs to create `MongoClient`) and the
`errand4s` instances for the same runtime:

```scala
import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given
```

The testkit needs only the `errand4s` instance. See [Getting started](getting-started.md#the-three-imports).

* [Why two effects](#why-two-effects)
* [What `Effect` provides](#what-effect-provides)
* [cats-effect](#cats-effect)
* [ZIO](#zio)
* [Kyo](#kyo)
* [rapid](#rapid)
* [Writing a runtime of your own](#writing-a-runtime-of-your-own)

## Why two effects

The Runner has to start fibers and cancel them one by one, and mongo4s's `Effect` has `race` but no `start`.
`errand4s-core` depends on nothing, so it has an interface of its own, and a Mongo application imports both sets.
metrics4s and logging4s do not add a third: those integrations take the `Metrics[F]` or `Logging[F]` you already have.

## What `Effect` provides

```scala
trait Effect[F[*]]:
  def pure[A](a: A): F[A]
  def delay[A](a: => A): F[A]
  def map[A, B](fa: F[A])(f: A => B): F[B]
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]
  def raiseError[A](error: Throwable): F[A]
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]
  def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A]
  def race[A, B](first: F[A], second: F[B]): F[Either[A, B]]
  def start[A](fa: F[A]): F[Fiber[F, A]]

trait Fiber[F[*], A]:
  def join: F[A]
  def cancel: F[Unit]
```

`race` cancels the loser. `monotonic`, `sleep`, `await`, `randomDouble`, `suspend`, `attempt`, `guarantee`, `onError`,
`bracket`/`bracketCase`, `foreach` and `uncancelable` have defaults. `await(signal)` waits for a
`CompletableFuture[Unit]`: the Runner waits on one for a free slot, for a local enqueue and for the next poll, and a
handler that finishes completes it. The default looks at the future every millisecond; the four runtimes here
override it to be resumed by the future itself. The default `uncancelable` protects nothing; a runtime that can mask cancellation should override it, because the Runner claims runs under it. `ExitCase` is `Succeeded`,
`Errored(error)` or `Canceled`. A finalizer that fails follows three rules: a failure after
success is raised, after cancellation it is ignored, and after another error it is attached as suppressed.
`Fiber.join` returns the value, raises the error or raises `CancellationException` when the fiber was cancelled;
`Fiber.cancel` is idempotent.

## cats-effect

```scala
import errand4s.runtime.cats.CatsInstances.given
```

The instance works for any `F` with `cats.effect.kernel.Async[F]`, including `IO`. `start` wraps
`F.start(fa)`; `race` uses `F.race` (the loser is cancelled); `guaranteeCase` maps cats `Outcome` to
`ExitCase`; `bracketCase` is overridden to keep the `ExitCase`. A client is acquired with mongo4s's
`mongo4s.cats.MongoClientResource` (a `Resource[F, MongoClient[F, CatsStream[F]]]`). For the in-memory store an
`IO` program needs only `CatsInstances.given`.

## ZIO

```scala
import errand4s.runtime.zio.ZioInstances.given
```

`Effect[Task]` (`zio.Task`). `start` is `forkDaemon`, so a handler does not depend on the fiber that started it; `join` raises `CancellationException` for a fiber that was interrupted; `cancel` is `fiber.interrupt`.
`race` is `raceFirst`, so the winner's side is preserved (`Left` for the first, `Right` for the second); it is not
the same branch choice as cats's `race`, and code should match `Either` rather than assume which side won.
`guaranteeCase` runs the finalizer uninterruptibly and treats interruption as `ExitCase.Canceled`.
mongo4s provides `mongo4s.zio.MongoClientResource` for the client.

## Kyo

```scala
import errand4s.runtime.kyo.KyoInstances.given
```

`type KIO[A] = A < (Async & Abort[Throwable])`. `start` uses `Fiber.initUnscoped`; `join` is `Fiber.get`;
`cancel` is `interruptAwait`. `race` is `Async.raceFirst` over two effects mapped to `Either`. `guaranteeCase`
uses `Scope.run`/`Scope.ensure`; an `Interrupted` panic is `ExitCase.Canceled`. Kyo ships Java 25 class files, so
both building and running this module need JDK 25. mongo4s provides `mongo4s.kyo.MongoClientResource`; the client
is acquired in a `Scope`. The runtime smoke test in `runtime/kyo` runs `start`/`join`/`race` against the
in-memory store through `KyoApp.runAndBlock`.

## rapid

```scala
import errand4s.runtime.rapid.RapidInstances.given
```

`Effect[rapid.Task]`. `start` wraps `Task.start`; `join` is `fiber.join`; `cancel` interrupts the task and waits for it to end.
`race` starts both tasks, completes a shared `Task.completable`, and cancels both after one settles; on JDK 21+
it waits on the completer thread, otherwise it polls with a capped pause. `guaranteeCase` uses
`fa.attempt`, and takes an `InterruptedException` for a cancellation. rapid cannot mask cancellation, so `uncancelable` changes nothing there. Before JDK 21 rapid has no virtual threads, and every handler that waits holds a thread of a small pool. A handler busy on the CPU may keep running after its fiber is interrupted; the fencing token is
the database protection. mongo4s provides `mongo4s.rapid.MongoClientResource`.

## Writing a runtime of your own

Implement `errand4s.Effect[F]`  and provide it as a `given`. The abstract members are the nine listed under [What `Effect` provides](#what-effect-provides); everything
else has a working default. Override `await` if your runtime can wait for a `CompletableFuture` without polling. Offer `start` with real cancellation if your runtime can; if it cannot, document that
a handler may finish after its lease was lost — `finish` will then be `Late` and the fencing token still prevents
a wrong write. For the Mongo store, also provide `RsBridge[F, S]` from mongo4s; `MongoErrands.create` only needs
`Effect[F]`, `RsBridge[F, S]` and the codec `Codec` instances at call sites. A `ConformanceSuite` run over your
runtime with `InMemoryErrands[F, Encoded]` is the quickest smoke test.
