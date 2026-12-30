# Contributing to errand4s

## Building

The build needs **JDK 25**, because kyo's macros do. What it publishes targets Java 17.

```bash
sbt Test/compile          # everything but the integration tests
sbt "testOnly *"          # unit tests
sbt "it/testOnly *"       # integration tests, which need Docker
sbt "scalafmtAll; it/scalafmtAll; scalafmtSbt"
```

sbt 2 takes several tasks as one string with `;`, and replays the results of tests whose inputs did not change.

| Variable | Effect |
| --- | --- |
| `ERRAND4S_TEST_JAVA_HOME` | the tests run on that JDK (17 or 21), without those of kyo |
| `ERRAND4S_MONGO_IMAGE` | the image for the integration tests, `mongo:8.2` by default |
| `ERRAND4S_MONGO_URL` | the server that `SendLetterExample` connects to |

The build reads `ERRAND4S_TEST_JAVA_HOME` when it loads. An sbt server that is already running keeps the value it
started with, so run `sbt shutdown` before you change it.

## Layout

| Path | What lives there |
| --- | --- |
| `core` | `Errand`, `Runner`, the schedules, the store's interface and `Effect`. It depends on bridge4s only |
| `mongo` | the MongoDB store |
| `runtime/*` | `Effect` for each runtime |
| `testkit` | `InMemoryErrands`, `ManualClock` and `ConformanceSuite` |
| `metrics4s`, `grafana`, `logging4s` | the integrations |
| `it` | tests against MongoDB, compiled by the newest Scala |
| `examples` | runnable applications |
| `benchmarks`, `benchmarks/client` | JMH: the codecs, and the queues against MongoDB next to JobRunr and a plain driver loop |
| `docs` | the guides |

## Tests

* A rule of the store goes into `ConformanceSuite`, so that both stores have to keep it.
* What the Runner has to do on every runtime goes into `RunnerBehaviour`, in the tests of `testkit`.
* What must not compile is tested with `typeCheckErrors`.

## Before changing the store

* Attempts are counted when a run is claimed, and `returnNow` gives one back.
* `extend`, `finish`, `fail` and `returnNow` check the token, and not the expiry.
* Every value from the user is wrapped in `$literal` inside an update pipeline.
* `enqueue` with a key is one upsert that always writes. An insert and a caught error would abort a transaction, and an
  upsert that writes nothing would let a worker read data from before the commit.

The reasons are in [DESIGN.md](DESIGN.md).

## Style

Formatting is scalafmt's. Warnings fail the build. The code has no comments: name things better, or explain in
[docs/](docs/README.md) or [DESIGN.md](DESIGN.md).

## Documentation

The README is the landing page. Behaviour, defaults and limits belong in the guide for their topic, and reasons in
DESIGN.md.

## Releasing

1. In one pull request, set the version in `build.sbt` and in the install snippets, and add a section to
   [CHANGELOG.md](CHANGELOG.md).
2. After the merge, tag that commit on `main` with the version: `v` and the number, as in `v0.2.0`.
3. The [Release](.github/workflows/release.yml) workflow checks the tag, runs the tests again and then waits for a
   maintainer to approve the `maven-central` environment.
4. After the approval it signs the artifacts and publishes them to Maven Central. A published version cannot be
   replaced or deleted.

## Pull requests

Keep one to a single change, with its tests and its documentation.
