# Schedules

[← back to the README](../README.md) · [all guides](README.md)

A schedule turns one errand into recurring work. The definition lives in MongoDB, every copy may advance it,
and a deterministic occurrence id makes the database the arbiter: no leader election is involved.

```scala
import java.time.ZoneId
import scala.concurrent.duration.*
import errand4s.*

val digest = Errand[Unit]("digest")

errands.scheduleUnitAuto(digest, Cron("0 9 * * *", ZoneId.of("Asia/Qyzylorda")))
errands.scheduleUnitAuto(digest, Every(5.minutes), missed = Missed.Once, id = Some(ScheduleId("digest-every-five")))
errands.unscheduleAuto(ScheduleId("digest-every-five"))
```

`scheduleUnit` (and its auto-commit form `scheduleUnitAuto`) accepts an `Errand[Unit]` directly (the form above);
`schedule` (or `scheduleAuto`) accepts a `Submission[A]` when the scheduled work has a payload. Both return the
`ScheduleId`. An optional `id` names the definition; the default is the errand name.
Several schedules with different ids may share one errand. `schedule` keeps an existing cursor when the same
definition (errand, rule, missed policy) is registered again, which is what every copy does at startup. Changing
the rule, zone or missed policy resets `nextAt` to the first occurrence of the new rule after now; already created
runs are left alone.

* [Cron and Every](#cron-and-every)
* [DST: the gap and the overlap](#dst-the-gap-and-the-overlap)
* [Missed occurrences and the grace window](#missed-occurrences-and-the-grace-window)
* [Occurrence ids](#occurrence-ids)
* [Advancing without a leader](#advancing-without-a-leader)
* [Several copies and startup](#several-copies-and-startup)
* [Caveats](#caveats)

## Cron and Every

`Cron(expression, zone)` has five fields: minute, hour, day of month, month, day of week. Ranges, lists, steps
and three-letter names (`JAN`–`DEC`, `SUN`–`SAT`) are supported. There is no seconds field and there is no
host-default overload: `zone: java.time.ZoneId` is a required constructor argument. `Cron` validates its fields at
construction. When both day-of-month and day-of-week are restricted (neither is `*`/`?`), a date matching either
one qualifies, as in Vixie cron; when one is `*`, only the other restricts.

It does **not** support `@daily`/`@hourly` aliases, wrap-around ranges such as `FRI-MON` or
`MON-SUN` written as a range (use a list `MON,TUE,WED,THU,FRI,SAT,SUN`), or the `L`/`W`/`#` day syntax. The
parser rejects those expressions at construction with `IllegalArgumentException`. This is a deliberate small
parser, not a full Vixie cron implementation.

`Every(interval)` is the rule for frequent jobs. Occurrences are `firstNextAt + n * interval` in real elapsed
time; there is no zone and DST does not change them. The first `nextAt` for a new definition is
`now + interval`. `Every` does not coalesce around a DST change: a five-minute job fires 288 times in any 24 hours, through the repeated hour and the gap. Use `Cron` when the job is about calendar time (a daily 09:00
digest) and `Every` when it is about frequency (every five minutes).

## DST: the gap and the overlap

Cron is a rule about local wall-clock time in its zone, not elapsed time. Both awkward cases are fixed and
tested:

* **Spring forward (a gap).** In `America/New_York` on 2026-03-08 clocks jump from 01:59:59 EST to 03:00 EDT, so
  02:30 does not exist. `30 2 * * *` fires that day once at the **first valid instant after the gap**: 03:00 EDT =
  `2026-03-08T07:00:00Z`. It is not skipped. The next day it fires at 02:30 EDT as usual.
* **Fall back (an overlap).** In `America/New_York` on 2026-11-01 local 01:30 occurs twice, first in EDT and then
  in EST. `30 1 * * *` fires once, at the earlier instant: 01:30 EDT = `2026-11-01T05:30:00Z`. There is no second
  run at 01:30 EST = `2026-11-01T06:30:00Z`. One occurrence per matching local calendar date-time, not one per
  elapsed hour.
* An hourly Cron does not fire twice across the repeated hour and does not fire during the repeated wall-clock
  hour after its earlier occurrence. For a rule that must keep firing through the repeated hour, use `Every`.
* If two matching local wall times resolve to the same instant (the gap can do that), they produce the same
  deterministic occurrence id and coalesce to one run.

The pure functions `Cron.firstAfter(now)`, `Cron.nextAfter(after)` and `Cron.occurrences(from, through)` implement
the policy; they read neither the host zone nor the system clock. The test vectors above are in the testkit suite.
See [DESIGN.md](../DESIGN.md#cron-is-wall-clock-time-every-is-elapsed-time) for the reasoning.

## Missed occurrences and the grace window

Polling always arrives a little late, so "before now" cannot mean "missed". On each advance the store computes
every occurrence from `nextAt` through server now and splits them with the grace (default one minute, configured
on the Runner as `missedGrace`):

* **current**: an occurrence in `(now - grace, now]`; inserted under every policy, because a poll a second late is
  a normal run;
* **missed**: an occurrence `<= now - grace`.

| Policy | Current occurrences | Missed occurrences |
| --- | --- | --- |
| `Missed.Skip` | all inserted | none; the old missed occurrences are forgotten |
| `Missed.Once` (default) | all inserted | one run for the latest missed occurrence, if there is one |
| `Missed.All` | all inserted | one run for every missed occurrence, each with its own deterministic id and `runAt = now` |

All selected occurrences become ordinary pending runs. `nextAt` becomes the first occurrence strictly after
now. A brand-new schedule never counts anything before its creation as missed. A schedule created with
`nextAt = Monday 09:00` and first advanced on Wednesday 10:00 has missed Monday, Tuesday and Wednesday 09:00 —
three occurrences: `Skip` creates none, `Once` creates one for Wednesday, `All` creates all three. If the same
schedule is advanced on Wednesday 09:00:30 instead, Wednesday is current (inside the grace) and runs under every
policy, while Monday and Tuesday are missed: `Skip` runs one, `Once` two, `All` three. The grace is recorded with
the schedule's in-flight window so a crash-replay selects the same occurrences.

`Missed.Once` is the default because it best matches "the service was down overnight: run the digest once now,
not seven times and not zero times". `All` is for jobs that must observe every occurrence; they are all ready
immediately and no order is promised. `Skip` is for periodic heartbeats where a late one is useless.

## Occurrence ids

A scheduled occurrence gets the deterministic id

```
sched:<scheduleId>:<scheduledInstant.toEpochMilli>
```

For example `sched:weekly-digest:1798765200000` or `sched:digest:1798765200000`. Two copies computing the same
occurrence compute the same string; an insert by the second is a duplicate-key no-op. There is no leader and no
scheduler lock. `_id` is also a normal `RunId`, so a handler uses it as the idempotency key.

## Advancing without a leader

The schedule definition document holds `nextAt` and an optional `pendingWindow(from, through, grace)`. Advancing
is a crash-recoverable sequence over single-document writes:

1. Read definitions whose errand name is in the Runner's handled names and which are due (`nextAt <= serverNow`)
   or have a `pendingWindow`.
2. Claim the window with a compare-and-set: if `pendingWindow` is absent set it to
   `Window(from = nextAt, through = serverNow, grace = missedGrace)`; only one copy wins for a given `from`.
3. Compute the selected occurrences with `ScheduleMath.advance`. For each, upsert a run document with the
   deterministic id, `state = pending`, `runAt = serverNow`, `createdAt = serverNow`, and the schedule's retry
   snapshot. The upsert is `$setOnInsert`, so replaying is idempotent.
4. Finalise: compare-and-set the same `pendingWindow` to set `nextAt` to the first occurrence after `through` and
   unset the window.

If the process dies after step 2, the next tick sees the saved window, repeats step 3 with the same ids and
finishes step 4. A crash during step 3 is handled the same way. Every step is a single-document atomic write and
works on a standalone MongoDB, which is why the protocol does not rely on a transaction or a change stream. The
schedule collection is tiny; it has an index on `nextAt`.

`Runner` calls `advanceSchedules(handledNames, missedGrace)` at most once per `pollEvery`, so a due occurrence is
queued within about `pollEvery`, as it is when the Runner is idle. Calling it more often is safe: the
first copy through the window performs the work and the others find no due definition or lose the
compare-and-set. See [Runner](runner.md#what-the-loop-does).

## Several copies and startup

Every copy can call `errands.scheduleUnitAuto(...)` at startup with the same definition; the definition upsert keeps the
existing `nextAt` and `pendingWindow` when errand, rule and missed policy match. The same document can be advanced
by any copy; deterministic ids make duplicate inserts harmless. A definition whose errand name no copy handles is
frozen (the schedule tick is filtered to handled names) rather than auto-deleted; `unschedule(id)` removes it
explicitly. Cancelling a scheduled run only cancels that occurrence, not the schedule.

When rolling out a changed schedule rule, expect the cursor to reset from now for the new rule; already created
runs stay. Changing an errand's payload schema should use a new errand name as usual.

## Caveats

* The occurrence replay above relies on the deterministic occurrence document still being present. A terminal run
  is deleted by TTL after `retention` (seven days by default, or the errand's `withRetention`, which a schedule
  copies to each of its runs). If a process claims a `pendingWindow`, inserts its
  occurrences and is gone for longer than retention before another copy finalises the window, replayed
  `$setOnInsert` could insert an occurrence document that TTL already deleted. Normally the window is finalised on
  the very next tick, so this requires a crash that leaves a window stale beyond the whole retention. It is a
  documented limitation; at-least-once already means an occurrence may be observed more than once.
* A definition whose rule this version cannot read, because another version stored it or somebody edited it, is skipped.
  The Runner reports it as `PollFailed` with `UnreadableSchedules`, and advances the others.
* `advanceSchedules` returns the number of schedule definitions processed, not the number of runs created.
* A schedule is not a rate limiter. Two schedules may target the same errand; both occurrences run.
* A schedule with an impossible rule (for example `0 0 30 2 *`) has no occurrence; `schedule` rejects it with
  `IllegalArgumentException`.
