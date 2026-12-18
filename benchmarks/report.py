"""Turns a results directory of run-linux.sh into the tables and charts of BENCHMARKS.md.

python3 benchmarks/report.py target/jmh-<date>                                   # print every table
python3 benchmarks/report.py target/jmh-<date> --write BENCHMARKS.md README.md   # fill the report markers, draw the charts

A document keeps each table between <!-- report:<name> --> and <!-- /report -->. --write replaces what is between them.
"""

import json
import re
import sys
from html import escape
from pathlib import Path

charts = Path(__file__).parent / "charts"

SCHEMES = {
    "light": dict(text="#11151a", muted="#56606c", line="#aab4bf", accent="#576a1b", other="#8a96a3"),
    "dark": dict(text="#f1f3f5", muted="#959fab", line="#3f4a57", accent="#b7d653", other="#667382"),
}
NO_BREAK = " "
NS = {"ns/op": 1, "us/op": 1e3, "ms/op": 1e6, "s/op": 1e9}
RUNS = 1000
QUEUES = [("floor", "Plain driver"), ("errand4s-cats", "**errand4s**"), ("jobrunr", "JobRunr")]
RUNTIMES = [("errand4s-cats", "cats-effect"), ("errand4s-zio", "ZIO"), ("errand4s-rapid", "rapid"), ("errand4s-kyo", "Kyo")]
ENQUEUES = [
    ("Enqueue", "enqueueOne", "Enqueue one job"),
    ("Enqueue", "enqueueHundred", "Enqueue 100 jobs"),
    ("Enqueue", "enqueueExisting", "Enqueue a key that is already queued"),
    ("Transaction", "enqueueInTransaction", "Enqueue with one insert in a transaction"),
]
MISSING = "—"


def load(results, suite):
    path = results / f"{suite}.json"
    if not path.exists():
        return None
    found = {}
    for row in json.loads(path.read_text()):
        metric = row["primaryMetric"]
        unit = NS[metric["scoreUnit"]]
        gc = row.get("secondaryMetrics", {}).get("gc.alloc.rate.norm")
        method = row["benchmark"].rsplit(".", 1)[1]
        params = tuple(sorted(row.get("params", {}).items()))
        found[(method, params)] = dict(
            time=metric["score"] * unit,
            error=metric["scoreError"] * unit if metric["scoreError"] == metric["scoreError"] else 0.0,
            percentiles={float(k): v * unit for k, v in metric.get("scorePercentiles", {}).items()},
            memory=gc["score"] if gc else None,
        )
    return found


def pick(found, method, **params):
    if found is None:
        return None
    return found.get((method, tuple(sorted((k, str(v)) for k, v in params.items()))))


def digits(value):
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def scaled(values, steps):
    present = [value for value in values if value is not None]
    if not present:
        return [MISSING for _ in values]
    size, unit = next((step for step in steps if max(present) >= step[0]), steps[-1])
    return [MISSING if value is None else f"{digits(value / size)} {unit}" for value in values]


def times(values):
    return scaled(values, [(1e9, "s"), (1e6, "ms"), (1e3, "µs"), (1, "ns")])


def duration(value):
    return times([value])[0]


def millis(values):
    return [MISSING if value is None else f"{value / 1e6:.2f} ms" if value < 1e7 else f"{value / 1e6:.1f} ms" for value in values]


def sizes(values):
    return scaled(values, [(1 << 20, "MB"), (1 << 10, "KB"), (1, "B")])


def rate(value):
    return MISSING if value is None else f"{RUNS / (value / 1e9):,.0f}"


def field(result, name):
    return None if result is None else result[name]


def table(corner, columns, rows):
    lines = [f"| {corner} | {' | '.join(columns)} |", f"| --- |{' ---: |' * len(columns)}"]
    for name, cells in rows:
        lines.append(f"| {name} | {' | '.join(cell.replace(' ', NO_BREAK) for cell in cells)} |")
    return "\n".join(lines) + "\n"


def chart(name, title, description, panels):
    width, left, right, bar, step = 480, 176, 72, 18, 30
    for scheme, ink in SCHEMES.items():
        y, body = 26, []
        for heading, rows, shown in panels:
            body.append(f'<text x="0" y="{y}" font-size="15" font-weight="600" fill="{ink["text"]}">{escape(heading)}</text>')
            top = y + 14
            longest = max(value for _, value in rows)
            for i, (label, value) in enumerate(rows):
                row = top + i * step
                ours = label.startswith("errand4s")
                length = max(4, value / longest * (width - left - right))
                weight = ' font-weight="600"' if ours else ""
                body.append(f'<text x="{left - 12}" y="{row + 14}" text-anchor="end" font-size="15"{weight} fill="{ink["text"]}">{escape(label)}</text>')
                body.append(
                    f'<path d="M{left} {row}h{length - 4:.1f}a4 4 0 0 1 4 4v{bar - 8}a4 4 0 0 1 -4 4H{left}z" fill="{ink["accent" if ours else "other"]}"/>'
                )
                body.append(f'<text x="{left + length + 8:.1f}" y="{row + 14}" font-size="15"{weight} fill="{ink["text"]}">{escape(shown[i])}</text>')
            bottom = top + len(rows) * step - (step - bar)
            body.append(f'<path d="M{left} {top - 4}V{bottom + 4}" stroke="{ink["line"]}"/>')
            y = bottom + 46
        height = y - 34
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" '
            f"font-family=\"'IBM Plex Sans', 'Segoe UI', Helvetica, Arial, sans-serif\">\n"
            f"<title>{escape(title)}</title>\n<desc>{escape(description)}</desc>\n" + "\n".join(body) + "\n</svg>\n"
        )
        charts.mkdir(exist_ok=True)
        (charts / f"{name}-{scheme}.svg").write_text(svg, encoding="utf8", newline="\n")


def plain(label):
    return label.replace("*", "")


def build(results, draw):
    suites = {name: load(results, name) for name in ("PayloadCodec", "Enqueue", "Transaction", "Pickup", "Drain", "TwoErrands")}
    blocks = {}

    def enqueue_rows(stacks, measure, shown):
        rows = []
        for suite, method, title in ENQUEUES:
            values = [field(pick(suites[suite], method, stack=stack), measure) for stack, _ in stacks]
            rows.append((title, shown(values)))
        return rows

    def drain_rows(suite, stacks, key):
        columns = []
        for slots in (1, 8):
            values = [field(pick(suites[suite], "runThousand", **{key: value, "slots": slots}), "time") for value, _ in stacks]
            columns += [times(values), [rate(value) for value in values]]
        return [(label, [column[i] for column in columns]) for i, (_, label) in enumerate(stacks)]

    drain_columns = ["1 slot", "Runs per second", "8 slots", "Runs per second"]

    if suites["Enqueue"] is not None:
        blocks["enqueue-time"] = table("Operation", [label for _, label in QUEUES], enqueue_rows(QUEUES, "time", millis))
        blocks["enqueue-memory"] = table("Operation", [label for _, label in QUEUES], enqueue_rows(QUEUES, "memory", sizes))
        blocks["runtimes-time"] = table("Operation", [label for _, label in RUNTIMES], enqueue_rows(RUNTIMES, "time", millis))
        blocks["runtimes-memory"] = table("Operation", [label for _, label in RUNTIMES], enqueue_rows(RUNTIMES, "memory", sizes))

    if suites["Drain"] is not None:
        blocks["drain"] = table("Queue", drain_columns, drain_rows("Drain", QUEUES, "stack"))
        blocks["runtimes-drain"] = table("Runtime", drain_columns, drain_rows("Drain", RUNTIMES, "stack"))

    if suites["Enqueue"] is not None and suites["Drain"] is not None:
        stores = [("errand4s-cats", "MongoDB"), ("errand4s-memory", "In memory")]
        rows = []
        for suite, method, title in ENQUEUES[:3]:
            cells = []
            for stack, _ in stores:
                result = pick(suites[suite], method, stack=stack)
                cells += [*times([field(result, "time")]), *sizes([field(result, "memory")])]
            rows.append((title, cells))
        for slots in (1, 8):
            cells = []
            for stack, _ in stores:
                cells += [*times([field(pick(suites["Drain"], "runThousand", stack=stack, slots=slots), "time")]), MISSING]
            rows.append((f"Run 1,000 jobs, {slots} slot{'s' if slots > 1 else ''}", cells))
        blocks["stores"] = table("Operation", ["MongoDB: time", "MongoDB: memory", "In memory: time", "In memory: memory"], rows)

    if suites["Pickup"] is not None:
        pickups = [
            ("errand4s-same-process", "**errand4s**, enqueued in the same process"),
            ("errand4s-other-process", "**errand4s**, enqueued by another process"),
            ("jobrunr", "JobRunr"),
        ]
        rows = []
        for stack, label in pickups:
            result = pick(suites["Pickup"], "enqueueToStart", stack=stack)
            spread = field(result, "percentiles") or {}
            rows.append((label, times([field(result, "time"), spread.get(50.0), spread.get(90.0), spread.get(100.0)])))
        blocks["pickup"] = table("Queue", ["Mean", "Median", "90th percentile", "Slowest"], rows)

    if suites["TwoErrands"] is not None:
        neighbours = [("one", "One errand"), ("two", "Beside an idle errand")]
        blocks["two-errands"] = table("Runner", drain_columns, drain_rows("TwoErrands", neighbours, "errands"))

    if suites["PayloadCodec"] is not None:
        codecs = [("handWritten", "Hand-written code"), ("wire", "**WireCodec**"), ("medeia", "medeia")]
        rows = []
        for codec, label in codecs:
            cells = []
            for way in ("Encode", "Decode"):
                result = pick(suites["PayloadCodec"], codec + way)
                cells += [*times([field(result, "time")]), *sizes([field(result, "memory")])]
            rows.append((label, cells))
        blocks["codecs"] = table("Codec", ["Write: time", "Write: memory", "Read: time", "Read: memory"], rows)

    if suites["Enqueue"] is not None and suites["Drain"] is not None and suites["Pickup"] is not None:
        one = [field(pick(suites["Enqueue"], "enqueueOne", stack=stack), "time") for stack, _ in QUEUES]
        eight = [field(pick(suites["Drain"], "runThousand", stack=stack, slots=8), "time") for stack, _ in QUEUES]
        median = lambda stack: (field(pick(suites["Pickup"], "enqueueToStart", stack=stack), "percentiles") or {}).get(50.0)
        rows = [
            ("Enqueue one job", times(one)),
            ("Run 1,000 jobs, 8 slots", times(eight)),
            ("From enqueue to the handler, median", [MISSING, *times([median("errand4s-same-process"), median("jobrunr")])]),
        ]
        blocks["headline"] = table("On MongoDB", [label for _, label in QUEUES], rows)

    if draw and suites["Drain"] is not None:
        panels = []
        for slots in (1, 8):
            values = [(plain(label), field(pick(suites["Drain"], "runThousand", stack=stack, slots=slots), "time")) for stack, label in QUEUES]
            panels.append((f"Run 1,000 jobs with {slots} slot{'s' if slots > 1 else ''}", values, times([value for _, value in values])))
        chart("drain", "Running 1,000 empty jobs on MongoDB", "Time for a plain driver loop, errand4s and JobRunr. Shorter bars are better.", panels)

    if draw and suites["Enqueue"] is not None:
        panels = []
        for method, heading in (("enqueueOne", "Enqueue one job"), ("enqueueHundred", "Enqueue 100 jobs")):
            values = [(plain(label), field(pick(suites["Enqueue"], method, stack=stack), "time")) for stack, label in QUEUES]
            panels.append((heading, values, times([value for _, value in values])))
        chart("enqueue", "Enqueueing jobs on MongoDB", "Time for a plain driver, errand4s and JobRunr. Shorter bars are better.", panels)

    return blocks


def appendix(results):
    lines = []
    for path in sorted(results.glob("*.json")):
        if path.stem == "smoke":
            continue
        rows = []
        for (method, params), r in load(results, path.stem).items():
            name = " ".join([method, *(value for _, value in params)])
            rows.append((f"`{name}`", [duration(r["time"]), duration(r["error"]), sizes([r["memory"]])[0]]))
        lines.append(f"{path.stem}\n\n" + table("Benchmark", ["Time", "± 99.9%", "Memory"], rows))
    return "\n".join(lines)


MARKER = re.compile(r"(<!-- report:([a-z-]+) -->\n)(.*?)(<!-- /report -->)", re.S)


def write(path, blocks):
    raw = path.read_bytes().decode("utf8")
    newline = "\r\n" if "\r\n" in raw else "\n"
    text = raw.replace("\r\n", "\n")
    unknown = sorted({name for _, name, _, _ in MARKER.findall(text)} - set(blocks))
    for name in unknown:
        print(f"{path}: no results for <!-- report:{name} -->, left as it was", file=sys.stderr)

    def replace(match):
        name = match.group(2)
        if name not in blocks:
            return match.group(0)
        return f"{match.group(1)}\n{blocks[name]}\n{match.group(4)}"

    path.write_bytes(MARKER.sub(replace, text).replace("\n", newline).encode("utf8"))


def main(argv):
    if len(argv) < 2 or (len(argv) > 2 and argv[2] != "--write"):
        raise SystemExit(__doc__)
    results = Path(argv[1])
    targets = [Path(name) for name in argv[3:]]
    blocks = build(results, draw=bool(targets))
    if targets:
        for target in targets:
            write(target, blocks)
    else:
        for name, text in blocks.items():
            print(f"<!-- report:{name} -->\n\n{text}")
        print(appendix(results))


if __name__ == "__main__":
    main(sys.argv)
