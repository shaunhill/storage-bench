"""Run the same measurements with two or more storage-bench binaries, alternating, and print
one table: median and range per row, plus requests per op.

  python proxy/compare.py --bin before=./old --bin after=./new --reps 5 --out compare.jsonl

Each case is (label, backend, op, warm). A case can name a different backend per binary as
`before-backend|after-backend`. Data must already be loaded (`storage-bench load`).
Commit cases run `storage-bench epochs` and report the median write ms per epoch.
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

READS = [
    # label, backend, op, warm
    ("paimon-parquet lookup:1", "paimon-parquet", "lookup:1", 5),
    ("paimon-parquet lookup:100", "paimon-parquet", "lookup:100", 0),
    ("paimon-orc lookup:100", "paimon-orc", "lookup:100", 0),
    ("parquet-segments lookup:100", "parquet-segments|parquet-segments-cached", "lookup:100", 5),
    ("slatedb lookup:1", "slatedb", "lookup:1", 5),
    ("slatedb range:1000", "slatedb", "range:1000", 0),
    ("slatedb scan", "slatedb", "scan", 0),
]

# Which numbers each read case reports: (row suffix, field in the measurement).
FIELDS = {
    0: [("open + read, cold", "total_ms"), ("open only, cold", "open_ms")],
    5: [("open + read, cold", "total_ms"), ("open only, cold", "open_ms"), ("read again, same keys, warm", "repeat_ms")],
}


def backend_for(spec, i):
    parts = spec.split("|")
    return parts[min(i, len(parts) - 1)]


def once(binary, backend, op, warm, rows):
    cmd = [binary, "once", "--backend", backend, "--op", op, "--rows", str(rows), "--warm", str(warm)]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
    if out.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed: {out.stderr[-2000:]}")
    return json.loads(out.stdout.strip().splitlines()[-1])


def epochs(binary, backend, n, rows):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "e.jsonl")
        cmd = [binary, "epochs", "--backends", backend, "--epochs", str(n), "--rows", str(rows), "--ops", "lookup:1",
               "--reps", "1", "--prefix", "compare-epochs", "--out", path]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
        if out.returncode != 0:
            raise RuntimeError(f"{' '.join(cmd)} failed: {out.stderr[-2000:]}")
        lines = [json.loads(line) for line in open(path)]
    per_epoch = [m for m in lines if "epoch" in m and "ms" in m]
    return {"write_ms": statistics.median(m["ms"] for m in per_epoch),
            "requests": {k: statistics.mean((m.get("requests") or {}).get(k, 0) for m in per_epoch) for k in ("GET", "PUT", "HEAD", "LIST")}}


def fmt(vals):
    if not vals:
        return "n/a"
    return f"{statistics.median(vals):.0f} ({min(vals):.0f}–{max(vals):.0f})"


def reqs(r):
    if not r:
        return ""
    return " ".join(f"{k[0]}{r.get(k, 0):.0f}" for k in ("GET", "HEAD", "PUT", "LIST") if r.get(k, 0))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bin", action="append", required=True, help="label=path, in column order")
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--rows", type=int, default=200_000)
    p.add_argument("--cases", default="", help="comma-separated labels to run; empty = all, plus commit")
    p.add_argument("--commit-epochs", type=int, default=10)
    p.add_argument("--out", help="append raw results here as JSON lines")
    a = p.parse_args()
    bins = [b.split("=", 1) for b in a.bin]
    wanted = set(filter(None, a.cases.split(",")))
    results = {}  # (row label, bin label) -> [values]
    requests = {}  # (row label, bin label) -> request counts of the last run
    order = []

    def record(row, label, value, req, raw):
        if row not in order:
            order.append(row)
        results.setdefault((row, label), [])
        if value is not None:
            results[(row, label)].append(value)
        requests[(row, label)] = req
        if a.out:
            with open(a.out, "a") as f:
                f.write(json.dumps({"row": row, "bin": label, "value": value, "raw": raw}) + "\n")

    for label_case, spec, op, warm in READS:
        if wanted and label_case not in wanted:
            continue
        for rep in range(a.reps):
            for i, (label, binary) in enumerate(bins):
                backend = backend_for(spec, i)
                m = once(binary, backend, op, warm, a.rows)
                for suffix, field in FIELDS[warm]:
                    req = m.get("repeat_requests") if field == "repeat_ms" else m.get("requests")
                    record(f"{label_case} · {suffix}", label, m.get(field), reqs(req), m)
                print(f"{label_case} rep {rep} {label} ({backend}): total {m['total_ms']:.0f} ms", file=sys.stderr)
    if not wanted or "commit" in wanted:
        for rep in range(a.reps):
            for label, binary in bins:
                m = epochs(binary, "paimon-parquet", a.commit_epochs, a.rows)
                record(f"paimon-parquet commit · one epoch's write, median of {a.commit_epochs}", label, m["write_ms"], reqs(m["requests"]), m)
                print(f"commit rep {rep} {label}: {m['write_ms']:.0f} ms", file=sys.stderr)

    labels = [b[0] for b in bins]
    print("| Row (when measured) | " + " | ".join(f"{l} ms, median (range)" for l in labels) + " | " + " | ".join(f"{l} requests" for l in labels) + " |")
    print("| --- | " + " | ".join("---" for _ in labels * 2) + " |")
    for row in order:
        cells = [fmt(results.get((row, l), [])) for l in labels] + [requests.get((row, l), "") for l in labels]
        print(f"| {row} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
