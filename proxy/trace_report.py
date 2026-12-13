"""Summarise the simulator's request trace, one row per phase between markers.

  python proxy/trace_report.py http://127.0.0.1:9000        # fetch /__trace
  python proxy/trace_report.py trace.json --requests        # also list every request

"rounds" is the longest chain of requests where each starts after the previous one ended:
the number of round trips on the critical path. With 20 ms per request, a phase can't be
faster than about rounds x 20 ms, however many requests run beside them.

"ideal ms" is the same critical path with each request taking only its configured latency
plus bytes at the configured bandwidth. The simulator spends a few ms of Python CPU per
request, so when many requests run at once they queue; wall minus ideal is that queueing,
which real S3 would not add.
"""
import argparse
import json
import sys
import urllib.request
from collections import Counter


def load(src):
    """Returns (trace, simulator config)."""
    if src.startswith("http"):
        base = src.rstrip("/")
        with urllib.request.urlopen(base + "/__trace") as r:
            trace = json.load(r)
        with urllib.request.urlopen(base + "/__config") as r:
            return trace, json.load(r)
    with open(src) as f:
        saved = json.load(f)
    return (saved["trace"], saved["config"]) if isinstance(saved, dict) else (saved, {})


def phases(trace):
    name, reqs = "start", []
    for row in sorted(trace, key=lambda r: r[0]):
        if row[2] == "MARK":
            if reqs or name != "start":
                yield name, reqs
            name, reqs = row[3], []
        else:
            reqs.append(row)
    yield name, reqs


def critical_path(reqs, cost):
    """Longest chain of requests that ran one after another, each weighted by cost(request)."""
    reqs = sorted(reqs, key=lambda r: r[1])
    best = []
    for i, r in enumerate(reqs):
        best.append(cost(r) + max((best[j] for j in range(i) if reqs[j][1] <= r[0]), default=0))
    return max(best, default=0)


def ideal_ms(cfg):
    def cost(r):
        op, size = r[2], r[4]
        ms = cfg.get("get_ms", 0) if op in ("GET", "HEAD") else cfg.get("put_ms", 0) if op == "PUT" else cfg.get("other_ms", 0)
        if op == "GET" and cfg.get("mbps"):
            ms += size / (cfg["mbps"] * 1e3)
        return ms

    return cost


def max_in_flight(reqs):
    events = sorted([(r[0], 1) for r in reqs] + [(r[1], -1) for r in reqs], key=lambda e: (e[0], e[1]))
    cur = best = 0
    for _, d in events:
        cur += d
        best = max(best, cur)
    return best


def short(key):
    parts = key.strip("/").split("/")
    return "/".join(parts[-3:]) if len(parts) > 3 else "/".join(parts)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("src", help="simulator URL or a saved trace JSON file")
    p.add_argument("--requests", action="store_true", help="list every request")
    p.add_argument("--save", help="write the raw trace here")
    a = p.parse_args()
    trace, cfg = load(a.src)
    if a.save:
        with open(a.save, "w") as f:
            json.dump({"trace": trace, "config": cfg}, f)
    cost = ideal_ms(cfg)
    print("| Phase | Wall ms | Ideal ms | Requests | Rounds | Max in flight | By op |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for name, reqs in phases(trace):
        if not reqs:
            print(f"| {name} | 0 | 0 | 0 | 0 | 0 | |")
            continue
        wall = max(r[1] for r in reqs) - min(r[0] for r in reqs)
        ideal = critical_path(reqs, cost)
        rounds = critical_path(reqs, lambda r: 1)
        ops = " ".join(f"{k}:{v}" for k, v in sorted(Counter(r[2] for r in reqs).items()))
        print(f"| {name} | {wall:.0f} | {ideal:.0f} | {len(reqs)} | {rounds} | {max_in_flight(reqs)} | {ops} |")
        if a.requests:
            t0 = min(r[0] for r in reqs)
            for s, e, op, key, size in sorted(reqs, key=lambda r: r[0]):
                print(f"    {s - t0:8.1f} {e - s:7.1f} {op:6} {size:>9} {short(key)}", file=sys.stderr)


if __name__ == "__main__":
    main()
