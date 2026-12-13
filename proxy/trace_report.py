"""Summarise the simulator's request trace, one row per phase between markers.

  python proxy/trace_report.py http://127.0.0.1:9000        # fetch /__trace
  python proxy/trace_report.py trace.json --requests        # also list every request

"rounds" is the longest chain of requests where each starts after the previous one ended:
the number of round trips on the critical path. With 20 ms per request, a phase can't be
faster than about rounds x 20 ms, however many requests run beside them.
"""
import argparse
import json
import sys
import urllib.request
from collections import Counter


def load(src):
    if src.startswith("http"):
        with urllib.request.urlopen(src.rstrip("/") + "/__trace") as r:
            return json.load(r)
    with open(src) as f:
        return json.load(f)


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


def rounds(reqs):
    reqs = sorted(reqs, key=lambda r: r[1])
    depth = []
    for i, (s, e, *_) in enumerate(reqs):
        depth.append(1 + max((depth[j] for j in range(i) if reqs[j][1] <= s), default=0))
    return max(depth, default=0)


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
    trace = load(a.src)
    if a.save:
        with open(a.save, "w") as f:
            json.dump(trace, f)
    print("| Phase | Wall ms | Requests | Rounds | Max in flight | Busy ms | By op |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for name, reqs in phases(trace):
        if not reqs:
            print(f"| {name} | 0 | 0 | 0 | 0 | 0 | |")
            continue
        wall = max(r[1] for r in reqs) - min(r[0] for r in reqs)
        busy = sum(r[1] - r[0] for r in reqs)
        ops = " ".join(f"{k}:{v}" for k, v in sorted(Counter(r[2] for r in reqs).items()))
        print(f"| {name} | {wall:.0f} | {len(reqs)} | {rounds(reqs)} | {max_in_flight(reqs)} | {busy:.0f} | {ops} |")
        if a.requests:
            t0 = min(r[0] for r in reqs)
            for s, e, op, key, size in sorted(reqs, key=lambda r: r[0]):
                print(f"    {s - t0:8.1f} {e - s:7.1f} {op:6} {size:>9} {short(key)}", file=sys.stderr)


if __name__ == "__main__":
    main()
