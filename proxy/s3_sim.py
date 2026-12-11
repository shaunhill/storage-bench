"""Local S3 stand-in for storage-bench.

Runs moto's S3 server behind a small WSGI middleware that:
  * counts every request by operation (GET, PUT, HEAD, LIST, DELETE, POST),
    and the bytes returned by GET;
  * adds a fixed delay per request, to mimic S3 round trips.

Endpoints added on top of S3:
  GET  /__stats   -> JSON counters
  POST /__reset   -> zero the counters
  POST /__config?get_ms=..&put_ms=..&other_ms=..&mbps=..  -> change delays at runtime

  mbps: per-request GET bandwidth in MB/s (0 = unlimited); the body is held back
  for size / bandwidth seconds after it is produced.

Usage: python s3_sim.py --port 9000 --get-ms 20 --put-ms 30 --other-ms 20 --mbps 80
"""
import argparse
import json
import threading
import time
from urllib.parse import parse_qs

from moto.moto_server.werkzeug_app import DomainDispatcherApplication, create_backend_app
from werkzeug.serving import run_simple

LOCK = threading.Lock()
STATS = {}
DELAY = {"get_ms": 0.0, "put_ms": 0.0, "other_ms": 0.0, "mbps": 0.0}


def _reset():
    with LOCK:
        STATS.clear()
        STATS.update({"GET": 0, "PUT": 0, "HEAD": 0, "LIST": 0, "DELETE": 0, "POST": 0, "get_bytes": 0})


def _op(environ):
    method = environ["REQUEST_METHOD"]
    path = environ.get("PATH_INFO", "/")
    qs = environ.get("QUERY_STRING", "")
    key_part = path.strip("/").split("/", 1)
    if method == "GET" and (len(key_part) < 2 or key_part[1] == "") or "list-type" in qs:
        return "LIST"
    return method if method in STATS else "POST"


class Middleware:
    def __init__(self, app):
        self.app = app

    def __call__(self, environ, start_response):
        path = environ.get("PATH_INFO", "")
        if path == "/__stats":
            with LOCK:
                body = json.dumps(STATS).encode()
            start_response("200 OK", [("Content-Type", "application/json")])
            return [body]
        if path == "/__reset":
            _reset()
            start_response("200 OK", [("Content-Type", "text/plain")])
            return [b"ok"]
        if path == "/__config":
            q = parse_qs(environ.get("QUERY_STRING", ""))
            for k in DELAY:
                if k in q:
                    DELAY[k] = float(q[k][0])
            start_response("200 OK", [("Content-Type", "application/json")])
            return [json.dumps(DELAY).encode()]

        op = _op(environ)
        delay = DELAY["get_ms"] if op in ("GET", "HEAD") else DELAY["put_ms"] if op == "PUT" else DELAY["other_ms"]
        if delay:
            time.sleep(delay / 1000.0)
        size = [0]

        def sr(status, headers, exc_info=None):
            return start_response(status, headers, exc_info)

        result = self.app(environ, sr)
        out = []
        for chunk in result:
            size[0] += len(chunk)
            out.append(chunk)
        if hasattr(result, "close"):
            result.close()
        # Transfer time at a per-request bandwidth, to mimic one S3 connection.
        if DELAY["mbps"] and op == "GET":
            time.sleep(size[0] / (DELAY["mbps"] * 1e6))
        with LOCK:
            STATS[op] = STATS.get(op, 0) + 1
            if op == "GET":
                STATS["get_bytes"] += size[0]
        return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--get-ms", type=float, default=0)
    p.add_argument("--put-ms", type=float, default=0)
    p.add_argument("--other-ms", type=float, default=0)
    p.add_argument("--mbps", type=float, default=0, help="per-request GET bandwidth, MB/s")
    a = p.parse_args()
    DELAY.update(get_ms=a.get_ms, put_ms=a.put_ms, other_ms=a.other_ms, mbps=a.mbps)
    _reset()
    app = DomainDispatcherApplication(create_backend_app)
    run_simple("127.0.0.1", a.port, Middleware(app), threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
