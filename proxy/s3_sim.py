"""Endpoints added on top of moto's S3 server:
  GET  /__stats   -> JSON counters
  POST /__reset   -> zero the counters
  POST /__config?get_ms=..&put_ms=..&other_ms=..&mbps=..  -> change delays at runtime
  GET  /__trace[?clear=1]  -> JSON list of requests: [start_ms, end_ms, op, key, bytes]; clear=1 empties it
  POST /__mark?label=..  -> add a phase marker to the trace

mbps: per-request GET bandwidth in MB/s (0 = unlimited).
"""
import argparse
import json
import threading
import time
from urllib.parse import parse_qs

from moto.moto_server.werkzeug_app import create_backend_app
from moto.s3.models import FakeKey
from werkzeug.serving import WSGIRequestHandler, run_simple

LOCK = threading.Lock()
STATS = {}
TRACE = []
T0 = time.monotonic()
DELAY = {"get_ms": 0.0, "put_ms": 0.0, "other_ms": 0.0, "mbps": 0.0}


def _reset():
    with LOCK:
        STATS.clear()
        STATS.update({"GET": 0, "PUT": 0, "HEAD": 0, "LIST": 0, "DELETE": 0, "POST": 0, "get_bytes": 0})


def _cache_values():
    """moto copies a whole object out of a temp file on every GET, ranged or not, so a 4 KB
    read of a 26 MB file costs milliseconds of CPU and concurrent GETs queue behind each
    other. Keep each object's bytes in memory instead; a ranged GET then copies only its range."""
    read, write = FakeKey.value.fget, FakeKey.value.fset

    def get(self):
        if self.__dict__.get("_sim_value") is None:
            self._sim_value = read(self)
        return self._sim_value

    def set(self, v):
        self._sim_value = None
        write(self, v)

    FakeKey.value = property(get, set)


def _ms():
    return (time.monotonic() - T0) * 1000.0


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
        if path == "/__trace":
            with LOCK:
                body = json.dumps(TRACE).encode()
                if "clear=1" in environ.get("QUERY_STRING", ""):
                    TRACE.clear()
            start_response("200 OK", [("Content-Type", "application/json")])
            return [body]
        if path == "/__mark":
            label = parse_qs(environ.get("QUERY_STRING", "")).get("label", [""])[0]
            now = _ms()
            with LOCK:
                TRACE.append([now, now, "MARK", label, 0])
            start_response("200 OK", [("Content-Type", "text/plain")])
            return [b"ok"]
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
        start = _ms()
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
        if DELAY["mbps"] and op == "GET":
            time.sleep(size[0] / (DELAY["mbps"] * 1e6))
        with LOCK:
            TRACE.append([start, _ms(), op, path, size[0]])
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
    # Only S3, built once: moto's per-request service dispatch costs CPU under a lock, which
    # serialises concurrent requests and makes wide fan-out look slower than S3 would.
    app = create_backend_app("s3")
    run_simple("127.0.0.1", a.port, Middleware(app), threaded=True, use_reloader=False, request_handler=QuietHandler)


class QuietHandler(WSGIRequestHandler):
    # Keep-alive, as S3 clients expect; HTTP/1.0 costs a connection and a thread per request.
    protocol_version = "HTTP/1.1"

    def log_request(self, *args, **kwargs):
        pass


if __name__ == "__main__":
    main()
