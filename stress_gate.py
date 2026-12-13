"""Exercise the Flask app over loopback with synthetic cards and an isolated database."""
import argparse
import json
import sqlite3
import tempfile
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path

from werkzeug.serving import WSGIRequestHandler, make_server

import campus_gate as gate


class QuietHandler(WSGIRequestHandler):
    def log_request(self, *args, **kwargs):
        pass


def run(path, cards, rounds, workers):
    gate.initialize(path)
    students = [f"TEST-{i}" for i in range(cards)]
    with closing(gate.db(path)) as conn, gate.transaction(conn, True):
        conn.executemany("INSERT INTO students VALUES (?,?)", [(c, c) for c in students])
        conn.executemany("INSERT INTO vehicles VALUES (?,?,?)", [(c+"-V", c, c) for c in students])

    server = make_server("127.0.0.1", 0, gate.create_app(path), threaded=True,
                         request_handler=QuietHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    statuses, errors = Counter(), Counter()
    elapsed = []
    receipts = {}

    def request(tap=None):
        start = time.monotonic()
        with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=20)) as client:
            if tap is None:
                client.request("GET", "/api/state")
            else:
                client.request("POST", "/api/scan", json.dumps(tap), {"Content-Type": "application/json"})
            response = client.getresponse()
            data = json.load(response)
            return response.status, data, time.monotonic() - start

    def check_state(expected):
        code, state, _ = request()
        if code != 200:
            raise RuntimeError(f"State unavailable: {code}")
        for kind in ("student", "vehicle"):
            if sorted(x["label"] for x in state["inside"] if x["kind"] == kind) != sorted(expected):
                errors[kind + " occupancy"] += 1
        return state.get("latest_event", 0)

    def batch(taps, expected):
        # Interleave state reads with writers. No snapshot can contain half a paired visit.
        work = []
        for i, tap in enumerate(taps):
            if i % workers == 0:
                work.append(None)
            work.append(tap)
        observed = Counter()
        for tap, (code, data, seconds) in zip(work, pool.map(request, work)):
            if tap is None:
                if code != 200 or any(n != 2 for n in Counter(x["label"] for x in data["inside"]).values()):
                    errors["inconsistent read"] += 1
                continue
            elapsed.append(seconds)
            observed[code] += 1
            if code in (200, 201):
                key = tap["request_id"]
                if receipts.setdefault(key, data["event"]) != data["event"]:
                    errors["mismatched receipt"] += 1
        statuses.update(observed)
        if observed != expected:
            errors[f"expected {expected}, got {dict(observed)}"] += 1

    started = time.monotonic()
    try:
        with ThreadPoolExecutor(workers) as pool:
            cursor = check_state([])
            for _ in range(rounds):
                for direction in ("in", "out"):
                    taps = [dict(station=("north-" if i % 2 else "south-") + direction,
                                 card=c, vehicle=c+"-V", request_id=str(uuid.uuid4()), seen_event=cursor)
                            for i, c in enumerate(students)]
                    batch([t for t in taps for _ in range(3)], {201: cards, 200: 2*cards})
                    cursor = check_state(students if direction == "in" else [])
                    if direction == "in":
                        entries = taps
                batch(entries, {200: cards})
                batch([dict(t, request_id=str(uuid.uuid4())) for t in entries], {409: cards})
                check_state([])
                if errors:
                    break
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
    with closing(sqlite3.connect(path)) as conn:
        events = conn.execute("SELECT count(*) FROM events").fetchone()[0]
        closed = conn.execute("SELECT count(*) FROM visits WHERE departure IS NOT NULL").fetchone()[0]
        if events != 2*cards*rounds or closed != events or len(set(receipts.values())) != events:
            errors["incorrect event or visit total"] += 1
        if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)] or conn.execute("PRAGMA foreign_key_check").fetchall():
            errors["database integrity"] += 1
    print(json.dumps(dict(workers=workers, cards=cards, rounds=rounds, scans=len(elapsed),
                          seconds=round(time.monotonic()-started, 2), statuses=statuses,
                          p95_ms=round(1000*sorted(elapsed)[int(.95*len(elapsed))], 1),
                          max_ms=round(1000*max(elapsed), 1), events=events, closed_visits=closed,
                          errors=errors), indent=2))
    return int(bool(errors))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--cards", type=int, default=100)
    parser.add_argument("--rounds", type=int, default=2)
    args = parser.parse_args()
    if min(args.workers, args.cards, args.rounds) < 1:
        parser.error("All counts must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        raise SystemExit(run(Path(tmp)/"stress.sqlite3", args.cards, args.rounds, args.workers))
