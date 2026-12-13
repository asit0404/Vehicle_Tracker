"""HTTP and database recovery tests. Install requirements.txt before running."""
import json
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path

import campus_gate as gate


class FlaskRoutes(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "test.sqlite3"
        gate.initialize(self.path)
        self.client = gate.create_app(self.path).test_client()

    def tap(self, station="north-in", **fields):
        return {"station": station, "card": "DEMO-101", "request_id": str(uuid.uuid4()), **fields}

    def post(self, tap, status):
        result = self.client.post("/api/scan", json=tap)
        self.assertEqual(result.status_code, status, result.data)
        return result.get_json()

    def test_fixed_lane_and_dashboard(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertIn(b'fixed="north-out"', self.client.get("/station/north-out").data)
        self.assertEqual(self.client.get("/station/missing").status_code, 404)

    def test_card_and_vehicle_round_trip(self):
        for station, expected in [("north-in", 2), ("south-out", 0)]:
            tap = dict(station=station, card="DEMO-101", vehicle="BIKE-101", request_id=str(uuid.uuid4()))
            self.assertEqual(self.client.post("/api/scan", json=tap).status_code, 201)
            self.assertEqual(self.client.post("/api/scan", json=tap).status_code, 200)
            self.assertEqual(len(self.client.get("/api/state").json["inside"]), expected)

    def test_http_input_validation(self):
        self.assertEqual(self.client.post("/api/scan", data="text").status_code, 415)
        self.assertEqual(self.client.post("/api/scan", data="{", content_type="application/json").status_code, 400)
        large = self.client.post("/api/scan", data="x"*5000, content_type="application/json")
        self.assertEqual(large.status_code, 413)
        self.assertIn("message", large.get_json())

    def test_malformed_scans_leave_no_events(self):
        raw = json.dumps(self.tap()).encode()
        for body in [b"["*1500 + b"]"*1500, b"\xff", raw[:-1] + b',"card":"DEMO-102"}',
                     raw[:-1] + b',"extra":NaN}']:
            with self.subTest(prefix=body[:12]):
                result = self.client.post("/api/scan", data=body, content_type="application/json")
                self.assertEqual(result.status_code, 400)
        for field in ({"request_id": 10**31}, {"vehicle": ""}, {"vehicle": " "},
                      {"seen_event": -1}, {"seen_event": True}, {"seen_event": 2**64},
                      {"seen_event": None}, {"seen_event": 1.5}):
            with self.subTest(field=field):
                self.post(self.tap(**field), 400)
        self.assertEqual(gate.snapshot(self.path)["recent"], [])

    def test_delayed_scan_cannot_undo_newer_crossings(self):
        original = self.tap(seen_event=0, vehicle="BIKE-101")
        event = self.post(original, 201)["event"]
        self.post(self.tap("south-out", vehicle="BIKE-101", seen_event=event), 201)
        gate.initialize(self.path)
        self.assertEqual(self.post(original, 200)["event"], event)
        self.post(dict(original, request_id=str(uuid.uuid4())), 409)
        state = self.client.get("/api/state").get_json()
        self.assertEqual(state["inside"], [])
        self.assertEqual(state["latest_event"], 2)
        self.post(self.tap(seen_event=99), 409)
        # Another student's entry must not invalidate this student's scan.
        self.post(self.tap(card="DEMO-102", seen_event=2), 201)
        self.post(self.tap(vehicle="BIKE-101", seen_event=2), 201)
        self.post(self.tap("north-out", vehicle="BIKE-101", seen_event=event), 409)
        self.assertEqual(len(gate.snapshot(self.path)["inside"]), 3)

    def test_rejected_id_stays_rejected_when_state_changes(self):
        rejected = self.tap("south-out")
        message = self.post(rejected, 409)
        self.post(self.tap(), 201)
        gate.initialize(self.path)
        self.assertEqual(self.post(rejected, 409), message)
        self.post(dict(rejected, station="north-out"), 409)
        self.assertEqual(len(gate.snapshot(self.path)["inside"]), 1)
        self.post(self.tap("south-out"), 201)

    def test_database_damage_does_not_report_success_or_overwrite_file(self):
        damaged = b"Unreadable database"*50
        self.path.write_bytes(damaged)
        with self.assertLogs(gate.__name__, level="ERROR"):
            self.post(self.tap(), 503)
            self.assertEqual(self.client.get("/api/state").status_code, 503)
        self.assertEqual(self.path.read_bytes(), damaged)

    def test_failed_vehicle_write_rolls_back_student_and_allows_retry(self):
        tap = self.tap(vehicle="BIKE-101")
        with closing(gate.db(self.path)) as conn:
            conn.execute("""CREATE TRIGGER fail_vehicle BEFORE INSERT ON visits
                            WHEN NEW.kind = 'vehicle' BEGIN SELECT RAISE(ABORT, 'write failed'); END""")
            with self.assertLogs(gate.__name__, level="ERROR"):
                self.post(tap, 503)
            for table in ("visits", "events", "rejected_scans"):
                self.assertEqual(conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)
            conn.execute("DROP TRIGGER fail_vehicle")
        self.post(tap, 201)
        self.assertEqual(len(gate.snapshot(self.path)["inside"]), 2)

    def test_process_loss_during_commit_and_before_reply(self):
        tap = self.tap(vehicle="BIKE-101")
        script = """
import json, os, sys, campus_gate as gate
from contextlib import contextmanager
original = gate.transaction
@contextmanager
def interrupted(conn, write=False):
    with original(conn, write):
        yield
        if write and sys.argv[3] == 'before':
            os._exit(33)
gate.transaction = interrupted
gate.scan(sys.argv[1], json.loads(sys.argv[2]))
os._exit(34)
"""
        for phase, code, size in [("before", 33, 0), ("after", 34, 2)]:
            result = subprocess.run([sys.executable, "-c", script, str(self.path), json.dumps(tap), phase],
                                    cwd=Path(__file__).resolve().parent, timeout=20)
            self.assertEqual(result.returncode, code)
            gate.initialize(self.path)
            self.assertEqual(len(gate.snapshot(self.path)["inside"]), size)
        self.assertTrue(self.post(tap, 200)["replayed"])
        self.assertEqual(len(gate.snapshot(self.path)["recent"]), 1)

    def test_offline_server_recovery(self):
        with gate.offline(self.path, port=0) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            tap = json.dumps(self.tap()).encode()
            try:
                with closing(HTTPConnection(*server.server_address, timeout=5)) as client:
                    client.request("POST", "/api/scan", tap, {"Content-Type": "application/json",
                                                              "Content-Length": str(len(tap)+1)})
                    client.sock.shutdown(socket.SHUT_WR)
                    self.assertEqual(client.getresponse().status, 400)
                for body, status in [(b"["*1200+b"]"*1200, 400), (tap, 201), (tap, 200)]:
                    with closing(HTTPConnection(*server.server_address, timeout=5)) as client:
                        client.request("POST", "/api/scan", body, {"Content-Type": "application/json"})
                        response = client.getresponse()
                        self.assertEqual(response.status, status)
                        self.assertIn("message", json.load(response))
            finally:
                server.shutdown()
                thread.join()

