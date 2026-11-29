"""Flask HTTP adapter tests. Install requirements.txt before running."""
import tempfile
import unittest
import uuid
from pathlib import Path

import campus_gate as gate


class FlaskRoutes(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name) / "test.sqlite3"
        gate.initialize(path)
        self.client = gate.create_app(path).test_client()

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
        self.assertEqual(self.client.post("/api/scan", data="x"*5000, content_type="application/json").status_code, 413)

