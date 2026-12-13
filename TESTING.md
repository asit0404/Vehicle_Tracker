# Gate reliability checks

Use Python 3.10 or newer in a virtual environment. All of these commands use
temporary databases and fictional cards. The stress test starts its own Flask
server on an ephemeral loopback port.

```sh
python -m pip install -r requirements.txt
python -m unittest -v test_flask_routes
python run_challenges.py
python stress_gate.py --workers 128 --cards 500 --rounds 3
```

The challenge runner includes the six built-in tests. It deliberately holds a
write lock past the timeout and checks that the same tap succeeds after release.
See the new `runs/<timestamp>/summary.json` and `checks.csv` for results.
The original PDF and `evidence/` files describe the earlier version.

## Retry rules for readers

1. Read `latest_event` from `GET /api/state` before a crossing. A fresh database
   returns zero. When the reader captures a tap, save this value as `seen_event`
   together with a new UUID and the scan fields.
2. POST the saved object to `/api/scan` as JSON. Omit `vehicle` or send `null`
   when walking. An empty tag is invalid.
3. After an interrupted connection or a 503, retry the **unchanged** object.
   A 201 records the crossing. A 200 returns its original event number.
   A 404 or 409 is a final rejection for that UUID. Check the current state
   before capturing a new physical tap.

For example, a first entry might send the following body.

```json
{
  "station": "north-in",
  "card": "DEMO-101",
  "vehicle": "BIKE-101",
  "request_id": "a8358c76-9509-40d6-bad0-9732e9653d68",
  "seen_event": 0
}
```

If a newer crossing exists for this card, a delayed copy with a different UUID
and the old `seen_event` returns 409. Other cards can keep moving. Readers that
omit `seen_event` remain compatible, but a new UUID alone cannot identify an
old tap. The dashboard includes this field automatically and keeps an
unconfirmed tap across reloads in the same tab when session storage is available.

## Interpreting the stress run

Each round sends eight POSTs per card. It sends each entry and exit three times,
then retries the entry with its original UUID and with a new UUID. The run also
reads occupancy while scans are in flight and checks receipts, final visit counts,
SQLite integrity and foreign keys. The command exits unsuccessfully on a mismatch.

In a local Windows run with Python 3.12 and SQLite 3.42, the command above
completed 12,000 scans in 95 seconds. It produced 3,000 new crossings, 7,500
replayed receipts and 1,500 expected stale-tap conflicts. All 3,000 student and
vehicle visits closed. No requests timed out. The 95th percentile response
time was 1.44 seconds. These timings depend on hardware and storage.

Keep the demo on localhost. These checks simulate reader traffic and process
interruptions. Physical reader behavior still needs an on-site test.
