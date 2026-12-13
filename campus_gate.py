"""Campus Gate Tracker | Python 3.10+
    python -m pip install Flask
    python campus_gate.py
    python campus_gate.py --offline       # standard-library demo server
    python campus_gate.py --self-test
    python campus_gate.py --register CARD_UID "Display name"
    python campus_gate.py --vehicle VEHICLE_TAG "Plate" --owner CARD_UID
Open http://127.0.0.1:5000 . SQLite file: campus_gate.sqlite3 beside this script.
A keyboard-emulating USB reader must output the enrolled UID followed by Enter.
A PC/SC reader requires a separate bridge to POST /api/scan. See --help.
"""
import argparse
import json
import logging
import re
import sqlite3
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from weakref import WeakValueDictionary

DATABASE = Path(__file__).resolve().with_name("campus_gate.sqlite3")
DB_TIMEOUT = 8
_writers = WeakValueDictionary()
_writers_guard = threading.Lock()
STATIONS = {"north-in": ("North gate", "IN"), "north-out": ("North gate", "OUT"),
            "south-in": ("South gate", "IN"), "south-out": ("South gate", "OUT")}
SCHEMA = """
CREATE TABLE IF NOT EXISTS students(card TEXT PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS vehicles(tag TEXT PRIMARY KEY, plate TEXT UNIQUE NOT NULL,
    owner TEXT NOT NULL REFERENCES students(card));
CREATE TABLE IF NOT EXISTS events(
    id INTEGER PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, card TEXT NOT NULL REFERENCES students(card),
    vehicle TEXT REFERENCES vehicles(tag), station TEXT NOT NULL, time TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS card_history ON events(card,id);
CREATE TABLE IF NOT EXISTS rejected_scans(
    request_id TEXT PRIMARY KEY, status INTEGER NOT NULL, message TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS visits(
    id INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('student','vehicle')),
    tag TEXT NOT NULL, arrival INTEGER NOT NULL REFERENCES events(id), departure INTEGER REFERENCES events(id));
CREATE UNIQUE INDEX IF NOT EXISTS open_visit ON visits(kind,tag) WHERE departure IS NULL;
"""


class InvalidScan(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def db(path):
    conn = sqlite3.connect(path, timeout=DB_TIMEOUT, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@contextmanager
def scan_writer(path, conn):
    # Queue local writers instead of making every thread poll SQLite for the same lock.
    # BEGIN IMMEDIATE remains the authority across processes and separate servers.
    with _writers_guard:
        lock = _writers.setdefault(Path(path).absolute(), threading.Lock())
    start = time.monotonic()
    if not lock.acquire(timeout=DB_TIMEOUT):
        raise sqlite3.OperationalError("Scan queue timed out")
    try:
        remaining = max(0, round(1000 * (DB_TIMEOUT - (time.monotonic() - start))))
        conn.execute(f"PRAGMA busy_timeout={remaining}")
        with transaction(conn, True):
            yield
    finally:
        lock.release()


@contextmanager
def transaction(conn, write=False):
    conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
    try:
        yield
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def initialize(path):
    with closing(db(path)) as conn:
        conn.executescript(SCHEMA)
        with transaction(conn, True):
            conn.executemany("INSERT OR IGNORE INTO students VALUES (?,?)",
                             [("DEMO-101","Asha (demo)"),("DEMO-102","Ravi (demo)")])
            conn.execute("INSERT OR IGNORE INTO vehicles VALUES (?,?,?)",
                         ("BIKE-101","DEMO BIKE 01","DEMO-101"))


def tag(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9:_-]{1,64}", value.strip()):
        raise InvalidScan("Enter a card or vehicle ID of 1–64 letters, digits, colons, hyphens or underscores.")
    return value.strip().upper()


def visit(conn, kind, token, direction):
    row = conn.execute("SELECT id FROM visits WHERE kind=? AND tag=? AND departure IS NULL",
                       (kind, token)).fetchone()
    if direction == "IN" and row:
        raise InvalidScan(f"This {kind} already has an open entry.", 409)
    if direction == "OUT" and not row:
        raise InvalidScan(f"This {kind} has no open entry to close.", 409)
    return row["id"] if row else None


def validate_crossing(conn, card, vehicle, direction, seen_event):
    if not conn.execute("SELECT 1 FROM students WHERE card=?", (card,)).fetchone():
        raise InvalidScan("Unknown student card. Enrol it first.", 404)
    if seen_event is not None:
        latest = conn.execute("SELECT COALESCE(MAX(id),0) FROM events").fetchone()[0]
        changed = conn.execute("SELECT 1 FROM events WHERE card=? AND id>? LIMIT 1",
                               (card, seen_event)).fetchone()
        if seen_event > latest or changed:
            raise InvalidScan("Outdated tap. Check the latest crossings and scan again.", 409)
    tokens = [("student", card)]
    if vehicle:
        if not conn.execute("SELECT 1 FROM vehicles WHERE tag=? AND owner=?", (vehicle, card)).fetchone():
            raise InvalidScan("Vehicle tag is unknown or belongs to another student.", 409)
        tokens.append(("vehicle", vehicle))
    return [(kind, token, visit(conn, kind, token, direction)) for kind, token in tokens]


def receipt(conn, key, card, vehicle, station):
    prior = conn.execute("SELECT * FROM events WHERE request_id=?", (key,)).fetchone()
    if prior:
        if (card, vehicle, station) != (prior["card"], prior["vehicle"], prior["station"]):
            raise InvalidScan("This request ID was used for a different tap.", 409)
        return {"message": "Tap already recorded.", "event": prior["id"], "replayed": True}
    rejected = conn.execute("SELECT status,message FROM rejected_scans WHERE request_id=?", (key,)).fetchone()
    if rejected:
        raise InvalidScan(rejected["message"], rejected["status"])


def record_crossing(conn, key, card, vehicle, station, changes):
    gate, direction = STATIONS[station]
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    event = conn.execute("INSERT INTO events(request_id,card,vehicle,station,time) VALUES(?,?,?,?,?)",
                         (key, card, vehicle, station, timestamp)).lastrowid
    for kind, token, open_id in changes:
        if direction == "IN":
            conn.execute("INSERT INTO visits(kind,tag,arrival) VALUES(?,?,?)", (kind, token, event))
        else:
            conn.execute("UPDATE visits SET departure=? WHERE id=?", (event, open_id))
    return {"message": f"{gate} · {'Entry' if direction=='IN' else 'Exit'} recorded.",
            "event": event, "replayed": False}


def scan(path, payload):
    if not isinstance(payload, dict):
        raise InvalidScan("Expected a JSON object.")
    station = payload.get("station")
    if not isinstance(station,str) or station not in STATIONS:
        raise InvalidScan("Unknown gate station.")
    card = tag(payload.get("card"))
    vehicle = tag(payload["vehicle"]) if payload.get("vehicle") is not None else None
    seen = payload.get("seen_event")
    if "seen_event" in payload and (type(seen) is not int or not 0 <= seen <= 2**63-1):
        raise InvalidScan("Use the latest event number from the dashboard.")
    request_id = payload.get("request_id")
    if not isinstance(request_id, str):
        raise InvalidScan("Send a unique UUID request_id per tap.")
    try:
        key = str(uuid.UUID(request_id))
    except ValueError:
        raise InvalidScan("Send a unique UUID request_id per tap.") from None
    with closing(db(path)) as conn:
        # Completed retries need no write lock. Recheck under the lock for racing taps.
        prior = receipt(conn, key, card, vehicle, station)
        if prior:
            return prior
        with scan_writer(path, conn):
            prior = receipt(conn, key, card, vehicle, station)
            if prior:
                return prior
            try:
                changes = validate_crossing(conn, card, vehicle, STATIONS[station][1], seen)
            except InvalidScan as exc:
                # Commit the rejection before raising. Transient database failures are retryable.
                conn.execute("INSERT INTO rejected_scans VALUES (?,?,?)", (key, exc.status, str(exc)))
                rejection = exc
            else:
                return record_crossing(conn, key, card, vehicle, station, changes)
        raise rejection


def snapshot(path):
    with closing(db(path)) as conn, transaction(conn):
        inside = conn.execute("""SELECT v.kind, COALESCE(s.name,c.plate) AS label,
            e.station,e.time FROM visits v JOIN events e ON e.id=v.arrival
            LEFT JOIN students s ON v.kind='student' AND s.card=v.tag
            LEFT JOIN vehicles c ON v.kind='vehicle' AND c.tag=v.tag
            WHERE v.departure IS NULL ORDER BY e.id DESC,v.kind""")
        current = [dict(row) for row in inside]
        recent = conn.execute("""SELECT e.id,s.name,c.plate,e.station,e.time FROM events e
            JOIN students s ON e.card=s.card LEFT JOIN vehicles c ON e.vehicle=c.tag
            ORDER BY e.id DESC LIMIT 40""")
        history = [dict(row) for row in recent]
        return {"inside":current, "recent":history, "latest_event":history[0]["id"] if history else 0}


def unique_fields(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("Duplicate JSON key")
    return data


def invalid_constant(value):
    raise ValueError("Invalid JSON number")


def handle(path, action, body):
    try:
        if action == "state":
            return snapshot(path), 200
        if len(body)>4096:
            raise InvalidScan("Tap payload is too large.",413)
        try:
            data=json.loads(body, object_pairs_hook=unique_fields, parse_constant=invalid_constant)
        except (ValueError, RecursionError):
            raise InvalidScan("Malformed JSON.") from None
        result = scan(path,data)
        return result, 200 if result["replayed"] else 201
    except InvalidScan as exc:
        return {"message":str(exc)},exc.status
    except sqlite3.DatabaseError as exc:
        logging.getLogger(__name__).error("Database failure during %s: %s", action, exc)
        return {"message":"Database unavailable. Check the database before retrying the same tap."},503


def page(station):
    return HTML.replace("__FIXED__",json.dumps(station)).replace("__STATIONS__",json.dumps(STATIONS))


def create_app(path):
    from flask import Flask, Response, abort, jsonify, request
    app=Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"]=4096

    @app.errorhandler(413)
    def too_large(error):
        return jsonify(message="Tap payload is too large."), 413

    @app.get("/")
    def dashboard():
        return Response(page(None),mimetype="text/html")

    @app.get("/station/<station>")
    def lane(station):
        if station not in STATIONS:
            abort(404)
        return Response(page(station),mimetype="text/html")

    @app.get("/api/state")
    def state():
        data,status=handle(path,"state",b"")
        return jsonify(data),status

    @app.post("/api/scan")
    def post_scan():
        if request.mimetype!="application/json":
            return jsonify(message="Use application/json."),415
        data,status=handle(path,"scan",request.get_data())
        return jsonify(data),status
    return app


def offline(path, port=5000):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import urlsplit

    class Handler(BaseHTTPRequestHandler):
        timeout = 12

        def send(self, status, data, mime="application/json"):
            raw=(data if isinstance(data,str) else json.dumps(data)).encode()
            self.send_response(status)
            self.send_header("Content-Type",mime+"; charset=utf-8")
            self.send_header("Content-Length",str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            route=urlsplit(self.path).path
            if route=="/":
                return self.send(200,page(None),"text/html")
            if route.startswith("/station/") and route[9:] in STATIONS:
                return self.send(200,page(route[9:]),"text/html")
            if route=="/api/state":
                data,status=handle(path,"state",b"")
                return self.send(status,data)
            self.send(404,{"message":"Unknown route."})

        def do_POST(self):
            if self.path!="/api/scan":
                return self.send(404,{"message":"Unknown route."})
            if self.headers.get_content_type()!="application/json":
                return self.send(415,{"message":"Use application/json."})
            try:
                size=int(self.headers.get("Content-Length","0"))
            except ValueError:
                return self.send(400,{"message":"Invalid length."})
            if not 0<size<=4096:
                return self.send(413,{"message":"Expected 1–4096 bytes."})
            try:
                body = self.rfile.read(size)
            except TimeoutError:
                return self.send(408, {"message":"Timed out waiting for the tap."})
            if len(body) != size:
                return self.send(400, {"message":"Incomplete tap."})
            data,status=handle(path,"scan",body)
            self.send(status,data)
    return ThreadingHTTPServer(("127.0.0.1",port),Handler)


HTML = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Campus gate tracker</title>
<style>
:root{font:16px 'Segoe UI',Arial,sans-serif;color:#173b36;background:#f6f7f2}*{box-sizing:border-box}body{margin:0}
header{background:#143e39;color:white;padding:30px max(5vw,20px)}header p{color:#cbdfd7;margin:5px 0}h1{font:600 clamp(28px,5vw,45px) Georgia,serif;margin:0}
main{max-width:1150px;margin:auto;padding:24px 18px}.grid{display:grid;grid-template-columns:minmax(270px,1fr) 2fr;gap:18px;align-items:start}
section{background:white;border:1px solid #d5dfd6;border-radius:12px;padding:18px;margin-bottom:16px}h2{margin:0 0 14px;font:600 22px Georgia,serif}
label{display:block;font-size:.89rem;font-weight:600;margin:12px 0 5px}select,input,button{font:inherit;width:100%;padding:10px;border:1px solid #a3b6aa;border-radius:6px}
button{background:#165e50;color:white;border:0;font-weight:600;cursor:pointer;margin-top:12px}button:disabled{opacity:.6}.secondary{background:#ebf3ef;color:#174d41}
.counts{display:flex;gap:12px;flex-wrap:wrap;margin-bottom:16px}.count{flex:1;background:#dfebe1;padding:12px 16px;border-radius:9px}.count strong{font:600 28px Georgia,serif;display:block}
table{border-collapse:collapse;width:100%;font-size:.9rem}th,td{text-align:left;padding:9px 6px;border-bottom:1px solid #e6ece6}th{color:#466359}.scroll{overflow:auto;max-height:370px}
small,p{line-height:1.4}.note{color:#496058}.error{color:#982c22}#msg{min-height:1.4em;font-weight:600}a{color:#215e50}@media(max-width:760px){.grid{grid-template-columns:1fr}}
</style></head><body><header><h1>Campus gate tracker</h1><p id="subtitle">Gate desk and campus register</p></header><main><div class="grid">
<div><section><h2>Record a crossing</h2><form id="form"><label for="station">Reader station</label><select id="station"></select>
<label for="mode">Travel mode</label><select id="mode"><option value="walk">On foot</option><option value="drive">With registered vehicle</option></select>
<label for="card">Student card ID</label><input id="card" maxlength="64" autocomplete="off" required placeholder="Scan or type the card ID">
<div id="vehicleBox" hidden><label for="vehicle">Vehicle tag ID</label><input id="vehicle" maxlength="64" autocomplete="off" placeholder="Scan or type the vehicle tag"></div>
<button id="submit" disabled>Record tap</button></form>
<button type="button" class="secondary" id="discard" hidden>Discard pending tap</button>
<p id="msg" role="status"></p><small id="lane"></small></section>
<section><h2>Try a demo card</h2><p class="note">Load Asha’s card and bike tag. Record an entry, switch to an exit lane, then record the exit.</p><button type="button" class="secondary" id="demo">Load demo IDs</button></section></div>
<div><div class="counts"><div class="count"><strong id="students">–</strong>Students recorded inside</div><div class="count"><strong id="vehicles">–</strong>Vehicles recorded inside</div></div>
<section><h2>Currently inside</h2><div class="scroll"><table><thead><tr><th>Student or vehicle</th><th>Entry gate</th><th>Entered at</th></tr></thead><tbody id="inside"></tbody></table></div></section>
<section><h2>Recent crossings</h2><div class="scroll"><table><thead><tr><th>Student</th><th>Vehicle</th><th>Lane</th><th>Time</th></tr></thead><tbody id="recent"></tbody></table></div></section><small class="note" id="fresh" role="status"></small>
</div></div></main><script>
const fixed=__FIXED__, stations=__STATIONS__, el=id=>document.getElementById(id);
const laneName=id=>stations[id].join(' · ');
for(const id of Object.keys(stations)) el('station').add(new Option(laneName(id),id));
if(fixed){el('station').value=fixed;el('station').disabled=true;el('subtitle').textContent=laneName(fixed);}
function laneLink(){
 const a=document.createElement('a');a.href=fixed?'/':'/station/'+el('station').value;a.textContent=fixed?'Open demo dashboard':'Open fixed reader station';el('lane').replaceChildren(a);
}
laneLink();el('station').onchange=laneLink;
function travel(){const driving=el('mode').value==='drive';el('vehicleBox').hidden=!driving;el('vehicle').required=driving;}
el('mode').onchange=travel;
el('demo').onclick=()=>{el('mode').value='drive';travel();el('card').value='DEMO-101';el('vehicle').value='BIKE-101';el('submit').focus();};
el('card').onkeydown=e=>{if(e.key==='Enter' && el('mode').value==='drive'){e.preventDefault();el('vehicle').focus();el('vehicle').select();}};
function rows(id,items,empty,n){const body=el(id);body.replaceChildren();for(const values of items){
 const row=body.insertRow();for(const value of values)row.insertCell().textContent=value;}
 if(!items.length){const cell=body.insertRow().insertCell();cell.colSpan=n;cell.textContent=empty;}}
function local(t){return new Date(t).toLocaleString();}
const storageKey='gate.pending.v1:'+location.pathname;
let seq=0, applied=0, latest=null, pending=null, sending=false;
function message(text,error=true){
 el('msg').textContent=text;el('msg').className=error?'error':'';
}
function controls(){
 const locked=!!pending;
 for(const id of ['mode','card','vehicle','demo'])el(id).disabled=locked;
 el('station').disabled=locked||!!fixed;
 el('submit').disabled=sending||(!locked && latest===null);
 el('submit').textContent=sending?'Recording…':locked?'Retry same tap':'Record tap';
 el('discard').hidden=!locked||sending;
}
function clearPending(){
 pending=null;
 try{sessionStorage.removeItem(storageKey);}catch{}
}
try{
 const saved=JSON.parse(sessionStorage.getItem(storageKey));
 if(saved && stations[saved.station] && (!fixed||saved.station===fixed)){
  pending=saved;
  el('station').value=saved.station;laneLink();
  el('mode').value=saved.vehicle===null?'walk':'drive';travel();
  el('card').value=saved.card;el('vehicle').value=saved.vehicle||'';
  message('Previous tap unconfirmed. Retry the same tap to check its receipt.');
 }
}catch{}
el('discard').onclick=()=>{
 if(sending||!confirm('Check recent crossings first. Discarding a tap does not undo a recorded crossing. Continue?'))return;
 clearPending();controls();el('card').value='';el('vehicle').value='';el('card').focus();
 message('Pending tap discarded.',false);refresh();
};
async function refresh(){const ticket=++seq;try{
 const resp=await fetch('/api/state',{cache:'no-store',signal:AbortSignal.timeout(12000)});if(!resp.ok)throw Error();
 const data=await resp.json();if(ticket<applied)return;
 applied=ticket;latest=data.latest_event;controls();
 el('students').textContent=data.inside.filter(x=>x.kind==='student').length;el('vehicles').textContent=data.inside.filter(x=>x.kind==='vehicle').length;
 rows('inside',data.inside.map(x=>[x.label,stations[x.station][0],local(x.time)]),'No open visits.',3);
 rows('recent',data.recent.map(x=>[x.name,x.plate||'On foot',laneName(x.station),local(x.time)]),'No crossings recorded yet.',4);
 el('fresh').textContent='Updated '+new Date().toLocaleTimeString()+' · Times shown in your local time zone.';
 }catch{if(ticket>=applied)el('fresh').textContent='Dashboard offline. Displayed counts may be stale.';}}
el('form').onsubmit=async e=>{e.preventDefault();if(el('submit').disabled)return;
 if(!pending){
  pending={station:el('station').value,card:el('card').value.trim(),
           vehicle:el('mode').value==='drive'?el('vehicle').value.trim():null,
           request_id:crypto.randomUUID(),seen_event:latest};
  try{sessionStorage.setItem(storageKey,JSON.stringify(pending));}catch{}
 }
 sending=true;controls();
 try{
  const response=await fetch('/api/scan',{method:'POST',headers:{'Content-Type':'application/json'},
                              body:JSON.stringify(pending),signal:AbortSignal.timeout(12000)});
  const data=await response.json();message(data.message,!response.ok);
  if(response.ok||[400,404,409,413,415].includes(response.status))clearPending();
  if(response.ok){el('card').value='';el('vehicle').value='';}
  await refresh();
 }catch{message('Connection interrupted. Retry the same tap to check its receipt.');}
 finally{sending=false;controls();if(!pending)el('card').focus();}
};
controls();refresh();setInterval(refresh,4000);el('card').focus();
</script></body></html>"""


def run_tests():
    import unittest
    class GateTests(unittest.TestCase):
        def setUp(self):
            tmp = tempfile.TemporaryDirectory()
            self.addCleanup(tmp.cleanup)
            self.path = Path(tmp.name)/"test.sqlite3"
            initialize(self.path)

        def payload(self, station, vehicle=None):
            return dict(request_id=str(uuid.uuid4()),station=station,card="DEMO-101",vehicle=vehicle)

        def send(self, station, vehicle=None):
            return scan(self.path,self.payload(station,vehicle))

        def test_park_walk_and_collect(self):
            self.send("north-in","BIKE-101")
            self.send("south-out")
            self.assertEqual(["vehicle"],[x["kind"] for x in snapshot(self.path)["inside"]])
            self.send("south-in")
            self.send("north-out","BIKE-101")
            self.assertEqual([],snapshot(self.path)["inside"])

        def test_invalid_and_duplicate(self):
            with self.assertRaises(InvalidScan): self.send("south-out")
            self.send("north-in")
            with self.assertRaises(InvalidScan): self.send("north-in")
            with self.assertRaises(InvalidScan): self.send("south-out","BIKE-101")
            self.assertEqual(1,len(snapshot(self.path)["recent"]))

        def test_owned_vehicle_and_known_card(self):
            for card in ["DEMO-102","UNKNOWN"]:
                with self.assertRaises(InvalidScan):
                    scan(self.path,{**self.payload("north-in","BIKE-101"),"card":card})
            self.assertEqual([],snapshot(self.path)["inside"])

        def test_replay_after_exit(self):
            payload=self.payload("north-in")
            event=scan(self.path,payload)
            self.send("south-out")
            self.assertEqual(scan(self.path,payload)["event"],event["event"])
            with self.assertRaises(InvalidScan): scan(self.path,{**payload,"station":"south-in"})
            self.assertEqual(2,len(snapshot(self.path)["recent"]))

        def test_simultaneous_gates(self):
            def attempt(station):
                return handle(self.path,"scan",json.dumps(self.payload(station)).encode())[1]
            with ThreadPoolExecutor(2) as pool:
                self.assertEqual([201,409],sorted(pool.map(attempt,["north-in","south-in"])))
            initialize(self.path)
            self.assertEqual(1,len(snapshot(self.path)["inside"]))

        def test_bad_payload(self):
            for raw in [b"{}",b"[2]",b"broken",b'{"station":{}}']:
                self.assertEqual(handle(self.path,"scan",raw)[1],400)
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(GateTests)
    return unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful()


def main():
    parser=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='Reader payload example: {"request_id":"<new UUID>", "station":"south-out", "card":"DEMO-101", "vehicle":"BIKE-101"}. Omit vehicle for walking. Use fictional IDs for demonstrations.')
    modes=parser.add_mutually_exclusive_group()
    modes.add_argument("--offline",action="store_true",help="Serve the same demo using Python alone")
    modes.add_argument("--self-test",action="store_true",help="Run isolated crossing and database tests")
    modes.add_argument("--register",nargs=2,metavar=("CARD_UID","NAME"))
    modes.add_argument("--vehicle",nargs=2,metavar=("VEHICLE_TAG","PLATE"))
    parser.add_argument("--owner",metavar="CARD_UID",help="Registered student for --vehicle")
    parser.add_argument("--db",type=Path,default=DATABASE,help="SQLite database file")
    args=parser.parse_args()
    if args.self_test:
        return 0 if run_tests() else 1
    if bool(args.owner)!=bool(args.vehicle):
        parser.error("Use --vehicle TAG PLATE and --owner CARD_UID together.")
    try:
        initialize(args.db)
    except sqlite3.DatabaseError as error:
        parser.error(f"Cannot open the gate database: {error}")
    if args.register or args.vehicle:
        try:
            with closing(db(args.db)) as conn,transaction(conn,True):
                uid,label=args.register or args.vehicle
                if not 1<=len(label.strip())<=100: parser.error("Use a label of 1–100 characters.")
                if args.vehicle:
                    conn.execute("INSERT INTO vehicles VALUES (?,?,?)",(tag(uid),label.strip().upper(),tag(args.owner)))
                else:
                    conn.execute("INSERT INTO students VALUES (?,?)",(tag(uid),label.strip()))
        except (sqlite3.DatabaseError,InvalidScan) as error:
            parser.error(f"Registration failed: {error}")
        print("Registration saved.")
        return 0
    if not args.offline:
        try:
            app=create_app(args.db)
        except ModuleNotFoundError as error:
            if error.name!="flask": raise
            print("Flask is unavailable. Starting the built-in demo server. For Flask, run: python -m pip install Flask")
        else:
            app.run(host="127.0.0.1",port=5000,debug=False)
            return 0
    print("Open http://127.0.0.1:5000 in your browser. Press Ctrl+C to stop.",flush=True)
    with offline(args.db) as server:
        try: server.serve_forever()
        except KeyboardInterrupt: pass
    return 0


if __name__=="__main__":
    sys.exit(main())

