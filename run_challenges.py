"""Repeat the synthetic gate acceptance tests. Run from the project directory."""
import argparse
import csv
import hashlib
import json
import platform
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import campus_gate as gate

ROOT = Path(__file__).resolve().parent


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def tap(station, card="DEMO-101", vehicle=None):
    return dict(station=station, card=card, vehicle=vehicle, request_id=str(uuid.uuid4()))


class Run:
    def __init__(self, path):
        self.path = path
        self.requests, self.checks, self.events, self.visits, self.states = [], [], [], [], []

    def start(self, trial, case):
        self.case, self.trial = case, trial
        self.database = self.path / f"{case}-{trial}.sqlite3"
        gate.initialize(self.database)

    def record(self, seq, payload):
        raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        started = now()
        tick = time.perf_counter()
        body, status = gate.handle(self.database, "scan", raw)
        return dict(trial=self.trial, case=self.case, submission=seq, started_utc=started,
                    elapsed_ms=round(1000*(time.perf_counter()-tick),2), payload=raw.decode(),
                    status=status, event=body.get("event"), replayed=body.get("replayed"),
                    message=body.get("message"))

    def check(self, label, actual, expected):
        self.checks.append(dict(trial=self.trial, case=self.case, check=label,
                                expected=json.dumps(expected), actual=json.dumps(actual),
                                passed=(actual == expected)))

    def send(self, label, payload, expected):
        row = self.record(1+sum(r["case"]==self.case and r["trial"]==self.trial for r in self.requests), payload)
        self.requests.append(row)
        self.check(label, row["status"], expected)
        return row

    def batch(self, payloads):
        base = sum(r["case"]==self.case and r["trial"]==self.trial for r in self.requests)
        workers=min(8,len(payloads))
        barrier=threading.Barrier(workers)
        def worker(pair):
            i,payload=pair
            if i < workers:
                barrier.wait(timeout=15)
            return self.record(base+i+1,payload)
        with ThreadPoolExecutor(workers) as pool:
            rows=list(pool.map(worker,enumerate(payloads)))
        self.requests.extend(rows)
        return dict(Counter(r["status"] for r in rows))

    def state(self, label, expected):
        view=gate.snapshot(self.database)
        counts=Counter(item["kind"] for item in view["inside"])
        with closing(gate.db(self.database)) as conn:
            events=conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        result=[counts["student"],counts["vehicle"],events,len(view["recent"])]
        self.check(label,result,expected)
        self.states.append(dict(trial=self.trial,case=self.case,checkpoint=label,
                                students=result[0],vehicles=result[1],events=events,
                                recent=len(view["recent"]),inside=json.dumps(view["inside"])))

    def finish(self):
        with closing(gate.db(self.database)) as conn:
            self.check("SQLite integrity",conn.execute("PRAGMA integrity_check").fetchone()[0],"ok")
            self.check("Foreign key violations",len(conn.execute("PRAGMA foreign_key_check").fetchall()),0)
            for table, target in [("events",self.events),("visits",self.visits)]:
                for row in conn.execute(f"SELECT * FROM {table} ORDER BY id"):
                    target.append(dict(trial=self.trial,case=self.case,**dict(row)))

    def scenarios(self, trial):
        self.start(trial,"park_and_walk")
        for station,car,state in [
            ("north-in","BIKE-101",[1,1,1,1]),("south-out",None,[0,1,2,2]),
            ("south-in",None,[1,1,3,3]),("north-out","BIKE-101",[0,0,4,4])]:
            self.send(station,tap(station,vehicle=car),201)
            self.state(station,state)
        self.finish()

        self.start(trial,"validation_and_rollback")
        for label,payload,expected in [
            ("Broken JSON",b"{",400),("Non-object",b"[]",400),
            ("Oversize",b"x"*4097,413),("Unknown station",tap("west"),400),
            ("Unknown card",tap("north-in","UNKNOWN"),404),
            ("Unknown tag",tap("north-in",vehicle="NO-TAG"),409),
            ("Wrong owner",tap("north-in","DEMO-102","BIKE-101"),409),
            ("Invalid UUID",{**tap("north-in"),"request_id":"123"},400),
            ("Exit before entry",tap("south-out"),409),
            ("Normalized card",tap("north-in","  demo-101  "),201),
            ("Bike never entered",tap("north-out",vehicle="BIKE-101"),409)]:
            self.send(label,payload,expected)
        self.state("Rejected vehicle exit leaves student inside",[1,0,1,1])
        self.send("Walk out",tap("south-out"),201)
        self.state("Final state",[0,0,2,2])
        self.finish()

        self.start(trial,"race_and_replay")
        self.check("Eight independent entry requests",self.batch([tap("north-in" if i%2 else "south-in") for i in range(8)]),{201:1,409:7})
        end=tap("north-out")
        self.check("Eight copies of one exit",self.batch([end]*8),{201:1,200:7})
        group=[r["event"] for r in self.requests if r["case"]==self.case and r["trial"]==trial and r["submission"]>8]
        self.check("All exit receipts reference one event",len(set(group)),1)
        self.send("Reused key, different station",{**end,"station":"south-out"},409)
        self.state("Final state",[0,0,2,2])
        self.finish()

        self.start(trial,"process_restart")
        enter=tap("north-in",vehicle="BIKE-101")
        receipt=self.send("Entry",enter,201)
        # A fresh interpreter reinitializes the same file and reads the first process's data.
        script="import campus_gate as g,sys,json;g.initialize(sys.argv[1]);print(json.dumps(g.snapshot(sys.argv[1])))"
        fresh=json.loads(subprocess.check_output([sys.executable,"-B","-c",script,str(self.database)],cwd=ROOT))
        self.check("Fresh process reads both open visits",sorted(x["kind"] for x in fresh["inside"]),["student","vehicle"])
        self.send("Exit after reopen",tap("south-out",vehicle="BIKE-101"),201)
        retry=self.send("Late retry of original entry",enter,200)
        self.check("Original event ID returned",retry["event"],receipt["event"])
        self.state("Retry keeps both outside",[0,0,2,2])
        self.finish()

        self.start(trial,"class_change")
        cards=[f"SIM-{i:03d}" for i in range(24)]
        with closing(gate.db(self.database)) as conn,gate.transaction(conn,True):
            conn.executemany("INSERT INTO students VALUES (?,?)",[(c,c) for c in cards])
            conn.executemany("INSERT INTO vehicles VALUES (?,?,?)",[(c+"-V",c+"-PLATE",c) for c in cards[::2]])
        for direction in ["in","out"]:
            group=[tap(("north-" if i%3 else "south-")+direction,c,c+"-V" if i%2==0 else None) for i,c in enumerate(cards)]
            self.check(direction+" batch results",self.batch(group),{201:24})
            self.state(direction+" occupancy",[24,12,24,24] if direction=="in" else [0,0,48,40])
        self.finish()

        self.start(trial,"late_new_id")
        first=dict(tap("north-in", vehicle="BIKE-101"), seen_event=gate.snapshot(self.database)["latest_event"])
        self.send("Original entry",first,201)
        duplicate=tap("south-in")
        self.send("Reject second entry",duplicate,409)
        self.send("Physical exit",tap("north-out",vehicle="BIKE-101"),201)
        self.send("Resent old entry with a NEW key",{**first,"request_id":str(uuid.uuid4())},409)
        self.send("Retry of previously rejected entry",duplicate,409)
        self.send("Retry of accepted entry",first,200)
        self.state("Delayed entries keep both outside",[0,0,2,2])
        fresh=dict(tap("north-in",vehicle="BIKE-101"), seen_event=gate.snapshot(self.database)["latest_event"])
        self.send("Genuine immediate return",fresh,201)
        self.state("Fresh tap reopens both visits",[1,1,3,3])
        self.finish()

    def lock_test(self):
        self.start(1,"database_lock")
        entry=tap("north-in",vehicle="BIKE-101")
        with closing(gate.db(self.database)) as conn,gate.transaction(conn,True):
            self.send("Write lock held past timeout",entry,503)
        self.state("Locked attempt wrote nothing",[0,0,0,0])
        self.send("Retry identical payload after unlock",entry,201)
        self.state("Single crossing persisted",[1,1,1,1])
        self.finish()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out",type=Path,default=Path("runs")/datetime.now().strftime("%Y%m%d-%H%M%S"))
    args=parser.parse_args()
    args.out.mkdir(parents=True,exist_ok=False)
    baseline=subprocess.run([sys.executable,"-B",str(ROOT/"campus_gate.py"),"--self-test"],capture_output=True,text=True)
    (args.out/"baseline.txt").write_text(baseline.stdout+baseline.stderr,encoding="utf-8")
    started=now()
    with tempfile.TemporaryDirectory() as tmp:
        run=Run(Path(tmp))
        for trial in range(1,4):
            run.scenarios(trial)
        run.lock_test()
    for name in ["requests","checks","events","visits","states"]:
        write_csv(args.out/(name+".csv"),getattr(run,name))
    summary=dict(started_utc=started,finished_utc=now(),python=platform.python_version(),
                 sqlite=sqlite3.sqlite_version,app_sha256=hashlib.sha256((ROOT/"campus_gate.py").read_bytes()).hexdigest(),
                 baseline_exit=baseline.returncode,requests=len(run.requests),events=len(run.events),
                 visits=len(run.visits),checkpoints=len(run.states),checks=len(run.checks),
                 failed=sum(not c["passed"] for c in run.checks),statuses=dict(Counter(r["status"] for r in run.requests)))
    (args.out/"summary.json").write_text(json.dumps(summary,indent=2),encoding="utf-8")
    print(json.dumps(summary,indent=2))
    return int(bool(summary["failed"] or baseline.returncode))


if __name__=="__main__":
    sys.exit(main())

