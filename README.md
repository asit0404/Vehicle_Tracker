# Campus Gate Tracker

Asha rides her bike through North Gate, parks it, and walks out through South Gate for lunch. How many people and vehicles are still on campus? For this student, the answer is **zero people and one bike**. Keeping those two counts independent is the design decision behind this project.

## Try Asha’s lunch break

With Python 3.10 or newer, this command starts the demo with fictional card and vehicle IDs. It uses Python’s built-in web server and a local SQLite file.

```powershell
py campus_gate.py --offline
```

Open [the gate desk](http://127.0.0.1:5000). For each row, select the lane, click **Load demo IDs**, choose the travel mode, then click **Record tap**.

| Lane | Asha’s crossing | Students inside | Vehicles inside |
| --- | --- | ---: | ---: |
| North IN | Arrives with her bike | 1 | 1 |
| South OUT | Walks out for lunch | 0 | 1 |
| South IN | Walks back in | 1 | 1 |
| North OUT | Rides home | 0 | 0 |

These counts assume a fresh database. To repeat the demo independently, pass `--db lunch-demo.sqlite3` with a fresh filename.

## What happens at the gate

Each reader station has a direction. A student presents a card and, when driving, a registered vehicle tag. Each accepted tap creates one crossing event. SQLite opens or closes the student visit and the vehicle visit in the same transaction. If the vehicle never entered, an attempted exit with that vehicle also leaves the student’s visit open.

A fixed lane gives an explicit crossing signal. Simply walking away from an entrance reader could mean walking toward class or walking back out of the gate.

## The retry that changed the count

In the recorded run, eight requests tried to check the same student in at once. One created an entry and seven received a conflict. When eight copies of a single exit arrived with the same request ID, they all returned the same event number.

A different sequence exposed a limitation in all three trials. Send an entry, send an exit, then resend the old entry with a **fresh request ID**. The desk counts the student inside again. A hardware reader should persist the ID of the original tap across retries and restarts. The current prototype demonstrates and records this failure mode.

The extended run exercised **263 simulated submissions**, created **184 crossing events**, and checked **35 occupancy snapshots**. To follow the failure, open the request log, filter `case` to `late_new_id`, select trial 1, and read submissions 1 through 3. Event numbers are local to each case and trial.

[Read the four-page test report](Campus_Gate_Test_Report.pdf) · [Inspect each scan and reply](evidence/requests.csv) · [See expected and observed results](evidence/checks.csv)

## Run with Flask and repeat the tests

From the project directory on Windows:

```powershell
py -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python campus_gate.py
```

In a second terminal:

```powershell
py campus_gate.py --self-test
py run_challenges.py
.\.venv\Scripts\python -m unittest -v test_flask_routes
```

The challenge runner creates temporary databases and saves new records under `runs/`. The deliberately locked database takes several seconds to time out.

## Hardware scope

The demo supports typed IDs and the input format of a USB reader that types an ID followed by Enter. The published results use simulated cards. Physical readers, missed taps and operator corrections still need a gate trial. Keep the demo on localhost while it accepts unauthenticated station submissions.

