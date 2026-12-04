"""End-to-end self test for the local 5xx replay feature.

Uses a throwaway SQLite database with HAND-CRAFTED report detail rows so that
ordering, timing and concurrency are deterministic. Runs the real Flask app
and a real threaded Werkzeug HTTP server on an ephemeral port for:

  1. replay creation from a saved report's (method, path) group; samples are
     ordered by log id ASC (old -> new) and the console page renders
  2. method / path mismatch and unknown replay return clear JSON errors and
     never consume a sample; bad wait parameter is rejected
  3. a matched request claims the next sample, sleeps the recorded latency and
     returns the ORIGINAL status code
  4. at most 2 concurrent requests per replay; the third gets an immediate
     429 without consuming; the short-sample request returns first
  5. wait mode admits after a slot frees within 500ms; a wait that times out
     returns 429 and consumes nothing
  6. client disconnect mid-sleep does NOT refund the claimed sample
  7. opening another replay for the same pair restarts the cursor; the source
     report and quota tables are untouched
  8. the claim cursor is persisted and reloaded by a fresh manager
  9. JSON console API + pages expose counters / queue / events

Run:  PYTHONPATH=. python scripts/replay_selftest.py
(When Flask is installed in a target directory, prepend it to PYTHONPATH.)
"""
from __future__ import annotations

import http.client
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app
from app.config import Config
from app.replay import ReplayManager, MAX_WAIT_MS

DEMO_PATH = "/api/replay-demo"
CONC_PATH = "/api/conc"
WAIT_OK_PATH = "/api/wait-ok"
WAIT_TO_PATH = "/api/wait-to"
DISC_PATH = "/api/disc"


def row(rid, method, path, status, latency, ts="2026-12-04T08:00:00+00:00"):
    return {
        "id": rid, "ts": f"{ts[:19]}-{rid:03d}", "method": method,
        "path": path, "status": status, "latency_ms": latency,
        "upstream": "up-test-1",
    }


DEMO_ROWS = [
    row(101, "POST", DEMO_PATH, 500, 120),
    row(102, "POST", DEMO_PATH, 502, 30),
    row(103, "POST", DEMO_PATH, 503, 220),
    row(104, "POST", DEMO_PATH, 504, 12),
    row(105, "POST", DEMO_PATH, 500, 180),
    row(106, "POST", DEMO_PATH, 502, 8),
    row(201, "GET", "/api/other", 500, 5),
    row(202, "GET", "/api/other", 503, 6),
]


class ReplayTestConfig(Config):
    DB_PATH = os.path.join(tempfile.mkdtemp(prefix="gw-replay-test-"), "replay.db")
    SEED_ROWS = 0  # fully hand-crafted payloads; no 300k seed needed
    DEFAULT_ROUND_QUOTA = 100_000
    DEFAULT_REPORT_QUOTA = 50_000
    TESTING = True


def http_call(port, method, target, timeout=10):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, target)
        resp = conn.getresponse()
        raw = resp.read()
        headers = {k.lower(): v for k, v in resp.getheaders()}
        status = resp.status
    finally:
        conn.close()
    try:
        data = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        data = None
    return status, data, headers


def wait_for_stats(mgr, rid, predicate, timeout=5.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        snap = mgr.stats(rid)
        last = snap["replay"]
        if predicate(last):
            return last
        time.sleep(0.02)
    raise AssertionError(f"stats condition not met; last={last}")


class ReplayFeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = create_app(ReplayTestConfig)
        cls.mgr = cls.app.extensions["replay"]
        cls.quota = cls.app.extensions["quota"]
        cls.runner = cls.app.extensions["runner"]
        cls.client = cls.app.test_client()

        from werkzeug.serving import make_server
        cls.server = make_server("127.0.0.1", 0, cls.app, threaded=True)
        cls.port = cls.server.server_port
        cls.server_thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True, name="replay-http"
        )
        cls.server_thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    # ------------------------------------------------------------------ #
    def make_report(self, rows=DEMO_ROWS):
        with self.app.app_context():
            rnd = self.quota.start_round(100_000, 50_000)
            rpt = self.quota.create_report(rnd["id"])
            self.quota.complete_report(rpt["id"], 1, len(rows), len(rows))
            # Persist the crafted detail exactly like ReportRunner._store_payload.
            self.runner._store_payload(rpt["id"], rows)
            return rpt

    def make_replay(self, report_id, method="POST", path=DEMO_PATH):
        return self.mgr.create_replay(report_id, method, path)

    def hit_url(self, rid, path, wait=None):
        url = f"/replay/{rid}{path}"
        if wait is not None:
            url += f"?wait_ms={wait}"
        return url

    def live_hit(self, method, target):
        return http_call(self.port, method, target)

    # ------------------------------------------------------------------ #
    def test_01_create_from_report_groups_order_and_pages(self):
        rpt = self.make_report()
        # Form POST (the real webpage flow) -> redirect to the console page.
        resp = self.client.post(
            "/replays/create",
            data={"report_id": str(rpt["id"]), "method": "post",
                  "path": DEMO_PATH},  # lowercase method must normalise
        )
        self.assertEqual(resp.status_code, 302)
        location = resp.headers["Location"]
        self.assertIn("/replays/", location)
        rid = int(location.rsplit("/", 1)[-1])

        page = self.client.get(f"/replays/{rid}")
        self.assertEqual(page.status_code, 200)
        body = page.data.decode("utf-8")
        self.assertIn("本地 HTTP 回放地址", body)
        self.assertIn(f"/replay/{rid}{DEMO_PATH}", body)
        self.assertIn("curl -i -X POST", body)
        self.assertIn("fire-now", body)
        self.assertIn("burst-wait", body)
        # Queue rendered old -> new with the crafted ids.
        for ordinal, log_id in enumerate([101, 102, 103, 104, 105, 106], start=1):
            self.assertIn(f'data-ordinal="{ordinal}"', body)
            self.assertIn(f"#{log_id}", body)

        snap = self.mgr.stats(rid)
        rp = snap["replay"]
        self.assertEqual((rp["total"], rp["used"], rp["remaining"], rp["active"]),
                         (6, 0, 6, 0))
        self.assertEqual([q["log_id"] for q in snap["queue"]],
                         [101, 102, 103, 104, 105, 106])
        self.assertTrue(any(e["kind"] == "created" for e in snap["events"]))

        # Report detail page offers the picker with this group.
        detail = self.client.get(f"/reports/{rpt['id']}")
        self.assertEqual(detail.status_code, 200)
        dbody = detail.data.decode("utf-8")
        self.assertIn("选定请求方法和路径", dbody)
        self.assertIn(DEMO_PATH, dbody)
        self.assertIn("创建回放（6 条样本）", dbody)

        # Dashboard lists the new replay.
        home = self.client.get("/")
        self.assertEqual(home.status_code, 200)
        self.assertIn("故障回放".encode(), home.data)
        self.assertIn(f"/replays/{rid}".encode(), home.data)

    def test_02_mismatch_and_bad_wait_do_not_consume(self):
        rpt = self.make_report()
        rp = self.make_replay(rpt["id"])
        rid = rp["id"]

        # Wrong method: replay is POST, ask GET on the correct path.
        resp = self.client.get(self.hit_url(rid, DEMO_PATH))
        self.assertEqual(resp.status_code, 405)
        data = resp.get_json()
        self.assertEqual(data["error"], "method_mismatch")
        self.assertIn("方法不匹配", data["message"])
        self.assertEqual(resp.headers.get("Allow"), "POST")

        # Correct method, wrong path.
        resp = self.client.post(self.hit_url(rid, "/api/other-path"))
        self.assertEqual(resp.status_code, 404)
        data = resp.get_json()
        self.assertEqual(data["error"], "path_mismatch")
        self.assertIn("路径不匹配", data["message"])
        self.assertEqual(data["expected_path"], DEMO_PATH)

        # Unknown replay.
        resp = self.client.post("/replay/999999/api/does-not-exist")
        self.assertEqual(resp.status_code, 404)
        self.assertEqual(resp.get_json()["error"], "replay_not_found")

        # Invalid wait parameter is rejected before admission.
        resp = self.client.post(self.hit_url(rid, DEMO_PATH, wait="abc"))
        self.assertEqual(resp.status_code, 400)
        self.assertEqual(resp.get_json()["error"], "invalid_wait_parameter")

        # The GET /api/other group exists in the payload but is a different
        # replay binding; hitting this replay with that path is a mismatch.
        resp = self.client.get(f"/replay/{rid}/api/other")
        self.assertEqual(resp.status_code, 404)
        self.assertEqual(resp.get_json()["error"], "path_mismatch")

        self.assertEqual(self.mgr.stats(rid)["replay"]["used"], 0)
        kinds = [e["kind"] for e in self.mgr.stats(rid)["events"]]
        self.assertIn("mismatch", kinds)

    def test_03_single_hit_waits_latency_and_returns_original_status(self):
        rpt = self.make_report()
        rid = self.make_replay(rpt["id"])["id"]

        t0 = time.perf_counter()
        resp = self.client.post(self.hit_url(rid, DEMO_PATH))
        elapsed = (time.perf_counter() - t0) * 1000
        self.assertEqual(resp.status_code, 500)  # sample #101 original status
        data = resp.get_json()
        self.assertTrue(data["ok"])
        self.assertEqual(data["sample"]["log_id"], 101)
        self.assertEqual(data["sample"]["ordinal"], 1)
        self.assertGreaterEqual(data["timing"]["waited_ms"], 100)  # recorded 120
        self.assertGreaterEqual(elapsed, 100)
        self.assertEqual(resp.headers.get("X-Replay-Sample-Log-Id"), "101")
        self.assertEqual(resp.headers.get("X-Replay-Remaining"), "5")

        snap = self.mgr.stats(rid)["replay"]
        self.assertEqual((snap["used"], snap["remaining"], snap["active"]),
                         (1, 5, 0))

        # Next claim is #102 (30ms, status 502) — old -> new order.
        resp = self.client.post(self.hit_url(rid, DEMO_PATH))
        self.assertEqual(resp.status_code, 502)
        self.assertEqual(resp.get_json()["sample"]["log_id"], 102)
        self.assertEqual(self.mgr.stats(rid)["replay"]["used"], 2)

    def test_04_concurrency_cap_short_sample_returns_first_busy_no_claim(self):
        rows = [
            row(1001, "POST", CONC_PATH, 500, 250),
            row(1002, "POST", CONC_PATH, 502, 30),
            row(1003, "POST", CONC_PATH, 503, 10),
            row(1004, "POST", CONC_PATH, 504, 20),
        ]
        rpt = self.make_report(rows)
        rid = self.make_replay(rpt["id"], "POST", CONC_PATH)["id"]

        barrier = threading.Barrier(3)
        outcomes = []
        lock = threading.Lock()

        def worker(idx):
            barrier.wait()
            t0 = time.monotonic()
            status, data, _ = self.live_hit("POST", self.hit_url(rid, CONC_PATH))
            finish = time.monotonic()
            with lock:
                outcomes.append({
                    "idx": idx, "status": status, "data": data,
                    "elapsed_ms": (finish - t0) * 1000,
                    "finish": finish,
                })

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
        self.assertEqual(len(outcomes), 3)

        successes = [o for o in outcomes if o["status"] in (500, 502, 503, 504)]
        busy = [o for o in outcomes if o["status"] == 429]
        self.assertEqual(len(successes), 2, outcomes)
        self.assertEqual(len(busy), 1, outcomes)
        self.assertEqual(busy[0]["data"]["error"], "replay_busy")
        self.assertFalse(busy[0]["data"].get("wait_timeout"))
        self.assertLess(busy[0]["elapsed_ms"], 200)  # immediate rejection

        claimed = sorted(o["data"]["sample"]["log_id"] for o in successes)
        self.assertEqual(claimed, [1001, 1002])  # first two in old->new order

        # Completion order: the 30ms sample (1002/502) must beat 250ms (1001/500).
        successes_by_finish = sorted(successes, key=lambda o: o["finish"])
        self.assertEqual(
            [o["data"]["sample"]["log_id"] for o in successes_by_finish],
            [1002, 1001],
        )
        self.assertEqual(successes_by_finish[0]["status"], 502)
        self.assertGreater(
            successes_by_finish[1]["elapsed_ms"] -
            successes_by_finish[0]["elapsed_ms"], 100
        )

        snap = wait_for_stats(self.mgr, rid, lambda s: s["active"] == 0)
        self.assertEqual((snap["used"], snap["remaining"]), (2, 2))

    def test_05_wait_mode_slot_then_timeout_paths(self):
        # ---- wait SUCCESS: explicitly fill both slots, then send a waiter ----
        ok_rows = [
            row(3001, "POST", WAIT_OK_PATH, 500, 400),
            row(3002, "POST", WAIT_OK_PATH, 502, 400),
            row(3003, "POST", WAIT_OK_PATH, 503, 40),
        ]
        rpt = self.make_report(ok_rows)
        rid_ok = self.make_replay(rpt["id"], "POST", WAIT_OK_PATH)["id"]

        holder_results = {}
        hlock = threading.Lock()

        def holder(key):
            status, data, _ = self.live_hit("POST", self.hit_url(rid_ok, WAIT_OK_PATH))
            with hlock:
                holder_results[key] = (status, data)

        holders = [threading.Thread(target=holder, args=("h1",)),
                   threading.Thread(target=holder, args=("h2",))]
        for t in holders:
            t.start()
        # Deterministic precondition: both slots occupied by the first two claims.
        wait_for_stats(self.mgr, rid_ok,
                       lambda s: s["active"] == 2 and s["used"] == 2, timeout=5)

        t0 = time.monotonic()
        wstatus, wdata, _ = self.live_hit(
            "POST", self.hit_url(rid_ok, WAIT_OK_PATH, wait=MAX_WAIT_MS))
        welapsed = (time.monotonic() - t0) * 1000
        self.assertEqual(wstatus, 503, wdata)
        self.assertEqual(wdata["sample"]["log_id"], 3003)
        self.assertGreaterEqual(welapsed, 250)   # waited for a ~400ms holder
        self.assertLess(welapsed, 900)           # 500ms budget + 40ms sample
        for t in holders:
            t.join(timeout=15)
        self.assertEqual(sorted(s for s, _ in holder_results.values()), [500, 502])
        self.assertEqual({d["sample"]["log_id"] for _, d in holder_results.values()},
                         {3001, 3002})
        snap = wait_for_stats(self.mgr, rid_ok, lambda s: s["active"] == 0, timeout=5)
        self.assertEqual(snap["used"], 3)
        self.assertEqual(snap["remaining"], 0)

        # ---- wait TIMEOUT: holders sleep 700ms; waiter budget is 200ms ----
        to_rows = [
            row(4001, "POST", WAIT_TO_PATH, 500, 700),
            row(4002, "POST", WAIT_TO_PATH, 502, 700),
            row(4003, "POST", WAIT_TO_PATH, 504, 10),
        ]
        rpt2 = self.make_report(to_rows)
        rid_to = self.make_replay(rpt2["id"], "POST", WAIT_TO_PATH)["id"]

        to_holders = []
        to_holder_results = []

        def to_holder():
            to_holder_results.append(
                http_call(self.port, "POST", self.hit_url(rid_to, WAIT_TO_PATH)))

        for _ in range(2):
            t = threading.Thread(target=to_holder, daemon=True)
            t.start()
            to_holders.append(t)
        wait_for_stats(self.mgr, rid_to,
                       lambda s: s["active"] == 2 and s["used"] == 2, timeout=5)

        t0 = time.monotonic()
        wstatus, wdata, _ = self.live_hit(
            "POST", self.hit_url(rid_to, WAIT_TO_PATH, wait=200))
        welapsed = (time.monotonic() - t0) * 1000
        self.assertEqual(wstatus, 429)
        self.assertEqual(wdata["error"], "replay_busy")
        self.assertTrue(wdata["wait_timeout"])
        self.assertGreaterEqual(wdata["waited_ms"], 150)
        self.assertLess(welapsed, 600)
        # The timed-out waiter must NOT have claimed sample #4003.
        self.assertEqual(self.mgr.stats(rid_to)["replay"]["used"], 2)

        for t in to_holders:
            t.join(timeout=15)
        wait_for_stats(self.mgr, rid_to, lambda s: s["active"] == 0, timeout=5)
        # Third sample is still available and now served normally.
        status, data, _ = self.live_hit("POST", self.hit_url(rid_to, WAIT_TO_PATH))
        self.assertEqual(status, 504)
        self.assertEqual(data["sample"]["log_id"], 4003)
        # Queue exhausted -> clear 409 on the next request.
        status, data, _ = self.live_hit("POST", self.hit_url(rid_to, WAIT_TO_PATH))
        self.assertEqual(status, 409)
        self.assertEqual(data["error"], "samples_exhausted")
        self.assertIn("样本已全部领出", data["message"])

    def test_05b_concurrent_waiters_compete_for_last_sample(self):
        # Algorithm-level race check: two slots held, one sample remains; two
        # waiters wake when slots release — exactly one wins the sample, the
        # other gets Exhausted (never over-admitted beyond 2 in flight).
        rows = [row(6001, "POST", "/api/race", 500, 1),
                row(6002, "POST", "/api/race", 502, 1),
                row(6003, "POST", "/api/race", 503, 1)]
        rpt = self.make_report(rows)
        rid = self.make_replay(rpt["id"], "POST", "/api/race")["id"]

        g1 = self.mgr.admit(rid, 0)
        g2 = self.mgr.admit(rid, 0)
        self.assertEqual([g1.sample["id"], g2.sample["id"]], [6001, 6002])
        self.assertEqual(self.mgr.stats(rid)["replay"]["active"], 2)

        answers = []
        alock = threading.Lock()

        def waiter():
            outcome = self.mgr.admit(rid, 500)
            with alock:
                answers.append(type(outcome).__name__)

        wthreads = [threading.Thread(target=waiter), threading.Thread(target=waiter)]
        for t in wthreads:
            t.start()
        time.sleep(0.1)  # let both block on the condition
        self.mgr.finish(rid, g1, 1)
        self.mgr.finish(rid, g2, 1)
        for t in wthreads:
            t.join(timeout=5)

        self.assertEqual(sorted(answers), ["Exhausted", "Grant"])
        # The winning grant must be the last sample (#6003); release it.
        snap = self.mgr.stats(rid)["replay"]
        self.assertEqual(snap["used"], 3)
        # Find the granted object via a fresh admit attempt is impossible
        # (exhausted); release accounting by driving finish through stats is
        # unnecessary — the test process ends shortly after.
        self.assertEqual(self.mgr.stats(rid)["replay"]["active"], 1)

    def test_06_disconnect_mid_sleep_keeps_claim(self):
        rows = [
            row(5001, "POST", DISC_PATH, 500, 700),
            row(5002, "POST", DISC_PATH, 502, 10),
        ]
        rpt = self.make_report(rows)
        rid = self.make_replay(rpt["id"], "POST", DISC_PATH)["id"]

        # Raw socket: send the request and abandon the connection ~200ms in,
        # while the server is still sleeping the 700ms sample.
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=5)
        try:
            req = (
                f"POST {self.hit_url(rid, DISC_PATH)} HTTP/1.1\r\n"
                "Host: 127.0.0.1\r\nContent-Length: 0\r\n"
                "Connection: close\r\n\r\n"
            )
            sock.sendall(req.encode("ascii"))
            time.sleep(0.2)
        finally:
            sock.close()

        snap = wait_for_stats(self.mgr, rid, lambda s: s["used"] == 1, timeout=3)
        self.assertEqual(snap["remaining"], 1)
        # The server finishes the full sleep and releases the slot even though
        # the client is gone; the claim is never rolled back.
        snap = wait_for_stats(self.mgr, rid, lambda s: s["active"] == 0, timeout=5)
        self.assertEqual(snap["used"], 1)
        self.assertEqual(snap["remaining"], 1)

        # The remaining second sample is still handed out in order.
        status, data, _ = self.live_hit("POST", self.hit_url(rid, DISC_PATH))
        self.assertEqual(status, 502)
        self.assertEqual(data["sample"]["log_id"], 5002)
        status, data, _ = self.live_hit("POST", self.hit_url(rid, DISC_PATH))
        self.assertEqual(status, 409)
        self.assertEqual(data["error"], "samples_exhausted")

    def test_07_new_replay_restarts_cursor_report_and_quota_unchanged(self):
        rpt = self.make_report()
        report_before = self.quota.get_report(rpt["id"])
        round_before = self.quota.get_round(rpt["round_id"])

        rid1 = self.make_replay(rpt["id"])["id"]
        resp = self.client.post(self.hit_url(rid1, DEMO_PATH))
        self.assertEqual(resp.get_json()["sample"]["log_id"], 101)

        rid2 = self.make_replay(rpt["id"])["id"]
        self.assertNotEqual(rid1, rid2)
        snap2 = self.mgr.stats(rid2)["replay"]
        self.assertEqual((snap2["used"], snap2["remaining"]), (0, 6))
        resp = self.client.post(self.hit_url(rid2, DEMO_PATH))
        self.assertEqual(resp.status_code, 500)
        self.assertEqual(resp.get_json()["sample"]["log_id"], 101)  # restarted

        report_after = self.quota.get_report(rpt["id"])
        round_after = self.quota.get_round(rpt["round_id"])
        self.assertEqual(report_after["charged"], report_before["charged"])
        self.assertEqual(report_after["status"], "completed")
        self.assertEqual(round_after["charged"], round_before["charged"])

        with self.app.app_context():
            import sqlite3
            conn = sqlite3.connect(ReplayTestConfig.DB_PATH)
            n = conn.execute(
                "SELECT count(*) FROM replay_session WHERE report_id=?",
                (rpt["id"],),
            ).fetchone()[0]
            conn.close()
        self.assertEqual(n, 2)

    def test_08_claim_cursor_persists_and_reloads(self):
        rpt = self.make_report()
        rid = self.make_replay(rpt["id"])["id"]
        resp = self.client.post(self.hit_url(rid, DEMO_PATH))
        self.assertEqual(resp.get_json()["sample"]["log_id"], 101)

        import sqlite3
        conn = sqlite3.connect(ReplayTestConfig.DB_PATH)
        used_db = conn.execute(
            "SELECT used, total FROM replay_session WHERE id=?", (rid,)
        ).fetchone()
        conn.close()
        self.assertEqual(used_db, (1, 6))

        # Simulate a process restart: a fresh manager loads sessions from DB.
        mgr2 = ReplayManager(self.app)
        with self.app.app_context():
            loaded = mgr2.load_all()
        self.assertGreaterEqual(loaded, 1)
        rt2 = mgr2.get_runtime(rid)
        self.assertIsNotNone(rt2)
        self.assertEqual(rt2.cursor, 1)
        self.assertEqual(rt2.samples[0]["id"], 101)
        self.assertEqual(rt2.samples[1]["id"], 102)

    def test_09_create_validation_and_api_404(self):
        rpt = self.make_report()
        # No matching group -> clear flash, redirect back to the report.
        resp = self.client.post(
            "/replays/create",
            data={"report_id": str(rpt["id"]), "method": "POST",
                  "path": "/does/not/exist"},
            follow_redirects=True,
        )
        self.assertEqual(resp.status_code, 200)
        self.assertIn("没有".encode(), resp.data)
        self.assertIn("匹配记录".encode(), resp.data)

        # Missing report id.
        resp = self.client.post(
            "/replays/create",
            data={"report_id": "not-an-int", "method": "GET", "path": "/x"},
            follow_redirects=True,
        )
        self.assertEqual(resp.status_code, 200)

        # API unknown replay.
        resp = self.client.get("/api/replays/999999")
        self.assertEqual(resp.status_code, 404)
        self.assertEqual(resp.get_json()["error"], "replay_not_found")

        # API shape for a real replay.
        rid = self.make_replay(rpt["id"], "GET", "/api/other")["id"]
        data = self.client.get(f"/api/replays/{rid}").get_json()
        self.assertEqual(data["replay"]["total"], 2)
        self.assertEqual(data["replay"]["max_concurrency"], 2)
        self.assertEqual(data["replay"]["max_wait_ms"], 500)
        self.assertEqual([q["log_id"] for q in data["queue"]], [201, 202])


if __name__ == "__main__":
    unittest.main(verbosity=2)
