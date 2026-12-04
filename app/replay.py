"""Local gateway 5xx replay.

A replay is created from one completed report's saved detail payload, bound to
exactly one ``(method, path)`` group. Its matched samples are the detail rows
of that group, sorted by log id ascending (oldest first — the report page
lists them newest-first, so the order is reversed here).

Runtime semantics (all in-process, single gunicorn worker x threads):

* A replay admits at most :data:`MAX_IN_FLIGHT` (2) concurrent requests.
* Admission = acquire a slot AND atomically claim the next sample. The two
  steps happen under one per-replay condition lock, so a request that is
  rejected (busy / exhausted / method-or-path mismatch) never consumes a
  sample.
* A granted request sleeps for the claimed record's ``latency_ms`` and then
  returns the record's original HTTP status. Completion order is therefore the
  order of the individual sleeps: a request that claimed a short sample can
  return before one that claimed a long sample.
* Claims only move the cursor forward. A claimed sample is never returned to
  the queue — not even when the client disconnects mid-sleep.
* When the two slots are full the caller either gets an immediate
  ``429 replay_busy`` (default) or waits on the condition for at most
  :data:`MAX_WAIT_MS` (500 ms) via ``?wait_ms=500``.
* Creating another replay for the same report+pair builds a fresh cursor; the
  source report and the quota tables are never touched.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone

from flask import (
    Blueprint,
    current_app,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

from .database import open_worker_db

#: Every replay processes at most this many requests simultaneously.
MAX_IN_FLIGHT = 2
#: Maximum time a request may wait for a free slot (milliseconds).
MAX_WAIT_MS = 500
#: How many activity events are kept per replay for the web console.
EVENT_LIMIT = 60

replay_bp = Blueprint("replay", __name__)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class ReplayError(Exception):
    """A user-facing replay setup problem (bad selection / no matches)."""


@dataclass
class Grant:
    """Admitted request: the sample it claimed and queue position."""

    sample: dict
    position: int          # 1-based ordinal of the claimed sample
    total: int
    remaining: int         # samples left after this claim


@dataclass
class Busy:
    """No slot was obtained: immediate rejection or wait timeout."""

    waited_ms: int
    timed_out: bool        # True = wait mode exhausted the 500ms budget
    active: int


@dataclass
class Exhausted:
    """All samples have been claimed."""

    total: int
    used: int


class _Runtime:
    """Mutable in-process state for one replay session."""

    def __init__(self, session: dict, samples: list[dict], used: int = 0):
        self.session = session
        self.samples = samples                # id ASC (old -> new)
        self.cursor = min(used, len(samples))  # next sample index == used
        self.active = 0                       # admitted requests still sleeping
        self.cond = threading.Condition()
        self.events: deque[dict] = deque(maxlen=EVENT_LIMIT)


class ReplayManager:
    """Owns replay sessions, the claim cursor and the two-slot admission."""

    def __init__(self, app):
        self.app = app
        self._registry_lock = threading.RLock()
        self._conn = None
        self._runtimes: dict[int, _Runtime] = {}

    # ------------------------------------------------------------------ #
    # persistence
    # ------------------------------------------------------------------ #
    @property
    def conn(self):
        if self._conn is None:
            # check_same_thread=False; every use is serialised by
            # ``_registry_lock`` (or happens at startup before serving).
            self._conn = open_worker_db()
        return self._conn

    def load_all(self) -> int:
        """Load persisted sessions after startup.

        The ``used`` column is the durable claim cursor, so a process restart
        does not hand out already-claimed samples again.
        """
        with self._registry_lock:
            rows = self.conn.execute(
                "SELECT * FROM replay_session ORDER BY id"
            ).fetchall()
            for row in rows:
                session = dict(row)
                samples = json.loads(session["samples_json"])
                rt = _Runtime(session, samples, used=session.get("used") or 0)
                self._runtimes[session["id"]] = rt
            return len(rows)

    def list_sessions(self, limit: int = 10) -> list[dict]:
        with self._registry_lock:
            rows = self.conn.execute(
                "SELECT * FROM replay_session ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_runtime(self, replay_id: int) -> _Runtime | None:
        return self._runtimes.get(replay_id)

    # ------------------------------------------------------------------ #
    # creation
    # ------------------------------------------------------------------ #
    def create_replay(self, report_id: int, method: str, path: str) -> dict:
        method = (method or "").strip().upper()
        path = (path or "").strip()
        if not method or not path:
            raise ReplayError("请选择请求方法和路径")
        if not path.startswith("/"):
            raise ReplayError("回放路径必须以 / 开头")

        with self._registry_lock:
            rpt = self.conn.execute(
                "SELECT * FROM report_run WHERE id = ?", (report_id,)
            ).fetchone()
            if rpt is None:
                raise ReplayError(f"报表 #{report_id} 不存在")
            if rpt["status"] != "completed":
                raise ReplayError("只有已完成并产出明细的报表才能创建回放")
            payload_row = self.conn.execute(
                "SELECT detail_json FROM report_payload WHERE report_id = ?",
                (report_id,),
            ).fetchone()
            if payload_row is None:
                raise ReplayError(f"报表 #{report_id} 没有已保存的明细内容")

            detail = json.loads(payload_row["detail_json"])
            matched = [
                dict(r) for r in detail
                if r.get("method") == method and r.get("path") == path
            ]
            if not matched:
                raise ReplayError(
                    f"报表 #{report_id} 的明细中没有 {method} {path} 的匹配记录，"
                    "请在明细列表里选择实际存在的方法与路径"
                )
            # The report detail is stored newest-first (id DESC); replay must
            # consume old -> new, i.e. log id ascending.
            matched.sort(key=lambda r: int(r["id"]))

            cur = self.conn.execute(
                "INSERT INTO replay_session"
                "(report_id, method, path, created_at, total, used, samples_json)"
                " VALUES (?,?,?,?,?,0,?)",
                (report_id, method, path, _now(), len(matched),
                 json.dumps(matched, ensure_ascii=False)),
            )
            self.conn.commit()
            session_id = cur.lastrowid
            session = dict(self.conn.execute(
                "SELECT * FROM replay_session WHERE id = ?", (session_id,)
            ).fetchone())

            rt = _Runtime(session, matched, used=0)
            rt.events.append({
                "ts": _now(), "kind": "created",
                "text": (f"创建回放：{method} {path}，匹配 {len(matched)} 条样本；"
                         f"按日志编号旧→新领取，最多并发 {MAX_IN_FLIGHT} 笔"),
            })
            self._runtimes[session_id] = rt
            return session

    def _persist_used(self, replay_id: int, used: int) -> None:
        try:
            with self._registry_lock:
                self.conn.execute(
                    "UPDATE replay_session SET used = ? WHERE id = ?",
                    (used, replay_id),
                )
                self.conn.commit()
        except sqlite3.Error:  # pragma: no cover - durability mirror only
            current_app.logger.exception("failed to persist replay used cursor")

    # ------------------------------------------------------------------ #
    # admission / completion
    # ------------------------------------------------------------------ #
    @staticmethod
    def _push(rt: _Runtime, kind: str, text: str, **extra) -> None:
        event = {"ts": _now(), "kind": kind, "text": text}
        event.update(extra)
        rt.events.append(event)

    def admit(self, replay_id: int, wait_ms: int = 0):
        """Acquire a slot and claim the next sample.

        Returns ``Grant`` / ``Busy`` / ``Exhausted``. Never raises for the
        normal rejection paths.
        """
        rt = self._runtimes.get(replay_id)
        if rt is None:
            return None

        try:
            wait_ms = int(wait_ms)
        except (TypeError, ValueError):
            wait_ms = 0
        wait_ms = max(0, min(MAX_WAIT_MS, wait_ms))
        started = time.monotonic()

        with rt.cond:
            if rt.active >= MAX_IN_FLIGHT:
                if wait_ms <= 0:
                    self._push(
                        rt, "busy",
                        f"并发已满（{rt.active}/{MAX_IN_FLIGHT}）：立即拒绝，"
                        "未领取样本；请稍后重试或带 ?wait_ms=500 排队",
                        active=rt.active, waited_ms=0,
                    )
                    return Busy(waited_ms=0, timed_out=False, active=rt.active)

                # Wait for a slot; wait_for re-checks the predicate after
                # every wakeup and respects the remaining timeout.
                slot_free = rt.cond.wait_for(
                    lambda: rt.active < MAX_IN_FLIGHT,
                    timeout=wait_ms / 1000.0,
                )
                if not slot_free:
                    waited = int((time.monotonic() - started) * 1000)
                    self._push(
                        rt, "busy",
                        f"并发已满（{MAX_IN_FLIGHT}/{MAX_IN_FLIGHT}）：等待 "
                        f"{waited}ms 仍无空位，拒绝且不消耗样本",
                        active=rt.active, waited_ms=waited, timed_out=True,
                    )
                    return Busy(waited_ms=waited, timed_out=True,
                                active=rt.active)

            # A slot is ours. Only now touch the sample cursor.
            if rt.cursor >= len(rt.samples):
                self._push(
                    rt, "exhausted",
                    f"全部 {len(rt.samples)} 条样本均已领出：拒绝新请求，不消耗样本",
                    used=rt.cursor, total=len(rt.samples),
                )
                return Exhausted(total=len(rt.samples), used=rt.cursor)

            sample = rt.samples[rt.cursor]
            rt.cursor += 1
            rt.active += 1
            position = rt.cursor
            remaining = len(rt.samples) - rt.cursor
            self._push(
                rt, "claim",
                f"获准并领取第 {position}/{len(rt.samples)} 条样本："
                f"日志#{sample['id']} 原始状态 {sample['status']}，"
                f"记录耗时 {sample['latency_ms']}ms",
                sample_id=sample["id"], status=int(sample["status"]),
                latency_ms=int(sample["latency_ms"]), position=position,
                remaining=remaining,
            )

        # Durable cursor mirror outside the condition lock.
        self._persist_used(replay_id, position)
        return Grant(sample=sample, position=position, total=len(rt.samples),
                     remaining=remaining)

    def finish(self, replay_id: int, grant: Grant, waited_ms: int) -> None:
        """Release the slot after the sample sleep has completed."""
        rt = self._runtimes.get(replay_id)
        if rt is None:
            return
        with rt.cond:
            rt.active = max(0, rt.active - 1)
            self._push(
                rt, "complete",
                f"日志#{grant.sample['id']} 已等满 {waited_ms}ms"
                f"（记录 {grant.sample['latency_ms']}ms），"
                f"返回原始状态码 {grant.sample['status']}；样本不退",
                sample_id=grant.sample["id"],
                status=int(grant.sample["status"]), waited_ms=waited_ms,
            )
            rt.cond.notify_all()

    def record_mismatch(self, replay_id: int, code: str, text: str,
                         **extra) -> None:
        rt = self._runtimes.get(replay_id)
        if rt is None:
            return
        with rt.cond:
            self._push(rt, "mismatch", text, error=code, **extra)

    # ------------------------------------------------------------------ #
    # web console snapshot
    # ------------------------------------------------------------------ #
    def stats(self, replay_id: int) -> dict | None:
        rt = self._runtimes.get(replay_id)
        if rt is None:
            return None
        with rt.cond:
            total = len(rt.samples)
            used = rt.cursor
            queue = [
                {
                    "ordinal": i + 1,
                    "log_id": s["id"],
                    "ts": s.get("ts"),
                    "method": s.get("method"),
                    "path": s.get("path"),
                    "status": int(s["status"]),
                    "latency_ms": int(s["latency_ms"]),
                    "upstream": s.get("upstream"),
                    "claimed": i < used,
                }
                for i, s in enumerate(rt.samples)
            ]
            if used >= total:
                state = "exhausted"
            elif rt.active >= MAX_IN_FLIGHT:
                state = "full"
            elif rt.active > 0:
                state = "running"
            elif used > 0:
                state = "idle"   # some samples claimed, no request in flight
            else:
                state = "ready"
            return {
                "replay": {
                    **rt.session,
                    "used": used,
                    "remaining": total - used,
                    "active": rt.active,
                    "max_concurrency": MAX_IN_FLIGHT,
                    "max_wait_ms": MAX_WAIT_MS,
                    "state": state,
                },
                "queue": queue,
                "events": list(rt.events),
            }


def _manager() -> ReplayManager:
    return current_app.extensions["replay"]


def _error(code: str, message: str, http_status: int, extra: dict | None = None):
    payload = {"ok": False, "error": code, "message": message}
    if extra:
        payload.update(extra)
    resp = jsonify(payload)
    resp.status_code = http_status
    resp.headers["Cache-Control"] = "no-store"
    return resp


def _replay_base_url(session: dict) -> str:
    """Public base for the replay URL: configured override or request Host."""
    configured = current_app.config.get("REPLAY_BASE_URL", "").strip()
    if configured:
        return configured.rstrip("/")
    return request.host_url.rstrip("/")


# --------------------------------------------------------------------------- #
# HTML pages
# --------------------------------------------------------------------------- #
@replay_bp.route("/replays/create", methods=["POST"])
def create_replay():
    raw_report = request.form.get("report_id", "").strip()
    method = request.form.get("method", "")
    path = request.form.get("path", "")
    try:
        report_id = int(raw_report)
        session = _manager().create_replay(report_id, method, path)
    except (ReplayError, ValueError, TypeError) as exc:
        if isinstance(exc, ReplayError):
            flash(str(exc), "err")
        else:
            flash("报表编号无效，请从报表详情页选择方法和路径", "err")
        try:
            return redirect(url_for("dashboard.report_detail",
                                   report_id=int(raw_report)))
        except (ValueError, TypeError):
            return redirect(url_for("dashboard.index"))
    flash(f"回放 #{session['id']} 已创建：{session['method']} {session['path']}"
          f"，共 {session['total']} 条匹配样本（旧→新）", "ok")
    return redirect(url_for("replay.replay_page", replay_id=session["id"]))


@replay_bp.route("/replays/<int:replay_id>")
def replay_page(replay_id: int):
    mgr = _manager()
    snap = mgr.stats(replay_id)
    if snap is None:
        return _error("replay_not_found",
                      f"回放 #{replay_id} 不存在", 404)
    session = snap["replay"]
    base = _replay_base_url(session)
    hit_url = f"{base}/replay/{session['id']}{session['path']}"

    quota = current_app.extensions["quota"]
    source_report = quota.get_report(session["report_id"])

    curl_now = f"curl -i -X {session['method']} '{hit_url}'"
    curl_wait = (f"curl -i -X {session['method']} "
                 f"'{hit_url}?wait_ms={MAX_WAIT_MS}'")

    return render_template(
        "replay.html",
        s=session,
        queue=snap["queue"],
        hit_url=hit_url,
        curl_now=curl_now,
        curl_wait=curl_wait,
        source_report=source_report,
        max_in_flight=MAX_IN_FLIGHT,
        max_wait_ms=MAX_WAIT_MS,
    )


# --------------------------------------------------------------------------- #
# JSON API for the web console
# --------------------------------------------------------------------------- #
@replay_bp.route("/api/replays/<int:replay_id>")
def api_replay(replay_id: int):
    snap = _manager().stats(replay_id)
    if snap is None:
        return _error("replay_not_found", f"回放 #{replay_id} 不存在", 404)
    return jsonify(snap)


# --------------------------------------------------------------------------- #
# The actual replay HTTP endpoint — callers hit this to reproduce the 5xx.
# Path shape: /replay/<replay_id>/<original path without leading slash>
# --------------------------------------------------------------------------- #
@replay_bp.route(
    "/replay/<int:replay_id>/<path:orig_path>",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
)
def replay_hit(replay_id: int, orig_path: str):
    mgr = _manager()
    rt = mgr.get_runtime(replay_id)
    if rt is None:
        return _error(
            "replay_not_found",
            f"回放 #{replay_id} 不存在；请在网页上从报表详情创建回放",
            404,
        )

    expected_path = rt.session["path"]
    expected_method = rt.session["method"]
    actual_path = "/" + orig_path

    # 1) Path must match the selected path exactly.
    if actual_path != expected_path:
        mgr.record_mismatch(
            replay_id, "path_mismatch",
            f"路径不匹配：该回放绑定 {expected_method} {expected_path}，"
            f"实际请求路径为 {actual_path}（未消耗样本）",
            expected_method=expected_method, expected_path=expected_path,
            actual_method=request.method, actual_path=actual_path,
        )
        return _error(
            "path_mismatch",
            f"路径不匹配：本回放只重放 {expected_method} {expected_path}，"
            f"收到的路径是 {actual_path}",
            404,
            {"expected_method": expected_method,
             "expected_path": expected_path,
             "actual_path": actual_path},
        )

    # 2) Method must match the selected method exactly.
    if request.method != expected_method:
        mgr.record_mismatch(
            replay_id, "method_mismatch",
            f"方法不匹配：该回放只接受 {expected_method}，"
            f"实际收到 {request.method}（未消耗样本）",
            expected_method=expected_method, expected_path=expected_path,
            actual_method=request.method, actual_path=actual_path,
        )
        resp = _error(
            "method_mismatch",
            f"方法不匹配：本回放只接受 {expected_method}，"
            f"实际收到 {request.method}；请用 "
            f"curl -X {expected_method} 或网页试发按钮",
            405,
            {"expected_method": expected_method,
             "expected_path": expected_path,
             "actual_method": request.method},
        )
        resp.headers["Allow"] = expected_method
        return resp

    # 3) Optional bounded wait for a free slot.
    raw_wait = request.args.get("wait_ms", request.args.get("wait", ""))
    if raw_wait == "":
        wait_ms = 0
    else:
        try:
            wait_ms = int(raw_wait)
            if wait_ms < 0:
                raise ValueError
        except ValueError:
            return _error(
                "invalid_wait_parameter",
                f"wait_ms 必须是 0..{MAX_WAIT_MS} 之间的整数（毫秒）",
                400, {"max_wait_ms": MAX_WAIT_MS},
            )
        wait_ms = max(0, min(MAX_WAIT_MS, wait_ms))

    # 4) Admission + atomic sample claim. Rejections consume nothing.
    admission = mgr.admit(replay_id, wait_ms)
    if admission is None:
        return _error("replay_not_found", f"回放 #{replay_id} 不存在", 404)

    if isinstance(admission, Busy):
        if admission.timed_out:
            message = (
                f"回放并发已满（最多 {MAX_IN_FLIGHT} 笔），排队等待 "
                f"{admission.waited_ms}ms（上限 {MAX_WAIT_MS}ms）仍无空位，"
                "本次请求未消耗样本，请稍后重试"
            )
        else:
            message = (
                f"回放并发已满（当前 {admission.active}/{MAX_IN_FLIGHT} 笔在处理），"
                "本次立即拒绝且未消耗样本；请稍后重试，或追加 "
                f"?wait_ms={MAX_WAIT_MS} 等待空位（至多 {MAX_WAIT_MS}ms）"
            )
        resp = _error(
            "replay_busy", message, 429,
            {
                "max_concurrency": MAX_IN_FLIGHT,
                "active": admission.active,
                "waited_ms": admission.waited_ms,
                "wait_timeout": admission.timed_out,
                "wait_ms": wait_ms,
                "retry_hint": f"{request.path}?wait_ms={MAX_WAIT_MS}",
            },
        )
        resp.headers["Retry-After"] = "1"
        return resp

    if isinstance(admission, Exhausted):
        return _error(
            "samples_exhausted",
            f"该回放的 {admission.total} 条匹配样本已全部领出，"
            "无法再回放；可在网页上「再开一个回放」从头开始"
            "（原报表与额度不受影响）",
            409,
            {"total": admission.total, "used": admission.used},
        )

    # 5) Granted: wait the FULL recorded latency, then return the original
    #    status. The slot is released right after the sleep; the claim stays
    #    consumed even if the client already went away.
    grant: Grant = admission
    sample = grant.sample
    recorded_ms = int(sample["latency_ms"])
    waited_ms = 0
    started = time.perf_counter()
    try:
        time.sleep(recorded_ms / 1000.0)
        waited_ms = int((time.perf_counter() - started) * 1000)
    finally:
        mgr.finish(replay_id, grant, waited_ms or recorded_ms)

    body = {
        "ok": True,
        "replay": {
            "id": replay_id,
            "method": expected_method,
            "path": expected_path,
        },
        "sample": {
            "log_id": int(sample["id"]),
            "ts": sample.get("ts"),
            "method": sample.get("method", expected_method),
            "path": sample.get("path", expected_path),
            "status": int(sample["status"]),
            "latency_ms": recorded_ms,
            "upstream": sample.get("upstream"),
            "ordinal": grant.position,
            "total": grant.total,
        },
        "timing": {
            "recorded_latency_ms": recorded_ms,
            "waited_ms": waited_ms,
        },
        "remaining_samples": grant.remaining,
        "message": (
            f"回放命中日志 #{sample['id']}：已等满 {waited_ms}ms"
            f"（记录耗时 {recorded_ms}ms），返回原始 HTTP 状态码 "
            f"{sample['status']}"
        ),
    }
    resp = jsonify(body)
    resp.status_code = int(sample["status"])
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Replay-Id"] = str(replay_id)
    resp.headers["X-Replay-Sample-Log-Id"] = str(sample["id"])
    resp.headers["X-Replay-Sample-Ordinal"] = f"{grant.position}/{grant.total}"
    resp.headers["X-Replay-Waited-Ms"] = str(waited_ms)
    resp.headers["X-Replay-Remaining"] = str(grant.remaining)
    return resp
