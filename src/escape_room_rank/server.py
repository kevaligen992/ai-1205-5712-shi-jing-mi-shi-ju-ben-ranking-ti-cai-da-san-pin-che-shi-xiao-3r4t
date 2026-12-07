"""Pure stdlib ThreadingHTTPServer and testable router for escape_room_rank."""

from __future__ import annotations

import argparse
import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

from escape_room_rank.carpool_gap_urgency import CarpoolRuleCandidate, CarpoolSessionSnapshot
from escape_room_rank.core import EscapeRankError, ValidationError
from escape_room_rank.escape_rank_registry import PolicyPatchRequest
from escape_room_rank.gm_slot_quota import BranchDemand, SessionQuotaCandidate
from escape_room_rank.repeat_play_penalizer import ChannelSignalCandidate
from escape_room_rank.theme_sliding_spread import ThemeCandidate
from escape_room_rank.urgent_seat_lock import (
    SeatLockRequest,
    SeatSessionCapacity,
    StoreCallbackItem,
    StoreCallbackReport,
    UrgentSeatLockService,
)

from .pipeline import EscapeRankPipeline, parse_candidate_list, parse_player_profile

ROUTE_INDEX: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and policy stamp"},
    {"method": "GET", "path": "/routes", "summary": "JSON route catalog"},
    {"method": "POST", "path": "/api/v1/escape/thrill-score", "summary": "M1 thrill scoring + OOD gate"},
    {"method": "POST", "path": "/api/v1/escape/carpool-urgency", "summary": "M2 carpool window + rule arbitration"},
    {"method": "POST", "path": "/api/v1/escape/theme-spread", "summary": "M3 MMR sliding-window diversity"},
    {"method": "POST", "path": "/api/v1/escape/gm-quota", "summary": "M4 Hamilton GM/branch slot allocator"},
    {"method": "POST", "path": "/api/v1/escape/fatigue-debias", "summary": "M5 IPS debiasing & fatigue decay"},
    {"method": "POST", "path": "/api/v1/escape/rank", "summary": "End-to-end 6-stage weekend reranking"},
    {"method": "GET", "path": "/api/v1/escape/policy", "summary": "M6 active policy edition & history"},
    {"method": "POST", "path": "/api/v1/escape/policy/publish", "summary": "M6 publish policy & invalidate caches"},
    {"method": "POST", "path": "/api/v1/escape/policy/rollback", "summary": "M6 rollback policy edition"},
    {"method": "GET", "path": "/api/v1/escape/traces", "summary": "M7 rerank trace & ablation summary"},
    {"method": "POST", "path": "/api/v1/escape/seat-sessions", "summary": "M8 register authoritative session capacity/headcount"},
    {"method": "POST", "path": "/api/v1/escape/seat-locks", "summary": "M8 urgent carpool idempotent seat locking"},
    {"method": "GET", "path": "/api/v1/escape/seat-locks", "summary": "M8 re-query original lock result after timeout"},
    {"method": "POST", "path": "/api/v1/escape/seat-store-callbacks", "summary": "M8 partial store lock/refund callback reconciliation"},
    {"method": "POST", "path": "/api/v1/escape/seat-refunds", "summary": "M8 confirm refund and freeze late headcount"},
    {"method": "POST", "path": "/api/v1/escape/seat-availability", "summary": "M8 weekend bookable sessions & reject reasons"},
)


class EscapeRankRouter:
    """Stateless-interface HTTP dispatcher wrapping EscapeRankPipeline for unit & live tests."""

    def __init__(self, db_path: str | Path | None = None, policy_path: str | Path | None = None) -> None:
        self.pipeline = EscapeRankPipeline(db_path=db_path, policy_path=policy_path)
        # Shares the same SQLite WAL file so seat locks survive alongside policy/trace state.
        self.seat_locks = UrgentSeatLockService(db_path=db_path)

    def dispatch(self, method: str, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        clean_method = method.upper()
        clean_path = path.split("?", 1)[0]
        body = payload or {}

        try:
            if clean_method == "GET" and clean_path == "/healthz":
                stamp = self.pipeline.registry.current_stamp()
                return HTTPStatus.OK, {"status": "ok", "policy_stamp": stamp.to_dict()}

            if clean_method == "GET" and clean_path == "/routes":
                return HTTPStatus.OK, {"routes": list(ROUTE_INDEX)}

            if clean_method == "GET" and clean_path == "/api/v1/escape/policy":
                return HTTPStatus.OK, {
                    "active": self.pipeline.registry.current_edition().to_dict(),
                    "history": self.pipeline.registry.history(),
                    "propagation_events": self.pipeline.registry.propagation_events(),
                }

            if clean_method == "GET" and clean_path == "/api/v1/escape/traces":
                return HTTPStatus.OK, self.pipeline.trace_vault.summarize().to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/thrill-score":
                player = parse_player_profile(body["player"])
                cands = parse_candidate_list(body.get("candidates", []))
                return HTTPStatus.OK, self.pipeline.thrill_scorer.score_candidates(player, cands).to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/carpool-urgency":
                self.pipeline.sync_active_policy()
                snaps = [
                    CarpoolSessionSnapshot(
                        session_id=str(s["session_id"]),
                        open_ts=int(s["open_ts"]),
                        kickoff_ts=int(s["kickoff_ts"]),
                        query_ts=int(s["query_ts"]),
                        min_party=int(s["min_party"]),
                        max_party=int(s["max_party"]),
                        current_players=int(s["current_players"]),
                        party_size=int(s["party_size"]),
                        matched_rules=tuple(
                            CarpoolRuleCandidate(
                                rule_id=str(r["rule_id"]),
                                rule_kind=str(r["rule_kind"]),
                                boost_delta=float(r.get("boost_delta", 0.0)),
                                blocks_booking=bool(r.get("blocks_booking", False)),
                            )
                            for r in (s.get("matched_rules") or [])
                        ),
                    )
                    for s in body.get("sessions", [])
                ]
                return HTTPStatus.OK, {
                    "decisions": [d.to_dict() for d in self.pipeline.carpool_urgency.evaluate_batch(snaps)]
                }

            if clean_method == "POST" and clean_path == "/api/v1/escape/theme-spread":
                self.pipeline.sync_active_policy()
                pool = [
                    ThemeCandidate(
                        session_id=str(c["session_id"]),
                        room_id=str(c.get("room_id") or c["session_id"]),
                        title=str(c.get("title") or c["session_id"]),
                        theme=str(c["theme"]),
                        branch_id=str(c["branch_id"]),
                        horror_level=float(c.get("horror_level", 2.5)),
                        utility_score=float(c["utility_score"]),
                        relevance_label=int(c.get("relevance_label", 0)),
                    )
                    for c in body.get("candidates", [])
                ]
                plan = self.pipeline.theme_spread.rerank(pool, top_k=body.get("top_k"))
                return HTTPStatus.OK, plan.to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/gm-quota":
                self.pipeline.sync_active_policy()
                demands = [
                    BranchDemand(
                        branch_id=str(d["branch_id"]),
                        demand_weight=float(d["demand_weight"]),
                        max_capacity=int(d.get("max_capacity", 999)),
                    )
                    for d in body.get("demands", [])
                ]
                sessions = [
                    SessionQuotaCandidate(
                        session_id=str(s["session_id"]),
                        branch_id=str(s["branch_id"]),
                        gm_id=str(s["gm_id"]),
                        kickoff_ts=int(s["kickoff_ts"]),
                        duration_minutes=int(s["duration_minutes"]),
                    )
                    for s in body.get("sessions", [])
                ]
                plan = self.pipeline.gm_quota.allocate_and_admit(
                    demands=demands,
                    ordered_sessions=sessions,
                    total_slots=int(body["total_slots"]),
                )
                return HTTPStatus.OK, plan.to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/fatigue-debias":
                items = [
                    ChannelSignalCandidate(
                        session_id=str(c["session_id"]),
                        room_id=str(c.get("room_id") or c["session_id"]),
                        thrill_signal=float(c["thrill_signal"]),
                        carpool_signal=float(c["carpool_signal"]),
                        historical_ctr=float(c["historical_ctr"]),
                        display_position=int(c["display_position"]),
                        exposure_count_24h=int(c.get("exposure_count_24h", 0)),
                        hours_since_last_exposure=float(c.get("hours_since_last_exposure", 24.0)),
                        already_played=bool(c.get("already_played", False)),
                    )
                    for c in body.get("candidates", [])
                ]
                return HTTPStatus.OK, self.pipeline.fatigue_penalizer.fuse_channels(items).to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/rank":
                player = parse_player_profile(body["player"])
                cands = parse_candidate_list(body.get("candidates", []))
                result = self.pipeline.rank_weekend_sessions(
                    request_id=str(body.get("request_id") or "api-rank"),
                    player=player,
                    candidates=cands,
                    query_ts=int(body["query_ts"]),
                    total_slots=body.get("total_slots"),
                    top_k=body.get("top_k"),
                )
                return HTTPStatus.OK, result

            if clean_method == "POST" and clean_path == "/api/v1/escape/policy/publish":
                patch = PolicyPatchRequest(
                    edition_id=str(body["edition_id"]),
                    expected_version_seq=body.get("expected_version_seq"),
                    theme_spread_window=body.get("theme_spread_window"),
                    mmr_lambda=body.get("mmr_lambda"),
                    carpool_needs_one_boost=body.get("carpool_needs_one_boost"),
                    carpool_urgent_minutes=body.get("carpool_urgent_minutes"),
                    thrill_temperature=body.get("thrill_temperature"),
                    top_k=body.get("top_k"),
                    reason=str(body.get("reason", "api_publish")),
                    timestamp=int(body.get("timestamp", 1733400300)),
                )
                return HTTPStatus.OK, self.pipeline.publish_policy(patch)

            if clean_method == "POST" and clean_path == "/api/v1/escape/policy/rollback":
                target = str(body["target_edition_id"])
                ts = int(body.get("timestamp", 1733400600))
                return HTTPStatus.OK, self.pipeline.rollback_policy(target, timestamp=ts)

            if clean_method == "POST" and clean_path == "/api/v1/escape/seat-sessions":
                capacity = SeatSessionCapacity(
                    session_id=str(body["session_id"]),
                    max_party=int(body["max_party"]),
                    min_party=int(body["min_party"]),
                    confirmed_players=int(body["confirmed_players"]),
                    kickoff_ts=int(body.get("kickoff_ts", 0)),
                )
                self.seat_locks.register_session(
                    capacity,
                    now_ts=int(body.get("now_ts", 1733400000)),
                    headcount_synced=bool(body.get("headcount_synced", True)),
                )
                return HTTPStatus.OK, {"status": "registered", "session": capacity.to_dict()}

            if clean_method == "POST" and clean_path == "/api/v1/escape/seat-locks":
                request = SeatLockRequest(
                    request_id=str(body["request_id"]),
                    session_id=str(body["session_id"]),
                    team_id=str(body["team_id"]),
                    party_size=int(body["party_size"]),
                    query_ts=int(body["query_ts"]),
                    expected_max_party=body.get("expected_max_party"),
                )
                result = self.seat_locks.urgent_lock(
                    request,
                    now_ts=int(body.get("now_ts", body["query_ts"])),
                    enforce_kickoff=bool(body.get("enforce_kickoff", True)),
                )
                return HTTPStatus.OK, result.to_dict()

            if clean_method == "GET" and clean_path == "/api/v1/escape/seat-locks":
                from urllib.parse import parse_qs

                query = parse_qs(path.split("?", 1)[1]) if "?" in path else {}
                request_id = str(body.get("request_id") or query.get("request_id", [""])[0])
                result = self.seat_locks.fetch_lock(request_id)
                if result is None:
                    return HTTPStatus.NOT_FOUND, {
                        "error": "LOCK_NOT_FOUND",
                        "request_id": request_id,
                    }
                return HTTPStatus.OK, result.to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/seat-store-callbacks":
                items = [
                    StoreCallbackItem(
                        request_id=str(i["request_id"]),
                        result=str(i["result"]),
                        seats=int(i.get("seats", 0)),
                        note=str(i.get("note", "")),
                    )
                    for i in body.get("items", [])
                ]
                kind = str(body.get("callback_kind", "LOCK"))
                report = StoreCallbackReport(
                    report_id=str(body["report_id"]),
                    items=tuple(items),
                    reported_at=int(body.get("reported_at", 1733400300)),
                )
                if kind == "REFUND" and len(items) == 1:
                    out = self.seat_locks.ingest_refund_callback(
                        items[0], now_ts=report.reported_at
                    )
                    return HTTPStatus.OK, out.to_dict()
                receipt = self.seat_locks.ingest_store_report(report)
                return HTTPStatus.OK, receipt

            if clean_method == "POST" and clean_path == "/api/v1/escape/seat-refunds":
                out = self.seat_locks.confirm_refund(
                    str(body["request_id"]),
                    now_ts=int(body.get("now_ts", 1733400600)),
                )
                return HTTPStatus.OK, out.to_dict()

            if clean_method == "POST" and clean_path == "/api/v1/escape/seat-availability":
                session_ids = [str(s) for s in body.get("session_ids", [])]
                party_size = int(body.get("party_size", 1))
                return HTTPStatus.OK, self.seat_locks.weekend_availability(
                    session_ids, party_size=party_size
                )

            return HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": clean_path}
        except KeyError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "MISSING_FIELD", "message": f"Missing field: {exc}"}
        except ValidationError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": exc.code, "message": exc.message}
        except EscapeRankError as exc:
            return HTTPStatus.CONFLICT, {"error": exc.code, "message": exc.message}
        except (TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "INVALID_INPUT", "message": str(exc)}


def create_app(
    db_path: str | Path | None = None,
    policy_path: str | Path | None = None,
) -> Callable[[str, str, dict[str, Any] | None], tuple[int, dict[str, Any]]]:
    """Create testable HTTP dispatch callable without binding a network port."""
    router = EscapeRankRouter(db_path=db_path, policy_path=policy_path)
    return router.dispatch


def make_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str | Path | None = None,
    policy_path: str | Path | None = None,
) -> ThreadingHTTPServer:
    """Create ThreadingHTTPServer bound to host:port using EscapeRankRouter."""
    router = EscapeRankRouter(db_path=db_path, policy_path=policy_path)

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status, res = router.dispatch("GET", self.path, None)
            self._send_json(status, res)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                payload = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "BAD_JSON", "message": str(exc)})
                return
            status, res = router.dispatch("POST", self.path, payload)
            self._send_json(status, res)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((host, port), _Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="Escape Room Rank HTTP Server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", default=os.environ.get("ESCAPE_RANK_DB"))
    parser.add_argument(
        "--policy",
        default=os.environ.get("ESCAPE_POLICY_PATH", str(Path(__file__).resolve().parents[2] / "configs" / "escape_policy.json")),
    )
    args = parser.parse_args()
    server = make_http_server(host=args.host, port=args.port, db_path=args.db, policy_path=args.policy)
    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
