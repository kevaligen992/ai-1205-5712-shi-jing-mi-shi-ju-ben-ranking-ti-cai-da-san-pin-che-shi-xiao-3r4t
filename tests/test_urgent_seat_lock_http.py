"""HTTP router integration tests for the urgent seat-lock (M8) endpoints."""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest

_SRC = str(Path(__file__).resolve().parents[1] / "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

from escape_room_rank.server import create_app


class TestUrgentSeatLockHttp(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "seat-http.sqlite3"
        self.dispatch = create_app(db_path=self.db)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _register(self, session_id: str, *, max_party=6, min_party=5, players=4, **extra) -> None:
        status, body = self.dispatch("POST", "/api/v1/escape/seat-sessions", {
            "session_id": session_id,
            "max_party": max_party,
            "min_party": min_party,
            "confirmed_players": players,
            "kickoff_ts": 10_000,
            "now_ts": 1_000,
            **extra,
        })
        self.assertEqual(status, 200, body)
        self.assertEqual(body["status"], "registered")

    def test_lock_idempotency_rejection_and_routes_via_http(self) -> None:
        self._register("ses-http")
        _, r1 = self.dispatch("POST", "/api/v1/escape/seat-locks", {
            "request_id": "http-1", "session_id": "ses-http", "team_id": "t1",
            "party_size": 2, "query_ts": 2_000, "now_ts": 2_000,
        })
        _, r2 = self.dispatch("POST", "/api/v1/escape/seat-locks", {
            "request_id": "http-2", "session_id": "ses-http", "team_id": "t2",
            "party_size": 2, "query_ts": 2_000, "now_ts": 2_001,
        })
        self.assertEqual(r1["status"], "PENDING")
        self.assertEqual(r2["status"], "REJECTED")
        self.assertEqual(r2["reason_code"], "SESSION_FULL")

        # Timeout retry returns the original result and never double-occupies.
        _, r3 = self.dispatch("POST", "/api/v1/escape/seat-locks", {
            "request_id": "http-1", "session_id": "ses-http", "team_id": "t1",
            "party_size": 2, "query_ts": 2_500, "now_ts": 2_500,
        })
        self.assertTrue(r3["duplicate"])
        self.assertEqual(r3["status"], "PENDING")

        # Original result remains queryable by request_id after the timeout.
        status, r4 = self.dispatch("GET", "/api/v1/escape/seat-locks?request_id=http-1", {})
        self.assertEqual(status, 200)
        self.assertEqual(r4["request_id"], "http-1")
        status, missing = self.dispatch("GET", "/api/v1/escape/seat-locks?request_id=nope", {})
        self.assertEqual(status, 404)
        self.assertEqual(missing["error"], "LOCK_NOT_FOUND")

    def test_partial_callback_availability_and_refund_freeze_via_http(self) -> None:
        self._register("ses-frz", min_party=5)
        self.dispatch("POST", "/api/v1/escape/seat-locks", {
            "request_id": "f-1", "session_id": "ses-frz", "team_id": "t1",
            "party_size": 2, "query_ts": 2_000, "now_ts": 2_000,
        })
        status, cb = self.dispatch("POST", "/api/v1/escape/seat-store-callbacks", {
            "report_id": "rep-f", "reported_at": 3_000,
            "items": [{"request_id": "f-1", "result": "LOCK_CONFIRMED", "seats": 2}],
        })
        self.assertEqual(status, 200)
        self.assertEqual(cb["applied"], ["f-1"])
        # Replaying the same partial report is deduplicated.
        _, cb2 = self.dispatch("POST", "/api/v1/escape/seat-store-callbacks", {
            "report_id": "rep-f", "reported_at": 3_000,
            "items": [{"request_id": "f-1", "result": "LOCK_CONFIRMED", "seats": 2}],
        })
        self.assertTrue(cb2["deduplicated"])

        _, full = self.dispatch("POST", "/api/v1/escape/seat-availability", {
            "session_ids": ["ses-frz"], "party_size": 1,
        })
        self.assertEqual(full["rejected"][0]["reason_code"], "SESSION_FULL")

        _, refund = self.dispatch("POST", "/api/v1/escape/seat-refunds", {
            "request_id": "f-1", "now_ts": 4_000,
        })
        self.assertEqual(refund["status"], "REFUNDED")
        self.assertEqual(refund["remaining_seats"], 2)

        # A late headcount feed (5 players) cannot rewrite frozen seats/gap verdict.
        self._register("ses-frz", min_party=5, players=5)
        _, after = self.dispatch("POST", "/api/v1/escape/seat-availability", {
            "session_ids": ["ses-frz"], "party_size": 1,
        })
        row = after["recommendable"][0]
        self.assertTrue(row["refund_frozen"])
        self.assertEqual(row["remaining_seats"], 2)
        self.assertEqual(row["seats_needed_to_form"], 1)  # 5 min - 4 frozen players

    def test_unsynced_headcount_and_refund_rejection_over_http(self) -> None:
        self._register("ses-u", max_party=8, min_party=4, players=3, headcount_synced=False)
        _, withheld = self.dispatch("POST", "/api/v1/escape/seat-availability", {
            "session_ids": ["ses-u"], "party_size": 2,
        })
        self.assertEqual(withheld["rejected"][0]["reason_code"], "STORE_SYNC_UNKNOWN")

        self._register("ses-rr", max_party=6, min_party=4, players=3)
        self.dispatch("POST", "/api/v1/escape/seat-locks", {
            "request_id": "rr-1", "session_id": "ses-rr", "team_id": "t",
            "party_size": 2, "query_ts": 2_000, "now_ts": 2_000,
        })
        self.dispatch("POST", "/api/v1/escape/seat-store-callbacks", {
            "report_id": "rep-rr", "reported_at": 3_000,
            "items": [{"request_id": "rr-1", "result": "LOCK_CONFIRMED", "seats": 2}],
        })
        status, rejected_refund = self.dispatch("POST", "/api/v1/escape/seat-store-callbacks", {
            "report_id": "rep-rr-ref", "reported_at": 4_000, "callback_kind": "REFUND",
            "items": [{"request_id": "rr-1", "result": "REFUND_REJECTED", "note": "cutoff"}],
        })
        self.assertEqual(status, 200)
        self.assertEqual(rejected_refund["status"], "HELD")
        self.assertEqual(rejected_refund["seats_released"], 0)

    def test_routes_index_advertises_seat_endpoints(self) -> None:
        status, body = self.dispatch("GET", "/routes", {})
        self.assertEqual(status, 200)
        paths = {row["path"] for row in body["routes"]}
        for expected in (
            "/api/v1/escape/seat-sessions",
            "/api/v1/escape/seat-locks",
            "/api/v1/escape/seat-store-callbacks",
            "/api/v1/escape/seat-refunds",
            "/api/v1/escape/seat-availability",
        ):
            self.assertIn(expected, paths)


if __name__ == "__main__":
    unittest.main()
