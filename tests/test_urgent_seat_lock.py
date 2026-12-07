"""Unit tests for urgent_seat_lock: concurrency cap, idempotency, reconciliation, freeze."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import tempfile
import threading
import unittest

_SRC = str(Path(__file__).resolve().parents[1] / "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

from escape_room_rank.core import ValidationError
from escape_room_rank.urgent_seat_lock import (
    CB_LOCK_CONFIRMED,
    CB_LOCK_REJECTED,
    CB_REFUND_CONFIRMED,
    CB_REFUND_REJECTED,
    LOCK_HELD,
    LOCK_PENDING,
    LOCK_REJECTED,
    LOCK_REFUNDED,
    RC_AVAILABLE,
    RC_DUPLICATE_REQUEST_MISMATCH,
    RC_LOCK_STATE_CONFLICT,
    RC_OUTSIDE_WINDOW,
    RC_PARTY_TOO_LARGE,
    RC_REFUND_FROZEN,
    RC_SESSION_FULL,
    RC_STORE_SYNC_UNKNOWN,
    SeatLockRequest,
    SeatSessionCapacity,
    StoreCallbackItem,
    StoreCallbackReport,
    UrgentSeatLockService,
)
from escape_room_rank.urgent_seat_lock.seat_guard import (
    evaluate_availability,
    freeze_after_refund,
    ledger_totals,
)


def _service() -> tuple[UrgentSeatLockService, Path]:
    tmp = tempfile.TemporaryDirectory()
    db = Path(tmp.name) / "seat.sqlite3"
    svc = UrgentSeatLockService(db_path=db)
    return svc, db


class TestUrgentSeatLock(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "seat.sqlite3"
        self.svc = UrgentSeatLockService(db_path=self.db)
        # 6-seat room, 4 already seated -> 2 physical seats remaining.
        self.svc.register_session(
            SeatSessionCapacity(
                session_id="ses-a",
                max_party=6,
                min_party=4,
                confirmed_players=4,
                kickoff_ts=10_000,
            ),
            now_ts=1_000,
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    # ------------------------------------------------------- R4: concurrency cap

    def test_two_teams_racing_last_seats_never_exceed_capacity(self) -> None:
        """Two teams concurrently grabbing the final 2 seats cannot oversell the session."""
        barrier = threading.Barrier(2)

        def race(team_id: str):
            barrier.wait()
            return self.svc.urgent_lock(
                SeatLockRequest(
                    request_id=f"req-{team_id}",
                    session_id="ses-a",
                    team_id=team_id,
                    party_size=2,
                    query_ts=2_000,
                ),
                now_ts=2_000,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(race, ["team-1", "team-2"]))

        statuses = sorted(r.status for r in results)
        self.assertEqual(statuses, [LOCK_PENDING, LOCK_REJECTED])
        winner = next(r for r in results if r.status == LOCK_PENDING)
        loser = next(r for r in results if r.status == LOCK_REJECTED)
        # Winner's receipt already accounts for its own PENDING seats.
        self.assertEqual(winner.remaining_seats, 0)
        self.assertEqual(loser.reason_code, RC_SESSION_FULL)

        # Ledger invariant: consumed seats (HELD+PENDING) never exceed the physical cap.
        avail = self.svc.session_availability("ses-a", party_size=1)
        self.assertEqual(avail.remaining_seats, 2)  # PENDING not yet confirmed by store
        self.assertEqual(avail.locked_seats, 0)
        self.assertEqual(avail.held_pending_confirmation, 2)
        self.assertLessEqual(
            avail.locked_seats + avail.held_pending_confirmation,
            6 - 4,
        )
        self.assertFalse(avail.bookable)  # PENDING claims reserved, no oversell

    def test_sequential_locks_sum_within_capacity_and_full_session_rejects(self) -> None:
        r1 = self.svc.urgent_lock(
            SeatLockRequest("r1", "ses-a", "t1", 1, query_ts=2_000), now_ts=2_000
        )
        r2 = self.svc.urgent_lock(
            SeatLockRequest("r2", "ses-a", "t2", 1, query_ts=2_000), now_ts=2_001
        )
        r3 = self.svc.urgent_lock(
            SeatLockRequest("r3", "ses-a", "t3", 1, query_ts=2_000), now_ts=2_002
        )
        self.assertEqual(r1.status, LOCK_PENDING)
        self.assertEqual(r2.status, LOCK_PENDING)
        self.assertEqual(r3.status, LOCK_REJECTED)
        self.assertEqual(r3.reason_code, RC_SESSION_FULL)

    def test_party_larger_than_physical_capacity_rejected(self) -> None:
        # ses-a has only 2 physical seats left; a 3-person party can never fit.
        res = self.svc.urgent_lock(
            SeatLockRequest("big", "ses-a", "t-big", 3, query_ts=2_000), now_ts=2_000
        )
        self.assertEqual(res.status, LOCK_REJECTED)
        self.assertEqual(res.reason_code, RC_PARTY_TOO_LARGE)
        # Rejected order consumes no seats.
        self.assertEqual(res.seats_held, 0)

    def test_kickoff_boundary_closes_urgent_locking(self) -> None:
        """At query_ts == kickoff_ts the half-open urgent window is closed (停推/锁场)."""
        # Separate session so the in-window control lock does not exhaust the shared one.
        self.svc.register_session(
            SeatSessionCapacity("ses-k", max_party=6, min_party=4, confirmed_players=4, kickoff_ts=10_000),
            now_ts=1_000,
        )
        with self.assertRaises(ValidationError) as ctx:
            self.svc.urgent_lock(
                SeatLockRequest("late", "ses-k", "t-late", 1, query_ts=10_000),
                now_ts=10_000,
            )
        self.assertEqual(ctx.exception.code, RC_OUTSIDE_WINDOW)
        inside = self.svc.urgent_lock(
            SeatLockRequest("ok", "ses-k", "t-ok", 1, query_ts=9_999),
            now_ts=9_999,
        )
        self.assertEqual(inside.status, LOCK_PENDING)

    # ------------------------------------------------- R5: idempotent timeout retry

    def test_timeout_retry_returns_original_result_without_double_occupy(self) -> None:
        first = self.svc.urgent_lock(
            SeatLockRequest("idem-1", "ses-a", "team-x", 2, query_ts=2_000),
            now_ts=2_000,
        )
        # Simulated timeout: same request_id retried after the caller gave up waiting.
        retry = self.svc.urgent_lock(
            SeatLockRequest("idem-1", "ses-a", "team-x", 2, query_ts=2_050),
            now_ts=2_050,
        )
        self.assertTrue(retry.duplicate)
        self.assertEqual(retry.status, first.status)
        self.assertEqual(retry.seats_held, first.seats_held)
        self.assertEqual(retry.request_id, "idem-1")

        # Only one order exists; total consumed seats equal one party, not two.
        avail = self.svc.session_availability("ses-a", party_size=1)
        self.assertEqual(avail.locked_seats + avail.held_pending_confirmation, 2)
        self.assertEqual(avail.remaining_seats, 2)  # PENDING seats not yet store-confirmed

        # The original result stays queryable even without re-submitting the payload.
        fetched = self.svc.fetch_lock("idem-1")
        self.assertIsNotNone(fetched)
        assert fetched is not None
        self.assertEqual(fetched.status, LOCK_PENDING)
        self.assertEqual(fetched.party_size, 2)

    def test_retry_with_mismatched_payload_is_rejected(self) -> None:
        self.svc.urgent_lock(
            SeatLockRequest("idem-2", "ses-a", "team-x", 1, query_ts=2_000),
            now_ts=2_000,
        )
        with self.assertRaises(ValidationError) as ctx:
            self.svc.urgent_lock(
                SeatLockRequest("idem-2", "ses-a", "team-x", 2, query_ts=2_050),
                now_ts=2_050,
            )
        self.assertEqual(ctx.exception.code, RC_DUPLICATE_REQUEST_MISMATCH)

    def test_rejected_lock_retry_still_rejected_and_holds_no_seats(self) -> None:
        # Fill the room first.
        self.svc.urgent_lock(
            SeatLockRequest("fill", "ses-a", "t", 2, query_ts=2_000), now_ts=2_000
        )
        rejected = self.svc.urgent_lock(
            SeatLockRequest("no-seat", "ses-a", "t2", 1, query_ts=2_000), now_ts=2_001
        )
        self.assertEqual(rejected.status, LOCK_REJECTED)
        again = self.svc.urgent_lock(
            SeatLockRequest("no-seat", "ses-a", "t2", 1, query_ts=2_100), now_ts=2_100
        )
        self.assertTrue(again.duplicate)
        self.assertEqual(again.status, LOCK_REJECTED)
        self.assertEqual(again.seats_held, 0)

    # --------------------------------------------- R3: partial store reconciliation

    def test_partial_store_callback_leaves_missing_orders_pending(self) -> None:
        """Store only confirms one of two locks; the unknown one keeps consuming seats."""
        self.svc.urgent_lock(
            SeatLockRequest("lock-1", "ses-a", "t1", 1, query_ts=2_000), now_ts=2_000
        )
        self.svc.urgent_lock(
            SeatLockRequest("lock-2", "ses-a", "t2", 1, query_ts=2_000), now_ts=2_001
        )
        report = StoreCallbackReport(
            report_id="rep-1",
            items=(
                StoreCallbackItem(request_id="lock-1", result=CB_LOCK_CONFIRMED, seats=1),
            ),
            reported_at=3_000,
        )
        receipt = self.svc.ingest_store_report(report)
        self.assertEqual(receipt["applied"], ["lock-1"])

        held = self.svc.fetch_lock("lock-1")
        pending = self.svc.fetch_lock("lock-2")
        assert held is not None and pending is not None
        self.assertEqual(held.status, LOCK_HELD)
        self.assertEqual(pending.status, LOCK_PENDING)

        # One HELD + one PENDING: locked_seats counts only HELD, pending is broken out.
        avail = self.svc.session_availability("ses-a", party_size=1)
        self.assertEqual(avail.locked_seats, 1)
        self.assertEqual(avail.held_pending_confirmation, 1)
        self.assertEqual(avail.locked_seats + avail.held_pending_confirmation, 2)
        self.assertFalse(avail.bookable)

    def test_store_rejection_releases_seats_and_reopens_recommendation(self) -> None:
        self.svc.register_session(
            SeatSessionCapacity("ses-b", max_party=6, min_party=4, confirmed_players=2),
            now_ts=1_000,
        )
        self.svc.urgent_lock(
            SeatLockRequest("b1", "ses-b", "t1", 2, query_ts=2_000), now_ts=2_000
        )
        self.svc.urgent_lock(
            SeatLockRequest("b2", "ses-b", "t2", 2, query_ts=2_000), now_ts=2_001
        )
        # Physical seats = 4; both PENDING locks reserve them -> not bookable meanwhile,
        # while remaining_seats still shows 4 (nothing store-confirmed yet).
        interim = self.svc.session_availability("ses-b", party_size=1)
        self.assertFalse(interim.bookable)
        self.assertEqual(interim.remaining_seats, 4)
        self.assertEqual(interim.held_pending_confirmation, 4)

        self.svc.ingest_store_report(
            StoreCallbackReport(
                report_id="rep-b",
                items=(StoreCallbackItem("b2", CB_LOCK_REJECTED, seats=2, note="overbook"),),
                reported_at=3_000,
            )
        )
        avail = self.svc.session_availability("ses-b", party_size=2)
        self.assertTrue(avail.bookable)
        # Physical pool 4: b1 stays PENDING (unconfirmed, not deducted from remaining_seats)
        # while b2's rejected reservation frees the effective bookable pool again.
        self.assertEqual(avail.remaining_seats, 4)
        self.assertEqual(avail.held_pending_confirmation, 2)
        self.assertEqual(avail.reason_code, RC_AVAILABLE)

    def test_duplicate_report_is_deduplicated(self) -> None:
        self.svc.urgent_lock(
            SeatLockRequest("d1", "ses-a", "t1", 1, query_ts=2_000), now_ts=2_000
        )
        item = StoreCallbackItem("d1", CB_LOCK_CONFIRMED, seats=1)
        first = self.svc.ingest_store_report(
            StoreCallbackReport(report_id="rep-d", items=(item,), reported_at=3_000)
        )
        second = self.svc.ingest_store_report(
            StoreCallbackReport(report_id="rep-d", items=(item,), reported_at=3_000)
        )
        self.assertFalse(first["deduplicated"])
        self.assertTrue(second["deduplicated"])

    def test_unsynced_headcount_session_is_not_recommended(self) -> None:
        """人数没同步的场次不能给出兑不了的座位 -> withheld with explicit reason."""
        self.svc.register_session(
            SeatSessionCapacity("ses-c", max_party=8, min_party=4, confirmed_players=3),
            now_ts=1_000,
            headcount_synced=False,
        )
        avail = self.svc.session_availability("ses-c", party_size=2)
        self.assertFalse(avail.bookable)
        self.assertEqual(avail.reason_code, RC_STORE_SYNC_UNKNOWN)

        split = self.svc.weekend_availability(["ses-c"], party_size=2)
        self.assertEqual(split["recommendable"], [])
        self.assertEqual(split["rejected"][0]["reason_code"], RC_STORE_SYNC_UNKNOWN)

        # Once the headcount feed syncs, the same seats become recommendable.
        self.svc.mark_headcount_sync("ses-c", synced=True, now_ts=2_000)
        self.assertTrue(self.svc.session_availability("ses-c", party_size=2).bookable)

    # --------------------------------------------- R1/R2: availability & reasons

    def test_weekend_availability_returns_bookable_and_reason_partition(self) -> None:
        # Fresh service: ses-a from setUp still has its 2 physical seats available here.
        self.svc.register_session(
            SeatSessionCapacity("ses-full", max_party=4, min_party=4, confirmed_players=4),
            now_ts=1_000,
        )
        self.svc.register_session(
            SeatSessionCapacity("ses-open", max_party=6, min_party=4, confirmed_players=3),
            now_ts=1_000,
        )
        split = self.svc.weekend_availability(
            ["ses-a", "ses-full", "ses-open", "ses-missing"], party_size=2
        )
        ids_ok = {row["session_id"] for row in split["recommendable"]}
        ids_no = {row["session_id"]: row["reason_code"] for row in split["rejected"]}
        self.assertEqual(ids_ok, {"ses-a", "ses-open"})
        self.assertEqual(ids_no["ses-full"], RC_SESSION_FULL)
        self.assertNotIn("ses-missing", ids_no)  # unknown sessions skipped, never crash

    def test_formation_gap_reflects_real_headcount(self) -> None:
        self.svc.register_session(
            SeatSessionCapacity("ses-gap", max_party=6, min_party=5, confirmed_players=4),
            now_ts=1_000,
        )
        avail = self.svc.session_availability("ses-gap", party_size=1)
        self.assertEqual(avail.seats_needed_to_form, 1)  # 缺一成团
        self.assertTrue(avail.bookable)

    # ------------------------------------------------------- R6: refund freeze

    def test_confirmed_refund_releases_seats_then_freezes_late_headcount(self) -> None:
        self.svc.register_session(
            SeatSessionCapacity("ses-r", max_party=6, min_party=4, confirmed_players=3),
            now_ts=1_000,
        )
        lock = self.svc.urgent_lock(
            SeatLockRequest("r-lock", "ses-r", "team-r", 2, query_ts=2_000), now_ts=2_000
        )
        self.assertEqual(lock.status, LOCK_PENDING)
        self.svc.ingest_store_report(
            StoreCallbackReport(
                report_id="rep-r",
                items=(StoreCallbackItem("r-lock", CB_LOCK_CONFIRMED, seats=2),),
                reported_at=3_000,
            )
        )
        before = self.svc.session_availability("ses-r", party_size=1)
        self.assertEqual(before.remaining_seats, 1)  # 6 - 3 players - 2 held

        refund = self.svc.confirm_refund("r-lock", now_ts=4_000)
        self.assertEqual(refund.status, LOCK_REFUNDED)
        self.assertEqual(refund.seats_released, 2)
        self.assertEqual(refund.remaining_seats, 3)  # 6 - 3 players, lock released

        # Late headcount feed (e.g. store reports 5 players) must NOT rewrite the verdict.
        self.svc.register_session(
            SeatSessionCapacity("ses-r", max_party=6, min_party=4, confirmed_players=5),
            now_ts=5_000,
        )
        after = self.svc.session_availability("ses-r", party_size=1)
        self.assertTrue(after.refund_frozen)
        self.assertEqual(after.remaining_seats, 3)  # stays anchored to refund-time snapshot
        self.assertEqual(after.seats_needed_to_form, 1)  # 4 - 3 frozen players, unchanged

        events = self.svc.audit_events(request_id="-")
        kinds = [e["event_kind"] for e in events]
        self.assertIn("STALE_HEADCOUNT_IGNORED", kinds)

    def test_refund_callback_rejection_keeps_seats_held(self) -> None:
        self.svc.register_session(
            SeatSessionCapacity("ses-rr", max_party=6, min_party=4, confirmed_players=3),
            now_ts=1_000,
        )
        self.svc.urgent_lock(
            SeatLockRequest("rr-lock", "ses-rr", "t", 2, query_ts=2_000), now_ts=2_000
        )
        self.svc.ingest_store_report(
            StoreCallbackReport(
                report_id="rep-rr",
                items=(StoreCallbackItem("rr-lock", CB_LOCK_CONFIRMED, seats=2),),
                reported_at=3_000,
            )
        )
        out = self.svc.ingest_refund_callback(
            StoreCallbackItem("rr-lock", CB_REFUND_REJECTED, note="cutoff passed"),
            now_ts=4_000,
        )
        self.assertEqual(out.status, LOCK_HELD)
        self.assertEqual(out.seats_released, 0)
        self.assertEqual(out.reason_code, RC_LOCK_STATE_CONFLICT)
        # Seats remain occupied.
        self.assertEqual(
            self.svc.session_availability("ses-rr", party_size=1).remaining_seats, 1
        )

    def test_refund_idempotent_and_requires_held_state(self) -> None:
        self.svc.register_session(
            SeatSessionCapacity("ses-ri", max_party=6, min_party=4, confirmed_players=3),
            now_ts=1_000,
        )
        self.svc.urgent_lock(
            SeatLockRequest("ri-lock", "ses-ri", "t", 1, query_ts=2_000), now_ts=2_000
        )
        # PENDING (not yet store-confirmed) cannot be refunded.
        with self.assertRaises(ValidationError) as ctx:
            self.svc.confirm_refund("ri-lock", now_ts=3_000)
        self.assertEqual(ctx.exception.code, RC_LOCK_STATE_CONFLICT)

        self.svc.ingest_store_report(
            StoreCallbackReport(
                report_id="rep-ri",
                items=(StoreCallbackItem("ri-lock", CB_LOCK_CONFIRMED, seats=1),),
                reported_at=3_500,
            )
        )
        first = self.svc.confirm_refund("ri-lock", now_ts=4_000)
        second = self.svc.confirm_refund("ri-lock", now_ts=4_500)
        self.assertFalse(first.duplicate)
        self.assertTrue(second.duplicate)
        self.assertEqual(second.seats_released, 0)

    # ------------------------------------------------------- pure-function guards

    def test_pure_availability_and_freeze_helpers(self) -> None:
        cap = SeatSessionCapacity("ses-p", max_party=6, min_party=5, confirmed_players=4)
        avail = evaluate_availability(
            cap,
            locked_seats=2,
            pending_seats=0,
            party_size=1,
            data_freshness_ts=1_000,
        )
        # physical 2 remaining, 2 HELD seats consuming them -> full
        self.assertEqual(avail.remaining_seats, 0)
        self.assertFalse(avail.bookable)
        self.assertEqual(avail.reason_code, RC_SESSION_FULL)

        pending_view = evaluate_availability(
            cap,
            locked_seats=1,
            pending_seats=1,
            party_size=1,
            data_freshness_ts=1_000,
        )
        # remaining_seats deducts only HELD; PENDING is broken out and blocks booking.
        self.assertEqual(pending_view.remaining_seats, 1)
        self.assertEqual(pending_view.held_pending_confirmation, 1)
        self.assertFalse(pending_view.bookable)

        unsynced = evaluate_availability(
            cap,
            locked_seats=0,
            pending_seats=0,
            party_size=1,
            data_freshness_ts=1_000,
            headcount_synced=False,
        )
        self.assertEqual(unsynced.reason_code, RC_STORE_SYNC_UNKNOWN)

        frozen = freeze_after_refund(avail, stale_headcount_ignored=True)
        self.assertTrue(frozen.refund_frozen)
        self.assertEqual(frozen.reason_code, RC_REFUND_FROZEN)
        # Numeric verdict is untouched by the freeze.
        self.assertEqual(frozen.remaining_seats, avail.remaining_seats)

        consuming, pending = ledger_totals(
            [(LOCK_PENDING, 2), (LOCK_HELD, 3), (LOCK_REJECTED, 4), (LOCK_REFUNDED, 5)]
        )
        self.assertEqual(consuming, 5)
        self.assertEqual(pending, 2)


if __name__ == "__main__":
    unittest.main()
