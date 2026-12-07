"""Public facade for urgent carpool seat locking and weekend availability reconciliation."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

from .contracts import (
    RefundResult,
    SeatLockRequest,
    SeatLockResult,
    SeatSessionCapacity,
    SessionAvailability,
    StoreCallbackItem,
    StoreCallbackReport,
)
from .seat_ledger import UrgentSeatLockLedger


class UrgentSeatLockService:
    """Application service wrapping the transactional ledger for the urgent-lock entrypoint.

    The service is the boundary the HTTP router and the weekend refined-ranking pipeline
    use. It adds no locking of its own: all invariants live in the SQLite transactions of
    :class:`UrgentSeatLockLedger`, which keeps multi-threaded callers safe.
    """

    def __init__(self, db_path: str | Path | None = None) -> None:
        self._ledger = UrgentSeatLockLedger(db_path=db_path)

    @property
    def ledger(self) -> UrgentSeatLockLedger:
        return self._ledger

    # ------------------------------------------------------------- registration

    def register_session(
        self,
        capacity: SeatSessionCapacity,
        *,
        now_ts: int,
        headcount_synced: bool = True,
    ) -> None:
        self._ledger.upsert_session(
            capacity, now_ts=now_ts, headcount_synced=headcount_synced
        )

    def mark_headcount_sync(self, session_id: str, *, synced: bool, now_ts: int) -> None:
        self._ledger.mark_headcount_sync(session_id, synced=synced, now_ts=now_ts)

    # ------------------------------------------------------------- urgent entry

    def urgent_lock(
        self,
        request: SeatLockRequest,
        *,
        now_ts: int,
        enforce_kickoff: bool = True,
    ) -> SeatLockResult:
        """Lock seats from the 急拼 entry; retries with the same request_id are idempotent."""
        return self._ledger.lock_seats(
            request, now_ts=now_ts, enforce_kickoff=enforce_kickoff
        )

    def fetch_lock(self, request_id: str) -> SeatLockResult | None:
        """Re-query the original lock result after a client-side timeout."""
        return self._ledger.get_lock(request_id)

    # ------------------------------------------------------------- store reports

    def ingest_store_report(
        self,
        report: StoreCallbackReport,
    ) -> dict[str, Any]:
        """Ingest one partial lock-result transmission; missing orders stay PENDING."""
        return self._ledger.apply_store_callbacks(
            report.items,
            report_id=report.report_id,
            now_ts=report.reported_at,
        )

    def confirm_refund(self, request_id: str, *, now_ts: int) -> RefundResult:
        return self._ledger.confirm_refund(request_id, now_ts=now_ts)

    def ingest_refund_callback(
        self,
        item: StoreCallbackItem,
        *,
        now_ts: int,
    ) -> RefundResult:
        return self._ledger.apply_refund_callback(item, now_ts=now_ts)

    # ------------------------------------------------------------- refined rank

    def weekend_availability(
        self,
        session_ids: Sequence[str],
        *,
        party_size: int,
    ) -> dict[str, list[dict[str, Any]]]:
        """Return recommendable sessions and explicit rejection reasons from real seats."""
        return self._ledger.recommendable_sessions(session_ids, party_size=party_size)

    def session_availability(
        self,
        session_id: str,
        *,
        party_size: int,
    ) -> SessionAvailability:
        return self._ledger.availability(session_id, party_size=party_size)

    def audit_events(self, request_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return self._ledger.events(request_id=request_id, limit=limit)
