"""SQLite WAL ledger for urgent carpool seat locks, idempotent retries, and refunds.

Concurrency model
-----------------
Every mutating operation runs in one ``BEGIN IMMEDIATE`` transaction, so two teams racing
for the last seats are serialized at the SQLite write lock. Capacity is re-read *inside*
the transaction from the ledger itself; the second committer therefore observes the
first team's HELD/PENDING rows and is rejected with ``SESSION_FULL`` instead of
overselling beyond ``max_party``.

Idempotency model
-----------------
The client-generated ``request_id`` is the PRIMARY KEY. A timeout retry carrying the same
key never inserts a second order: the original result (PENDING/HELD/REJECTED/...) is
returned with ``duplicate=True``. A retry whose payload disagrees with the original order
is rejected with ``DUPLICATE_REQUEST_MISMATCH`` rather than silently mutating the seats.

Partial store callbacks
-----------------------
A store transmission only carries a subset of lock/refund results. Orders absent from a
report keep their prior status — PENDING stays capacity-consuming — and a session whose
headcount has not synced is withheld from recommendation, so the system (not the partial
payload) decides which sessions remain recommendable.

Refund freeze
-------------
Once a refund is confirmed for a session, that session's headcount is pinned
(``refund_frozen=1``). Late headcount callbacks afterwards cannot change
``confirmed_players``, so remaining seats and the formation-gap judgement stay anchored to
the refund-time snapshot.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Sequence

from escape_room_rank.core import (
    ValidationError,
    canonical_hash,
    open_wal_connection,
)

from .contracts import (
    CB_REFUND_CONFIRMED,
    LOCK_HELD,
    LOCK_PENDING,
    LOCK_REJECTED,
    LOCK_REFUNDED,
    RC_AVAILABLE,
    RC_DUPLICATE_REQUEST_MISMATCH,
    RC_LOCK_NOT_FOUND,
    RC_LOCK_STATE_CONFLICT,
    RC_OUTSIDE_WINDOW,
    RC_PARTY_TOO_LARGE,
    RC_SESSION_FULL,
    RC_SESSION_NOT_FOUND,
    RefundResult,
    SeatLockRequest,
    SeatLockResult,
    SeatSessionCapacity,
    SessionAvailability,
    StoreCallbackItem,
)
from .seat_guard import (
    apply_lock_callback,
    apply_refund_callback,
    evaluate_availability,
    freeze_after_refund,
    ledger_totals,
)

_CONSUMING_STATUSES = (LOCK_PENDING, LOCK_HELD)


def _ensure_seat_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS seat_sessions (
            session_id TEXT PRIMARY KEY,
            max_party INTEGER NOT NULL,
            min_party INTEGER NOT NULL,
            confirmed_players INTEGER NOT NULL,
            headcount_synced INTEGER NOT NULL DEFAULT 1,
            refund_frozen INTEGER NOT NULL DEFAULT 0,
            frozen_players INTEGER NOT NULL DEFAULT 0,
            data_freshness_ts INTEGER NOT NULL,
            kickoff_ts INTEGER NOT NULL DEFAULT 0,
            updated_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS seat_lock_orders (
            request_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            team_id TEXT NOT NULL,
            party_size INTEGER NOT NULL,
            status TEXT NOT NULL,
            expected_max_party INTEGER,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_seat_lock_session
            ON seat_lock_orders(session_id, status);

        CREATE TABLE IF NOT EXISTS seat_lock_events (
            event_id TEXT PRIMARY KEY,
            request_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            event_kind TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS seat_store_cursors (
            report_id TEXT PRIMARY KEY,
            received_at INTEGER NOT NULL,
            item_count INTEGER NOT NULL
        );
        """
    )


def _event_id(request_id: str, kind: str, ts: int) -> str:
    return f"evt-{canonical_hash({'request_id': request_id, 'kind': kind, 'ts': ts})}"


def _row_to_lock(row: sqlite3.Row, duplicate: bool = False) -> SeatLockResult:
    return SeatLockResult(
        request_id=row["request_id"],
        session_id=row["session_id"],
        team_id=row["team_id"],
        party_size=int(row["party_size"]),
        status=row["status"],
        seats_held=int(row["party_size"]) if row["status"] in _CONSUMING_STATUSES else 0,
        remaining_seats=-1,  # filled by callers that hold a session snapshot
        reason_code=RC_AVAILABLE if row["status"] in _CONSUMING_STATUSES else RC_SESSION_FULL,
        duplicate=duplicate,
        created_at=int(row["created_at"]),
    )


class UrgentSeatLockLedger:
    """Transactional seat-lock ledger backed by the shared SQLite WAL connection helper."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        self._db_path = db_path
        with open_wal_connection(db_path) as conn:
            _ensure_seat_schema(conn)

    # ------------------------------------------------------------------ sessions

    def upsert_session(
        self,
        capacity: SeatSessionCapacity,
        *,
        now_ts: int,
        headcount_synced: bool = True,
    ) -> None:
        """Register or refresh authoritative session capacity and headcount.

        Refund-frozen sessions ignore late headcount writes: only capacity bounds
        (max/min party) may still be corrected, while ``confirmed_players`` stays pinned to
        the frozen snapshot so the refund-time remaining seats and formation gap survive.
        """
        if capacity.max_party < capacity.min_party or capacity.min_party <= 0:
            raise ValidationError(
                "INVALID_CAPACITY",
                f"session {capacity.session_id} violates 0 < min_party <= max_party",
            )
        if capacity.confirmed_players < 0:
            raise ValidationError("INVALID_HEADCOUNT", "confirmed_players must be >= 0")
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT * FROM seat_sessions WHERE session_id = ?",
                (capacity.session_id,),
            ).fetchone()
            if existing is not None and int(existing["refund_frozen"]) == 1:
                conn.execute(
                    """
                    UPDATE seat_sessions
                       SET max_party = ?, min_party = ?, updated_at = ?
                     WHERE session_id = ?
                    """,
                    (capacity.max_party, capacity.min_party, int(now_ts), capacity.session_id),
                )
                conn.execute(
                    """
                    INSERT INTO seat_lock_events
                        (event_id, request_id, session_id, event_kind, payload_json, created_at)
                    VALUES (?, ?, ?, 'STALE_HEADCOUNT_IGNORED', ?, ?)
                    """,
                    (
                        _event_id(capacity.session_id, "STALE_HEADCOUNT_IGNORED", int(now_ts)),
                        "-",
                        capacity.session_id,
                        json.dumps(
                            {
                                "frozen_players": int(existing["frozen_players"]),
                                "late_players": capacity.confirmed_players,
                            },
                            sort_keys=True,
                        ),
                        int(now_ts),
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO seat_sessions
                        (session_id, max_party, min_party, confirmed_players,
                         headcount_synced, refund_frozen, frozen_players,
                         data_freshness_ts, kickoff_ts, updated_at)
                    VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?, ?)
                    ON CONFLICT(session_id) DO UPDATE SET
                        max_party=excluded.max_party,
                        min_party=excluded.min_party,
                        confirmed_players=excluded.confirmed_players,
                        headcount_synced=excluded.headcount_synced,
                        data_freshness_ts=excluded.data_freshness_ts,
                        kickoff_ts=excluded.kickoff_ts,
                        updated_at=excluded.updated_at
                    """,
                    (
                        capacity.session_id,
                        capacity.max_party,
                        capacity.min_party,
                        capacity.confirmed_players,
                        1 if headcount_synced else 0,
                        int(capacity.kickoff_ts or now_ts),
                        int(capacity.kickoff_ts or 0),
                        int(now_ts),
                    ),
                )
            conn.execute("COMMIT")

    def mark_headcount_sync(self, session_id: str, *, synced: bool, now_ts: int) -> None:
        """Toggle whether the store has delivered a trustworthy headcount for a session."""
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = self._load_session(conn, session_id)
            if int(row["refund_frozen"]) == 1 and not synced:
                # A frozen session keeps its pinned snapshot regardless of sync flaps.
                conn.execute("ROLLBACK")
                return
            conn.execute(
                "UPDATE seat_sessions SET headcount_synced = ?, updated_at = ? WHERE session_id = ?",
                (1 if synced else 0, int(now_ts), session_id),
            )
            conn.execute("COMMIT")

    def _load_session(self, conn: sqlite3.Connection, session_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM seat_sessions WHERE session_id = ?", (session_id,)
        ).fetchone()
        if row is None:
            raise ValidationError(RC_SESSION_NOT_FOUND, f"unknown session_id: {session_id}")
        return row

    def _ledger_seats(self, conn: sqlite3.Connection, session_id: str) -> tuple[int, int]:
        rows = conn.execute(
            "SELECT status, party_size FROM seat_lock_orders WHERE session_id = ?",
            (session_id,),
        ).fetchall()
        return ledger_totals([(r["status"], int(r["party_size"])) for r in rows])

    def _remaining(self, session_row: sqlite3.Row, consuming: int) -> int:
        physical = int(session_row["max_party"]) - int(session_row["confirmed_players"])
        return max(0, physical - consuming)

    # ------------------------------------------------------------------ locking

    def lock_seats(
        self,
        request: SeatLockRequest,
        *,
        now_ts: int,
        enforce_kickoff: bool = True,
    ) -> SeatLockResult:
        """Atomically lock seats; concurrent committers serialize and retries are idempotent."""
        if request.party_size <= 0:
            raise ValidationError("INVALID_PARTY_SIZE", "party_size must be > 0")
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT * FROM seat_lock_orders WHERE request_id = ?",
                (request.request_id,),
            ).fetchone()
            if existing is not None:
                # Timeout retry: return the original outcome, never double-occupy seats.
                same_payload = (
                    existing["session_id"] == request.session_id
                    and existing["team_id"] == request.team_id
                    and int(existing["party_size"]) == request.party_size
                )
                if not same_payload:
                    conn.execute("ROLLBACK")
                    raise ValidationError(
                        RC_DUPLICATE_REQUEST_MISMATCH,
                        f"request_id {request.request_id} already exists with different payload",
                    )
                session_row = self._load_session(conn, request.session_id)
                consuming, _ = self._ledger_seats(conn, request.session_id)
                result = _row_to_lock(existing, duplicate=True)
                object.__setattr__(
                    result,
                    "remaining_seats",
                    self._remaining(session_row, consuming),
                )
                conn.execute("COMMIT")
                return result

            session_row = self._load_session(conn, request.session_id)
            if (
                request.expected_max_party is not None
                and int(request.expected_max_party) != int(session_row["max_party"])
            ):
                conn.execute("ROLLBACK")
                raise ValidationError(
                    RC_LOCK_STATE_CONFLICT,
                    "expected_max_party disagrees with authoritative session capacity",
                )
            if (
                enforce_kickoff
                and int(session_row["kickoff_ts"]) > 0
                and request.query_ts >= int(session_row["kickoff_ts"])
            ):
                # Half-open urgent window [open, kickoff): at/after kickoff locking is closed.
                conn.execute("ROLLBACK")
                raise ValidationError(
                    RC_OUTSIDE_WINDOW,
                    f"session {request.session_id} already reached kickoff; urgent lock closed",
                )

            consuming, _pending = self._ledger_seats(conn, request.session_id)
            physical_remaining = max(
                0, int(session_row["max_party"]) - int(session_row["confirmed_players"])
            )
            available = max(0, physical_remaining - consuming)

            if request.party_size > physical_remaining:
                status, reason = LOCK_REJECTED, RC_PARTY_TOO_LARGE
            elif request.party_size > available:
                status, reason = LOCK_REJECTED, RC_SESSION_FULL
            else:
                status, reason = LOCK_PENDING, RC_AVAILABLE

            conn.execute(
                """
                INSERT INTO seat_lock_orders
                    (request_id, session_id, team_id, party_size, status,
                     expected_max_party, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    request.request_id,
                    request.session_id,
                    request.team_id,
                    request.party_size,
                    status,
                    request.expected_max_party,
                    int(now_ts),
                    int(now_ts),
                ),
            )
            conn.execute(
                """
                INSERT INTO seat_lock_events
                    (event_id, request_id, session_id, event_kind, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    _event_id(request.request_id, f"LOCK_{status}", int(now_ts)),
                    request.request_id,
                    request.session_id,
                    f"LOCK_{status}",
                    json.dumps(
                        {"reason": reason, "party_size": request.party_size},
                        sort_keys=True,
                    ),
                    int(now_ts),
                ),
            )
            row = conn.execute(
                "SELECT * FROM seat_lock_orders WHERE request_id = ?",
                (request.request_id,),
            ).fetchone()
            new_consuming, _ = self._ledger_seats(conn, request.session_id)
            result = _row_to_lock(row)
            object.__setattr__(result, "remaining_seats", self._remaining(session_row, new_consuming))
            object.__setattr__(result, "reason_code", reason)
            conn.execute("COMMIT")
            return result

    def get_lock(self, request_id: str) -> SeatLockResult | None:
        """Fetch the original result of a lock attempt so a timed-out caller can re-query it."""
        with open_wal_connection(self._db_path) as conn:
            row = conn.execute(
                "SELECT * FROM seat_lock_orders WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                return None
            session_row = self._load_session(conn, row["session_id"])
            consuming, _ = self._ledger_seats(conn, row["session_id"])
            result = _row_to_lock(row)
            object.__setattr__(
                result,
                "remaining_seats",
                self._remaining(session_row, consuming),
            )
            reason = RC_AVAILABLE if row["status"] in _CONSUMING_STATUSES else RC_SESSION_FULL
            object.__setattr__(result, "reason_code", reason)
            return result

    # ------------------------------------------------------------- store callbacks

    def apply_store_callbacks(
        self,
        items: Sequence[StoreCallbackItem],
        *,
        report_id: str,
        now_ts: int,
    ) -> dict[str, Any]:
        """Apply one partial store transmission exactly once.

        Only the request_ids present in ``items`` change state. Orders absent from this
        partial report keep their prior status (PENDING stays capacity-consuming), which
        is the conservative default that prevents recommending seats the store may have
        silently sold. Repeated ``report_id`` submissions are deduplicated.
        """
        applied: list[str] = []
        skipped: list[str] = []
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            dup = conn.execute(
                "SELECT 1 FROM seat_store_cursors WHERE report_id = ?", (report_id,)
            ).fetchone()
            if dup is not None:
                conn.execute("ROLLBACK")
                return {
                    "report_id": report_id,
                    "deduplicated": True,
                    "applied": [],
                    "skipped": [],
                }

            for item in items:
                row = conn.execute(
                    "SELECT * FROM seat_lock_orders WHERE request_id = ?",
                    (item.request_id,),
                ).fetchone()
                if row is None:
                    skipped.append(item.request_id)
                    continue
                new_status, _ = apply_lock_callback(row["status"], item.result)
                if new_status != row["status"]:
                    conn.execute(
                        "UPDATE seat_lock_orders SET status = ?, updated_at = ? WHERE request_id = ?",
                        (new_status, int(now_ts), item.request_id),
                    )
                    conn.execute(
                        """
                        INSERT INTO seat_lock_events
                            (event_id, request_id, session_id, event_kind, payload_json, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            _event_id(item.request_id, item.result, int(now_ts)),
                            item.request_id,
                            row["session_id"],
                            item.result,
                            json.dumps(
                                {"seats": item.seats, "note": item.note},
                                sort_keys=True,
                            ),
                            int(now_ts),
                        ),
                    )
                applied.append(item.request_id)

            conn.execute(
                "INSERT INTO seat_store_cursors(report_id, received_at, item_count) VALUES (?, ?, ?)",
                (report_id, int(now_ts), len(items)),
            )
            conn.execute("COMMIT")
        return {
            "report_id": report_id,
            "deduplicated": False,
            "applied": applied,
            "skipped": skipped,
        }

    # -------------------------------------------------------------------- refunds

    def confirm_refund(self, request_id: str, *, now_ts: int) -> RefundResult:
        """Confirm a refund, release seats, and freeze the session against late headcount."""
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM seat_lock_orders WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise ValidationError(RC_LOCK_NOT_FOUND, f"unknown lock request_id: {request_id}")

            if row["status"] == LOCK_REFUNDED:
                session_row = self._load_session(conn, row["session_id"])
                consuming, _ = self._ledger_seats(conn, row["session_id"])
                conn.execute("COMMIT")
                return RefundResult(
                    request_id=request_id,
                    session_id=row["session_id"],
                    status=LOCK_REFUNDED,
                    seats_released=0,
                    remaining_seats=self._remaining(session_row, consuming),
                    reason_code=RC_AVAILABLE,
                    duplicate=True,
                    created_at=int(now_ts),
                )

            if row["status"] != LOCK_HELD:
                conn.execute("ROLLBACK")
                raise ValidationError(
                    RC_LOCK_STATE_CONFLICT,
                    f"lock {request_id} in status {row['status']} cannot be refunded",
                )

            session_row = self._load_session(conn, row["session_id"])
            released = int(row["party_size"])
            conn.execute(
                "UPDATE seat_lock_orders SET status = ?, updated_at = ? WHERE request_id = ?",
                (LOCK_REFUNDED, int(now_ts), request_id),
            )
            # Pin headcount so later 人数 feeds cannot rewrite remaining seats / formation gap.
            conn.execute(
                """
                UPDATE seat_sessions
                   SET refund_frozen = 1,
                       frozen_players = confirmed_players,
                       updated_at = ?
                 WHERE session_id = ?
                """,
                (int(now_ts), row["session_id"]),
            )
            conn.execute(
                """
                INSERT INTO seat_lock_events
                    (event_id, request_id, session_id, event_kind, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    _event_id(request_id, CB_REFUND_CONFIRMED, int(now_ts)),
                    request_id,
                    row["session_id"],
                    CB_REFUND_CONFIRMED,
                    json.dumps({"seats_released": released}, sort_keys=True),
                    int(now_ts),
                ),
            )
            consuming, _ = self._ledger_seats(conn, row["session_id"])
            remaining = self._remaining(session_row, consuming)
            conn.execute("COMMIT")
            return RefundResult(
                request_id=request_id,
                session_id=row["session_id"],
                status=LOCK_REFUNDED,
                seats_released=released,
                remaining_seats=remaining,
                reason_code=RC_AVAILABLE,
                duplicate=False,
                created_at=int(now_ts),
            )

    def apply_refund_callback(self, item: StoreCallbackItem, *, now_ts: int) -> RefundResult:
        """Process a store-side refund callback; rejection preserves the held seats."""
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM seat_lock_orders WHERE request_id = ?", (item.request_id,)
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise ValidationError(RC_LOCK_NOT_FOUND, f"unknown lock request_id: {item.request_id}")
            new_status, reason = apply_refund_callback(row["status"], item.result)
            if new_status == LOCK_REFUNDED and row["status"] != LOCK_REFUNDED:
                conn.execute(
                    "UPDATE seat_lock_orders SET status = ?, updated_at = ? WHERE request_id = ?",
                    (LOCK_REFUNDED, int(now_ts), item.request_id),
                )
                conn.execute(
                    """
                    UPDATE seat_sessions
                       SET refund_frozen = 1,
                           frozen_players = confirmed_players,
                           updated_at = ?
                     WHERE session_id = ?
                    """,
                    (int(now_ts), row["session_id"]),
                )
            elif row["status"] != LOCK_REFUNDED:
                conn.execute(
                    "UPDATE seat_lock_orders SET updated_at = ? WHERE request_id = ?",
                    (int(now_ts), item.request_id),
                )
            conn.execute(
                """
                INSERT INTO seat_lock_events
                    (event_id, request_id, session_id, event_kind, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    _event_id(item.request_id, item.result, int(now_ts)),
                    item.request_id,
                    row["session_id"],
                    item.result,
                    json.dumps({"seats": item.seats, "note": item.note}, sort_keys=True),
                    int(now_ts),
                ),
            )
            session_row = self._load_session(conn, row["session_id"])
            consuming, _ = self._ledger_seats(conn, row["session_id"])
            final_row = conn.execute(
                "SELECT * FROM seat_lock_orders WHERE request_id = ?", (item.request_id,)
            ).fetchone()
            conn.execute("COMMIT")
            return RefundResult(
                request_id=item.request_id,
                session_id=row["session_id"],
                status=final_row["status"],
                seats_released=int(row["party_size"])
                if final_row["status"] == LOCK_REFUNDED
                else 0,
                remaining_seats=self._remaining(session_row, consuming),
                reason_code=RC_AVAILABLE
                if final_row["status"] == LOCK_REFUNDED
                else reason,
                created_at=int(now_ts),
            )

    # ------------------------------------------------------------- availability

    def availability(self, session_id: str, *, party_size: int) -> SessionAvailability:
        """Return the refined-ranking availability view from reconciled ledger state."""
        with open_wal_connection(self._db_path) as conn:
            session_row = self._load_session(conn, session_id)
            consuming, pending = self._ledger_seats(conn, session_id)
            capacity = SeatSessionCapacity(
                session_id=session_id,
                max_party=int(session_row["max_party"]),
                min_party=int(session_row["min_party"]),
                confirmed_players=int(session_row["confirmed_players"]),
                kickoff_ts=int(session_row["kickoff_ts"]),
            )
            avail = evaluate_availability(
                capacity,
                locked_seats=consuming - pending,
                pending_seats=pending,
                party_size=party_size,
                data_freshness_ts=int(session_row["data_freshness_ts"]),
                headcount_synced=bool(session_row["headcount_synced"]),
                refund_frozen=bool(session_row["refund_frozen"]),
            )
            if session_row["refund_frozen"]:
                stale = int(session_row["confirmed_players"]) != int(
                    session_row["frozen_players"]
                )
                # Headcount is pinned on write, so numbers already match; marker is still set.
                avail = freeze_after_refund(avail, stale_headcount_ignored=stale)
            return avail

    def availability_batch(
        self,
        session_ids: Sequence[str],
        *,
        party_size: int,
    ) -> list[SessionAvailability]:
        """Reconcile a batch; unknown sessions are skipped so partial data never crashes ranking."""
        out: list[SessionAvailability] = []
        for sid in session_ids:
            try:
                out.append(self.availability(sid, party_size=party_size))
            except ValidationError:
                continue
        return out

    def recommendable_sessions(
        self,
        session_ids: Sequence[str],
        *,
        party_size: int,
    ) -> dict[str, list[dict[str, Any]]]:
        """Split sessions into recommendable and rejected with explicit reason codes."""
        recommendable: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []
        for avail in self.availability_batch(session_ids, party_size=party_size):
            if avail.bookable:
                recommendable.append(avail.to_dict())
            else:
                rejected.append(avail.to_dict())
        return {"recommendable": recommendable, "rejected": rejected}

    def events(self, request_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Inspect the append-only lock/refund event log for tests and audits."""
        with open_wal_connection(self._db_path) as conn:
            if request_id is None:
                rows = conn.execute(
                    "SELECT * FROM seat_lock_events ORDER BY created_at DESC, rowid DESC LIMIT ?",
                    (int(limit),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM seat_lock_events WHERE request_id = ? ORDER BY rowid DESC LIMIT ?",
                    (request_id, int(limit)),
                ).fetchall()
        return [
            {
                "event_id": r["event_id"],
                "request_id": r["request_id"],
                "session_id": r["session_id"],
                "event_kind": r["event_kind"],
                "payload": json.loads(r["payload_json"]),
                "created_at": int(r["created_at"]),
            }
            for r in rows
        ]
