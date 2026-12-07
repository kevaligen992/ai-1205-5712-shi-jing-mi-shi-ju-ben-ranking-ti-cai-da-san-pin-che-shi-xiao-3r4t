"""Public contracts for urgent carpool seat locking, store callbacks, and reconciliation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Lifecycle states of one idempotent seat-lock order.
LOCK_PENDING = "PENDING"
LOCK_HELD = "HELD"
LOCK_REJECTED = "REJECTED"
LOCK_EXPIRED = "EXPIRED"
LOCK_REFUNDED = "REFUNDED"

# Store callback result kinds reported back for locks and refunds.
CB_LOCK_CONFIRMED = "LOCK_CONFIRMED"
CB_LOCK_REJECTED = "LOCK_REJECTED"
CB_REFUND_CONFIRMED = "REFUND_CONFIRMED"
CB_REFUND_REJECTED = "REFUND_REJECTED"

# Reconciliation / availability reason codes (kept distinct from ranking ReasonCode values).
RC_AVAILABLE = "AVAILABLE"
RC_SESSION_FULL = "SESSION_FULL"
RC_PARTY_TOO_LARGE = "PARTY_TOO_LARGE"
RC_STORE_SYNC_UNKNOWN = "STORE_SYNC_UNKNOWN"
RC_REFUND_FROZEN = "REFUND_FROZEN"
RC_OUTSIDE_WINDOW = "OUTSIDE_WINDOW"
RC_SESSION_NOT_FOUND = "SESSION_NOT_FOUND"
RC_LOCK_NOT_FOUND = "LOCK_NOT_FOUND"
RC_LOCK_STATE_CONFLICT = "LOCK_STATE_CONFLICT"
RC_DUPLICATE_REQUEST_MISMATCH = "DUPLICATE_REQUEST_MISMATCH"


@dataclass(frozen=True)
class SeatSessionCapacity:
    """Authoritative physical capacity and authoritative headcount of one carpool session."""

    session_id: str
    max_party: int
    min_party: int
    confirmed_players: int
    kickoff_ts: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "max_party": self.max_party,
            "min_party": self.min_party,
            "confirmed_players": self.confirmed_players,
            "kickoff_ts": self.kickoff_ts,
        }


@dataclass(frozen=True)
class SeatLockRequest:
    """One urgent carpool lock-seat attempt identified by a client-generated idempotency key."""

    request_id: str
    session_id: str
    team_id: str
    party_size: int
    query_ts: int
    expected_max_party: int | None = None


@dataclass(frozen=True)
class SeatLockResult:
    """Deterministic outcome of a lock attempt; retries with the same request_id return it."""

    request_id: str
    session_id: str
    team_id: str
    party_size: int
    status: str
    seats_held: int
    remaining_seats: int
    reason_code: str
    duplicate: bool = False
    created_at: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "session_id": self.session_id,
            "team_id": self.team_id,
            "party_size": self.party_size,
            "status": self.status,
            "seats_held": self.seats_held,
            "remaining_seats": self.remaining_seats,
            "reason_code": self.reason_code,
            "duplicate": self.duplicate,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class StoreCallbackItem:
    """Partial store-side result for one lock or refund order line."""

    request_id: str
    result: str
    seats: int = 0
    note: str = ""


@dataclass(frozen=True)
class StoreCallbackReport:
    """One partial store transmission; missing request_ids stay unknown until reconciled."""

    report_id: str
    items: tuple[StoreCallbackItem, ...] = field(default_factory=tuple)
    reported_at: int = 0


@dataclass(frozen=True)
class RefundResult:
    """Outcome of confirming a refund for a previously held lock."""

    request_id: str
    session_id: str
    status: str
    seats_released: int
    remaining_seats: int
    reason_code: str
    duplicate: bool = False
    created_at: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "session_id": self.session_id,
            "status": self.status,
            "seats_released": self.seats_released,
            "remaining_seats": self.remaining_seats,
            "reason_code": self.reason_code,
            "duplicate": self.duplicate,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class SessionAvailability:
    """Weekend refined-ranking view: bookability from reconciled seats plus explicit reject reason."""

    session_id: str
    bookable: bool
    remaining_seats: int
    seats_needed_to_form: int
    locked_seats: int
    held_pending_confirmation: int
    reason_code: str
    data_freshness_ts: int
    refund_frozen: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "bookable": self.bookable,
            "remaining_seats": self.remaining_seats,
            "seats_needed_to_form": self.seats_needed_to_form,
            "locked_seats": self.locked_seats,
            "held_pending_confirmation": self.held_pending_confirmation,
            "reason_code": self.reason_code,
            "data_freshness_ts": self.data_freshness_ts,
            "refund_frozen": self.refund_frozen,
        }
