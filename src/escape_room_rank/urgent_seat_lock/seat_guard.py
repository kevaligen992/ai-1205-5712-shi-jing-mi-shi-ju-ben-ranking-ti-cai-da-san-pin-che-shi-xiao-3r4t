"""Pure seat accounting, refund freeze, and partial-callback reconciliation rules.

The functions in this module hold no I/O so every concurrency and stale-data rule can be
exercised deterministically in unit tests. The SQLite ledger (:mod:`seat_ledger`) calls
them inside a single ``BEGIN IMMEDIATE`` transaction, which is what makes the seat-cap
invariant safe under concurrent teams.
"""

from __future__ import annotations

from dataclasses import replace

from .contracts import (
    CB_LOCK_CONFIRMED,
    CB_LOCK_REJECTED,
    CB_REFUND_CONFIRMED,
    CB_REFUND_REJECTED,
    LOCK_HELD,
    LOCK_PENDING,
    LOCK_REJECTED,
    LOCK_REFUNDED,
    RC_AVAILABLE,
    RC_LOCK_STATE_CONFLICT,
    RC_PARTY_TOO_LARGE,
    RC_REFUND_FROZEN,
    RC_SESSION_FULL,
    RC_STORE_SYNC_UNKNOWN,
    SeatSessionCapacity,
    SessionAvailability,
)

def evaluate_availability(
    capacity: SeatSessionCapacity,
    *,
    locked_seats: int,
    pending_seats: int,
    party_size: int,
    data_freshness_ts: int,
    headcount_synced: bool = True,
    refund_frozen: bool = False,
) -> SessionAvailability:
    """Decide bookability from authoritative headcount and the reconciled lock ledger.

    Two distinct seat views are maintained because they answer different questions:

    * ``remaining_seats`` = physical seats minus *confirmed* HELD locks. This is the real
      remaining seat count reported to the weekend refined-ranking interface.
    * Bookability additionally reserves PENDING locks. A PENDING lock still has an
      in-flight claim on its seats, so advertising them to another party could hand out
      seats the store is about to confirm — a seat that cannot actually be redeemed.

    A session whose headcount feed has not synced (``headcount_synced=False``) is never
    advertised as bookable, regardless of the ledger view.
    """
    physical_remaining = max(0, capacity.max_party - capacity.confirmed_players)
    remaining_seats = max(0, physical_remaining - max(0, locked_seats))
    # PENDING claims are reserved: effective bookable pool excludes both HELD and PENDING.
    effective_available = max(0, physical_remaining - max(0, locked_seats) - max(0, pending_seats))
    seats_needed_to_form = max(0, capacity.min_party - capacity.confirmed_players)

    if not headcount_synced:
        reason = RC_STORE_SYNC_UNKNOWN
        bookable = False
    elif effective_available <= 0:
        # Distinguish "fully sold/held" from "temporarily reserved by in-flight locks".
        reason = RC_SESSION_FULL if remaining_seats <= 0 else RC_STORE_SYNC_UNKNOWN
        bookable = False
    elif party_size > effective_available:
        reason = RC_PARTY_TOO_LARGE
        bookable = False
    else:
        reason = RC_AVAILABLE
        bookable = True

    return SessionAvailability(
        session_id=capacity.session_id,
        bookable=bookable,
        remaining_seats=remaining_seats,
        seats_needed_to_form=seats_needed_to_form,
        locked_seats=max(0, locked_seats),
        held_pending_confirmation=max(0, pending_seats),
        reason_code=reason,
        data_freshness_ts=data_freshness_ts,
        refund_frozen=refund_frozen,
    )


def apply_lock_callback(previous_status: str, result: str) -> tuple[str, bool]:
    """Map one store lock callback onto a ledger status.

    Returns ``(new_status, still_consumes_capacity)``. Unknown/missing callbacks leave a
    PENDING order untouched, which keeps its seats conservatively reserved.
    """
    if result == CB_LOCK_CONFIRMED:
        if previous_status in (LOCK_PENDING, LOCK_HELD):
            return LOCK_HELD, True
        return previous_status, previous_status in (LOCK_PENDING, LOCK_HELD)
    if result == CB_LOCK_REJECTED:
        if previous_status in (LOCK_PENDING, LOCK_HELD):
            return LOCK_REJECTED, False
        return previous_status, previous_status in (LOCK_PENDING, LOCK_HELD)
    # Unknown callback kind: no state transition, prior consumption semantics preserved.
    return previous_status, previous_status in (LOCK_PENDING, LOCK_HELD)


def apply_refund_callback(previous_status: str, result: str) -> tuple[str, str]:
    """Map one store refund callback; refund rejection keeps the original HELD seats."""
    if previous_status != LOCK_HELD:
        return previous_status, RC_LOCK_STATE_CONFLICT
    if result == CB_REFUND_CONFIRMED:
        return LOCK_REFUNDED, RC_AVAILABLE
    if result == CB_REFUND_REJECTED:
        # Store declined the refund: seats remain held, no capacity is released.
        return LOCK_HELD, RC_LOCK_STATE_CONFLICT
    return previous_status, RC_LOCK_STATE_CONFLICT


def freeze_after_refund(
    availability: SessionAvailability,
    *,
    stale_headcount_ignored: bool,
) -> SessionAvailability:
    """Preserve the post-refund verdict when a late headcount feed arrives.

    Once a refund is confirmed, remaining-seat and formation-gap (缺一成团) numbers are
    anchored to the refund-time snapshot. The ledger pins the headcount row itself, so the
    numeric fields never move; this function only flips the ``refund_frozen`` marker and,
    when a stale feed was actually dropped, replaces the reason code so callers can tell
    the advertised numbers came from the frozen snapshot.
    """
    updated = replace(availability, refund_frozen=True)
    if stale_headcount_ignored:
        return replace(updated, reason_code=RC_REFUND_FROZEN)
    return updated


def ledger_totals(rows: list[tuple[str, int]]) -> tuple[int, int]:
    """Sum ``(status, seats)`` ledger rows into ``(consuming_seats, pending_seats)``.

    Consuming statuses are PENDING and HELD; only PENDING seats are reported separately so
    callers can distinguish confirmed holds from orders awaiting store confirmation.
    """
    consuming = 0
    pending = 0
    for status, seats in rows:
        if status in (LOCK_PENDING, LOCK_HELD):
            consuming += seats
        if status == LOCK_PENDING:
            pending += seats
    return consuming, pending
