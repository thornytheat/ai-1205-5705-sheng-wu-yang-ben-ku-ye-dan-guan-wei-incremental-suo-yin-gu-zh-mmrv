"""Data contracts for idempotent incremental slot-index releases.

An incremental release differs from a full generation commit: only the cryoboxes
present in the scanner batch are arbitrated against the *currently active*
generation. Boxes that are not part of the batch are inherited unchanged so a
partial handover never erases healthy selectable inventory.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from biobank_cryo_index.cryo_rack_ingest.contracts import (
    ArbitratedRackState,
    IngestBatchReport,
    parse_utc_epoch,
)

# Decision reason codes emitted by the cross-generation merge arbiter.
APPLIED = "APPLIED"
"""The incoming scanner event supersedes the active-generation box state."""

SUPPRESSED_STALE = "SUPPRESSED_STALE"
"""The incoming event is older (or lower priority) and must not overwrite newer occupancy."""

UNTOUCHED = "UNTOUCHED"
"""The box was not present in the batch; its active-generation state is inherited verbatim."""

REJECTED_INVALID = "REJECTED_INVALID"
"""The incoming event failed slot-conservation/schema validation and never reached arbitration."""

IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
"""A retried request carrying the same idempotency key returned the original receipt."""

REQUEST_FINGERPRINT_MISMATCH = "REQUEST_FINGERPRINT_MISMATCH"
"""An idempotency key was reused with a different request payload."""


@dataclass(frozen=True)
class IncrementalReleaseRequest:
    """Idempotent partial cryobox handover request targeting the active generation."""

    idempotency_key: str
    expected_generation: int
    raw_deltas: tuple[dict[str, Any], ...]
    raw_excursions: tuple[dict[str, Any], ...] = ()
    raw_windows: tuple[dict[str, Any], ...] = ()
    operator_id: str = "cryo_scheduler"
    release_ts_utc: str = "2026-12-06T09:00:00Z"
    reason: str = "incremental_scanner_release"

    def fingerprint_payload(self) -> dict[str, Any]:
        """Canonical payload used to detect idempotency-key reuse with different content.

        ``expected_generation`` is deliberately excluded: it is an optimistic-lock
        token that legitimately changes between the original call and a lost-receipt
        retry, whereas the scanner payload itself must stay identical.
        """
        return {
            "deltas": self.raw_deltas,
            "excursions": self.raw_excursions,
            "windows": self.raw_windows,
            "operator_id": self.operator_id,
            "release_ts_utc": self.release_ts_utc,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class BoxChangeDecision:
    """Per-box audit record explaining how the scanner batch changed selectable inventory."""

    box_id: str
    decision: str
    reason_code: str
    incoming_event_id: str
    incoming_rule_id: str
    incoming_rule_priority: int
    incoming_op_type: str
    incoming_event_ts_utc: str
    incumbent_event_id: str
    incumbent_rule_priority: int
    incumbent_event_ts_utc: str
    free_slots_before: int
    free_slots_after: int
    selectable_before: bool
    selectable_after: bool
    is_quarantined_before: bool
    is_quarantined_after: bool
    status_code_after: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "box_id": self.box_id,
            "decision": self.decision,
            "reason_code": self.reason_code,
            "incoming_event_id": self.incoming_event_id,
            "incoming_rule_id": self.incoming_rule_id,
            "incoming_rule_priority": self.incoming_rule_priority,
            "incoming_op_type": self.incoming_op_type,
            "incoming_event_ts_utc": self.incoming_event_ts_utc,
            "incumbent_event_id": self.incumbent_event_id,
            "incumbent_rule_priority": self.incumbent_rule_priority,
            "incumbent_event_ts_utc": self.incumbent_event_ts_utc,
            "free_slots_before": self.free_slots_before,
            "free_slots_after": self.free_slots_after,
            "selectable_before": self.selectable_before,
            "selectable_after": self.selectable_after,
            "is_quarantined_before": self.is_quarantined_before,
            "is_quarantined_after": self.is_quarantined_after,
            "status_code_after": self.status_code_after,
        }


@dataclass(frozen=True)
class IncrementalReleaseReceipt:
    """Idempotent receipt describing one incremental slot-index release."""

    receipt_id: str
    idempotency_key: str
    accepted: bool
    idempotent_replay: bool
    status_code: str
    base_generation_id: int
    new_generation_id: int
    config_hash: str
    state_hash: str
    released_at_utc: str
    operator_id: str
    reason: str
    batch_box_ids: tuple[str, ...]
    applied_box_ids: tuple[str, ...]
    suppressed_box_ids: tuple[str, ...]
    untouched_box_ids: tuple[str, ...]
    rejected_deltas: tuple[dict[str, Any], ...]
    box_decisions: tuple[BoxChangeDecision, ...]
    selectable_summary: dict[str, int]
    snapshot_path: str = ""
    ledger_entry_id: str = ""
    propagated_modules: tuple[str, ...] = ()
    error_detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "accepted": self.accepted,
            "idempotent_replay": self.idempotent_replay,
            "status_code": self.status_code,
            "base_generation_id": self.base_generation_id,
            "new_generation_id": self.new_generation_id,
            "config_hash": self.config_hash,
            "state_hash": self.state_hash,
            "released_at_utc": self.released_at_utc,
            "operator_id": self.operator_id,
            "reason": self.reason,
            "batch_box_ids": list(self.batch_box_ids),
            "applied_box_ids": list(self.applied_box_ids),
            "suppressed_box_ids": list(self.suppressed_box_ids),
            "untouched_box_ids": list(self.untouched_box_ids),
            "rejected_deltas": list(self.rejected_deltas),
            "box_decisions": [d.to_dict() for d in self.box_decisions],
            "selectable_summary": dict(self.selectable_summary),
            "snapshot_path": self.snapshot_path,
            "ledger_entry_id": self.ledger_entry_id,
            "propagated_modules": list(self.propagated_modules),
            "error_detail": self.error_detail,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "IncrementalReleaseReceipt":
        return cls(
            receipt_id=str(raw["receipt_id"]),
            idempotency_key=str(raw["idempotency_key"]),
            accepted=bool(raw["accepted"]),
            idempotent_replay=bool(raw.get("idempotent_replay", False)),
            status_code=str(raw["status_code"]),
            base_generation_id=int(raw["base_generation_id"]),
            new_generation_id=int(raw["new_generation_id"]),
            config_hash=str(raw.get("config_hash", "")),
            state_hash=str(raw.get("state_hash", "")),
            released_at_utc=str(raw["released_at_utc"]),
            operator_id=str(raw["operator_id"]),
            reason=str(raw["reason"]),
            batch_box_ids=tuple(raw.get("batch_box_ids", ())),
            applied_box_ids=tuple(raw.get("applied_box_ids", ())),
            suppressed_box_ids=tuple(raw.get("suppressed_box_ids", ())),
            untouched_box_ids=tuple(raw.get("untouched_box_ids", ())),
            rejected_deltas=tuple(raw.get("rejected_deltas", ())),
            box_decisions=tuple(BoxChangeDecision(**d) for d in raw.get("box_decisions", ())),
            selectable_summary=dict(raw.get("selectable_summary", {})),
            snapshot_path=str(raw.get("snapshot_path", "")),
            ledger_entry_id=str(raw.get("ledger_entry_id", "")),
            propagated_modules=tuple(raw.get("propagated_modules", ())),
            error_detail=str(raw.get("error_detail", "")),
        )


def _is_selectable(state: ArbitratedRackState) -> bool:
    """A box is selectable for slot matching only when healthy and still has free slots."""
    return (not state.is_quarantined) and state.free_slots > 0


def rule_outranks(
    incoming_priority: int,
    incoming_ts_utc: str,
    incumbent_priority: int,
    incumbent_ts_utc: str,
) -> tuple[bool, str]:
    """Cross-generation arbitration rule.

    1. A strictly higher rule priority always wins, even if the message arrives
       late (high-priority quarantine orders remain effective after release).
    2. At equal priority, only a strictly newer timestamp wins, so an ordinary
       late scanner record cannot roll the newest occupancy back to an older count.
    3. Equal priority and equal timestamp is treated as stale to keep results
       independent of delivery order.
    """
    if incoming_priority > incumbent_priority:
        return True, "HIGHER_RULE_PRIORITY"
    if incoming_priority < incumbent_priority:
        return False, "LOWER_RULE_PRIORITY"
    if parse_utc_epoch(incoming_ts_utc) > parse_utc_epoch(incumbent_ts_utc):
        return True, "NEWER_TIMESTAMP_AT_EQUAL_PRIORITY"
    if parse_utc_epoch(incoming_ts_utc) < parse_utc_epoch(incumbent_ts_utc):
        return False, "STALE_TIMESTAMP_AT_EQUAL_PRIORITY"
    return False, "EQUAL_PRIORITY_AND_TIMESTAMP"


@dataclass
class MergeOutcome:
    """Result of merging an arbitrated scanner batch into the active generation."""

    merged_states: tuple[ArbitratedRackState, ...]
    decisions: tuple[BoxChangeDecision, ...]
    applied_box_ids: tuple[str, ...]
    suppressed_box_ids: tuple[str, ...]
    untouched_box_ids: tuple[str, ...]
    rejected_deltas: tuple[dict[str, Any], ...]
    selectable_summary: dict[str, int] = field(default_factory=dict)


def merge_batch_into_active(
    report: IngestBatchReport,
    active_states: tuple[ArbitratedRackState, ...],
    incumbent_meta: dict[str, dict[str, Any]],
    events_by_box: dict[str, Any],
) -> MergeOutcome:
    """Merge an arbitrated partial batch onto the active generation box by box.

    ``incumbent_meta`` stores the winning rule priority/timestamp/event-id that
    produced each active-generation box, so old orders can be adjudicated even
    though ``ArbitratedRackState`` itself only carries the winning event/rule ids.
    """
    active_by_box = {st.box_id: st for st in active_states}
    decisions: list[BoxChangeDecision] = []
    applied: list[str] = []
    suppressed: list[str] = []
    untouched: list[str] = []
    merged_by_box: dict[str, ArbitratedRackState] = dict(active_by_box)

    incoming_states = {st.box_id: st for st in report.all_states()}

    for box_id in sorted(incoming_states):
        incoming_state = incoming_states[box_id]
        winner_event = events_by_box[box_id]
        incumbent = active_by_box.get(box_id)
        if incumbent is None:
            # New box never seen before: the batch is the sole source of truth.
            merged_by_box[box_id] = incoming_state
            applied.append(box_id)
            decisions.append(
                BoxChangeDecision(
                    box_id=box_id,
                    decision=APPLIED,
                    reason_code="NEW_BOX_FIRST_SIGHTING",
                    incoming_event_id=incoming_state.winning_event_id,
                    incoming_rule_id=incoming_state.winning_rule_id,
                    incoming_rule_priority=winner_event.rule_priority,
                    incoming_op_type=winner_event.op_type,
                    incoming_event_ts_utc=winner_event.timestamp_utc,
                    incumbent_event_id="",
                    incumbent_rule_priority=0,
                    incumbent_event_ts_utc="",
                    free_slots_before=0,
                    free_slots_after=incoming_state.free_slots,
                    selectable_before=False,
                    selectable_after=_is_selectable(incoming_state),
                    is_quarantined_before=False,
                    is_quarantined_after=incoming_state.is_quarantined,
                    status_code_after=incoming_state.status_code,
                )
            )
            continue

        meta = incumbent_meta.get(box_id)
        if meta is None:
            # Legacy generations (created before the provenance table existed) only expose
            # the winning event timestamp on the state itself. Fall back to pure timestamp
            # arbitration at neutral priority so late scans cannot win on a phantom priority.
            incumbent_priority = winner_event.rule_priority
            incumbent_ts = incumbent.updated_at_utc
            incumbent_event_id = incumbent.winning_event_id
        else:
            incumbent_priority = int(meta["rule_priority"])
            incumbent_ts = str(meta["event_ts_utc"])
            incumbent_event_id = str(meta["event_id"])
        wins, reason = rule_outranks(
            incoming_priority=winner_event.rule_priority,
            incoming_ts_utc=winner_event.timestamp_utc,
            incumbent_priority=incumbent_priority,
            incumbent_ts_utc=incumbent_ts,
        )
        if wins:
            merged_by_box[box_id] = incoming_state
            applied.append(box_id)
            decisions.append(
                BoxChangeDecision(
                    box_id=box_id,
                    decision=APPLIED,
                    reason_code=reason,
                    incoming_event_id=incoming_state.winning_event_id,
                    incoming_rule_id=incoming_state.winning_rule_id,
                    incoming_rule_priority=winner_event.rule_priority,
                    incoming_op_type=winner_event.op_type,
                    incoming_event_ts_utc=winner_event.timestamp_utc,
                    incumbent_event_id=incumbent_event_id,
                    incumbent_rule_priority=incumbent_priority,
                    incumbent_event_ts_utc=incumbent_ts,
                    free_slots_before=incumbent.free_slots,
                    free_slots_after=incoming_state.free_slots,
                    selectable_before=_is_selectable(incumbent),
                    selectable_after=_is_selectable(incoming_state),
                    is_quarantined_before=incumbent.is_quarantined,
                    is_quarantined_after=incoming_state.is_quarantined,
                    status_code_after=incoming_state.status_code,
                )
            )
        else:
            # Keep the incumbent state untouched; the late/low-priority record is suppressed.
            suppressed.append(box_id)
            decisions.append(
                BoxChangeDecision(
                    box_id=box_id,
                    decision=SUPPRESSED_STALE,
                    reason_code=reason,
                    incoming_event_id=incoming_state.winning_event_id,
                    incoming_rule_id=incoming_state.winning_rule_id,
                    incoming_rule_priority=winner_event.rule_priority,
                    incoming_op_type=winner_event.op_type,
                    incoming_event_ts_utc=winner_event.timestamp_utc,
                    incumbent_event_id=incumbent_event_id,
                    incumbent_rule_priority=incumbent_priority,
                    incumbent_event_ts_utc=incumbent_ts,
                    free_slots_before=incumbent.free_slots,
                    free_slots_after=incumbent.free_slots,
                    selectable_before=_is_selectable(incumbent),
                    selectable_after=_is_selectable(incumbent),
                    is_quarantined_before=incumbent.is_quarantined,
                    is_quarantined_after=incumbent.is_quarantined,
                    status_code_after=incumbent.status_code,
                )
            )

    # Boxes absent from the partial batch are inherited verbatim and stay selectable.
    for box_id in sorted(active_by_box):
        if box_id not in incoming_states:
            untouched.append(box_id)
            incumbent = active_by_box[box_id]
            decisions.append(
                BoxChangeDecision(
                    box_id=box_id,
                    decision=UNTOUCHED,
                    reason_code="NOT_IN_BATCH_INHERITED",
                    incoming_event_id="",
                    incoming_rule_id="",
                    incoming_rule_priority=0,
                    incoming_op_type="",
                    incoming_event_ts_utc="",
                    incumbent_event_id=incumbent.winning_event_id,
                    incumbent_rule_priority=int(
                        incumbent_meta.get(box_id, {}).get("rule_priority", 0)
                    ),
                    incumbent_event_ts_utc=str(
                        incumbent_meta.get(box_id, {}).get("event_ts_utc", incumbent.updated_at_utc)
                    ),
                    free_slots_before=incumbent.free_slots,
                    free_slots_after=incumbent.free_slots,
                    selectable_before=_is_selectable(incumbent),
                    selectable_after=_is_selectable(incumbent),
                    is_quarantined_before=incumbent.is_quarantined,
                    is_quarantined_after=incumbent.is_quarantined,
                    status_code_after=incumbent.status_code,
                )
            )

    merged_states = tuple(sorted(merged_by_box.values(), key=lambda s: s.box_id))
    selectable_summary = {
        "total_boxes": len(merged_states),
        "selectable_boxes": sum(1 for s in merged_states if _is_selectable(s)),
        "quarantined_boxes": sum(1 for s in merged_states if s.is_quarantined),
        "total_free_slots": sum(s.free_slots for s in merged_states),
        "applied_boxes": len(applied),
        "suppressed_boxes": len(suppressed),
        "untouched_boxes": len(untouched),
    }
    rejected = tuple(
        {
            "event_id": r.event_id,
            "box_id": r.box_id,
            "reason_code": r.reason_code,
            "detail": r.detail,
        }
        for r in report.rejected
    )
    return MergeOutcome(
        merged_states=merged_states,
        decisions=tuple(decisions),
        applied_box_ids=tuple(applied),
        suppressed_box_ids=tuple(suppressed),
        untouched_box_ids=tuple(untouched),
        rejected_deltas=rejected,
        selectable_summary=selectable_summary,
    )
