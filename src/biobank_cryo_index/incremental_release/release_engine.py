"""Incremental slot-index release engine with idempotent, cross-generation arbitration."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from biobank_cryo_index.aliquot_slot_matcher.service import AliquotSlotMatcherService
from biobank_cryo_index.biobank_index_ledger.contracts import LedgerAppendRequest
from biobank_cryo_index.biobank_index_ledger.service import BiobankIndexLedgerService
from biobank_cryo_index.biosafety_dual_index.service import BiosafetyDualIndexService
from biobank_cryo_index.core.cryo_sqlite import compute_payload_hash, open_wal_db
from biobank_cryo_index.cryo_gen_committer.contracts import CommitRequest
from biobank_cryo_index.cryo_gen_committer.snapshot_committer import CryoGenerationCommitter
from biobank_cryo_index.cryo_rack_ingest.contracts import (
    MaintenanceInterval,
    RackDeltaEvent,
)
from biobank_cryo_index.cryo_rack_ingest.rack_stream import _arbitration_sort_key
from biobank_cryo_index.cryo_rack_ingest.service import CryoRackIngestService
from biobank_cryo_index.dewar_tombstone_map.contracts import (
    DewarMaintenanceWindow,
    ThermalExcursionEvent,
)
from biobank_cryo_index.dewar_tombstone_map.service import DewarTombstoneService

from .contracts import (
    IDEMPOTENT_REPLAY,
    REQUEST_FINGERPRINT_MISMATCH,
    IncrementalReleaseReceipt,
    IncrementalReleaseRequest,
    merge_batch_into_active,
)
from .release_store import IncrementalReleaseStore


def _summarize_slots(states: tuple[Any, ...]) -> dict[str, int]:
    return {
        "total_capacity": sum(s.capacity for s in states),
        "free_slots": sum(s.free_slots for s in states),
        "occupied_slots": sum(s.occupied_slots for s in states),
        "reserved_slots": sum(s.reserved_slots for s in states),
        "quarantined_slots": sum(s.quarantined_slots for s in states),
    }


class IncrementalReleaseService:
    """Publishes partial scanner batches as new generations without regressing newer occupancy."""

    def __init__(
        self,
        db_path: str,
        ingest: CryoRackIngestService,
        committer: CryoGenerationCommitter,
        dual_index: BiosafetyDualIndexService,
        tombstones: DewarTombstoneService,
        matcher: AliquotSlotMatcherService,
        ledger: BiobankIndexLedgerService,
        config_params: dict[str, Any],
    ) -> None:
        self._db_path = db_path
        self._ingest = ingest
        self._committer = committer
        self._dual_index = dual_index
        self._tombstones = tombstones
        self._matcher = matcher
        self._ledger = ledger
        self._config_params = config_params
        self._store = IncrementalReleaseStore(db_path)

    def _receipt_id(self, idempotency_key: str) -> str:
        return "rel-" + hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:12]

    def get_receipt(self, idempotency_key: str) -> dict[str, Any] | None:
        return self._store.fetch_receipt(idempotency_key)

    def list_receipts(self) -> list[dict[str, Any]]:
        return self._store.list_receipts()

    def release(self, request: IncrementalReleaseRequest) -> IncrementalReleaseReceipt:
        """Execute an idempotent incremental release; retries return the original receipt."""
        if not request.idempotency_key or not request.idempotency_key.strip():
            raise ValueError("idempotency_key is required for incremental release")

        fingerprint = compute_payload_hash(request.fingerprint_payload())
        receipt_id = self._receipt_id(request.idempotency_key)

        # Fast path: a previously completed request is replayed without any state mutation.
        cached = self._store.fetch_receipt(request.idempotency_key)
        if cached is not None:
            return self._replay_receipt(cached, fingerprint, request)

        events = [RackDeltaEvent.from_dict(d) for d in request.raw_deltas]
        windows_ingest = [
            MaintenanceInterval(
                window_id=str(w["window_id"]),
                target_id=str(w["target_id"]),
                start_utc=str(w["start_utc"]),
                end_utc=str(w["end_utc"]),
                reason=str(w.get("reason", "")),
            )
            for w in request.raw_windows
            if str(w.get("policy_mode", "MASK_ALL")).upper() != "ALLOW_ONLY"
        ]
        active_gen = self._committer.current_active_generation()
        report = self._ingest.ingest_deltas(
            events=events,
            maintenance_windows=windows_ingest,
            generation_id=active_gen,
        )
        # Re-pick the actual arbitration winner per box using the same deterministic ordering
        # as the ingest arbiter, excluding events that failed validation.
        rejected_ids = {r.event_id for r in report.rejected}
        validated_box_events: dict[str, list[RackDeltaEvent]] = {}
        for ev in events:
            if ev.event_id not in rejected_ids:
                validated_box_events.setdefault(ev.box_id, []).append(ev)
        events_by_box = {
            box_id: sorted(evs, key=_arbitration_sort_key)[0]
            for box_id, evs in validated_box_events.items()
        }

        active_snapshot = self._committer.load_snapshot(active_gen) if active_gen > 0 else None
        active_states = active_snapshot.rack_states if active_snapshot is not None else ()
        incumbent_meta = (
            self._store.load_box_provenance(active_gen) if active_snapshot is not None else {}
        )

        merge = merge_batch_into_active(
            report=report,
            active_states=tuple(active_states),
            incumbent_meta=incumbent_meta,
            events_by_box=events_by_box,
        )

        excursions = tuple(ThermalExcursionEvent.from_dict(e) for e in request.raw_excursions)
        windows = tuple(DewarMaintenanceWindow.from_dict(w) for w in request.raw_windows)

        conn = self._store.open_tx()
        try:
            # Re-check inside the transaction to serialize concurrent retries on the same key.
            tx_cached = self._store.fetch_receipt_within_tx(conn, request.idempotency_key)
            if tx_cached is not None:
                conn.execute("ROLLBACK;")
                return self._replay_receipt(tx_cached, fingerprint, request)

            ptr = conn.execute(
                "SELECT active_generation_id FROM cryo_active_pointer WHERE singleton_id = 1"
            ).fetchone()
            current_gen = int(ptr["active_generation_id"]) if ptr is not None else 0
            if request.expected_generation != current_gen:
                conn.execute("ROLLBACK;")
                return IncrementalReleaseReceipt(
                    receipt_id=receipt_id,
                    idempotency_key=request.idempotency_key,
                    accepted=False,
                    idempotent_replay=False,
                    status_code="STALE_GENERATION_CONFLICT",
                    base_generation_id=current_gen,
                    new_generation_id=current_gen,
                    config_hash="",
                    state_hash="",
                    released_at_utc=request.release_ts_utc,
                    operator_id=request.operator_id,
                    reason=request.reason,
                    batch_box_ids=tuple(sorted({d.box_id for d in events})),
                    applied_box_ids=(),
                    suppressed_box_ids=(),
                    untouched_box_ids=(),
                    rejected_deltas=merge.rejected_deltas,
                    box_decisions=(),
                    selectable_summary={},
                    error_detail=(
                        f"Expected generation {request.expected_generation}, "
                        f"but active generation is {current_gen}"
                    ),
                )

            max_row = conn.execute(
                "SELECT COALESCE(MAX(generation_id), 0) AS mx FROM cryo_generations"
            ).fetchone()
            new_gen = int(max_row["mx"]) + 1
            commit_req = CommitRequest(
                expected_generation=current_gen,
                rack_states=merge.merged_states,
                excursions=excursions,
                windows=windows,
                config_params=self._config_params,
                operator_id=request.operator_id,
                commit_ts_utc=request.release_ts_utc,
                reason=request.reason,
            )
            snapshot = self._committer.build_snapshot(
                new_generation_id=new_gen,
                parent_generation_id=current_gen,
                req=commit_req,
            )
            self._committer.insert_generation_within_tx(conn, current_gen, snapshot)

            provenance_rows = self._build_provenance_rows(
                merge=merge,
                events_by_box=events_by_box,
                incumbent_meta=incumbent_meta,
                active_states=tuple(active_states),
            )
            self._store.replace_box_provenance_within_tx(conn, new_gen, provenance_rows)

            receipt = IncrementalReleaseReceipt(
                receipt_id=receipt_id,
                idempotency_key=request.idempotency_key,
                accepted=True,
                idempotent_replay=False,
                status_code="RELEASED",
                base_generation_id=current_gen,
                new_generation_id=new_gen,
                config_hash=snapshot.config_hash,
                state_hash=snapshot.state_hash,
                released_at_utc=request.release_ts_utc,
                operator_id=request.operator_id,
                reason=request.reason,
                batch_box_ids=tuple(sorted(events_by_box)),
                applied_box_ids=merge.applied_box_ids,
                suppressed_box_ids=merge.suppressed_box_ids,
                untouched_box_ids=merge.untouched_box_ids,
                rejected_deltas=merge.rejected_deltas,
                box_decisions=merge.decisions,
                selectable_summary=merge.selectable_summary,
                snapshot_path=snapshot.snapshot_path,
            )
            self._store.save_receipt_within_tx(
                conn=conn,
                idempotency_key=request.idempotency_key,
                receipt_id=receipt_id,
                request_fingerprint=fingerprint,
                base_generation_id=current_gen,
                new_generation_id=new_gen,
                status_code="RELEASED",
                accepted=True,
                released_at_utc=request.release_ts_utc,
                receipt=receipt.to_dict(),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

        propagation = self._propagate(snapshot, current_gen, receipt_id)
        propagated = propagation["propagated_modules"]
        ledger_id = propagation["ledger_entry_id"]
        enriched_dict = receipt.to_dict()
        enriched_dict["propagated_modules"] = list(propagated)
        enriched_dict["ledger_entry_id"] = ledger_id
        final_receipt = IncrementalReleaseReceipt.from_dict(enriched_dict)
        # Persist the enrichment (ledger entry / propagation) on the existing receipt row.
        self._enrich_receipt(request.idempotency_key, final_receipt.to_dict())
        return final_receipt

    def _replay_receipt(
        self,
        cached: dict[str, Any],
        fingerprint: str,
        request: IncrementalReleaseRequest,
    ) -> IncrementalReleaseReceipt:
        if cached["request_fingerprint"] != fingerprint:
            original = cached["receipt"]
            return IncrementalReleaseReceipt(
                receipt_id=str(original["receipt_id"]),
                idempotency_key=request.idempotency_key,
                accepted=False,
                idempotent_replay=False,
                status_code=REQUEST_FINGERPRINT_MISMATCH,
                base_generation_id=int(original["base_generation_id"]),
                new_generation_id=int(original["new_generation_id"]),
                config_hash=str(original.get("config_hash", "")),
                state_hash=str(original.get("state_hash", "")),
                released_at_utc=request.release_ts_utc,
                operator_id=request.operator_id,
                reason=request.reason,
                batch_box_ids=(),
                applied_box_ids=(),
                suppressed_box_ids=(),
                untouched_box_ids=(),
                rejected_deltas=(),
                box_decisions=(),
                selectable_summary={},
                error_detail=(
                    "idempotency_key was already used with a different request payload; "
                    "the original receipt remains authoritative"
                ),
            )
        original = dict(cached["receipt"])
        original["idempotent_replay"] = True
        original["status_code"] = IDEMPOTENT_REPLAY
        return IncrementalReleaseReceipt.from_dict(original)

    def _enrich_receipt(self, idempotency_key: str, receipt_dict: dict[str, Any]) -> None:
        conn = open_wal_db(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "UPDATE cryo_incremental_release_receipts SET receipt_json = ? WHERE idempotency_key = ?",
                (
                    json.dumps(receipt_dict, sort_keys=True, ensure_ascii=False),
                    idempotency_key,
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def _propagate(self, snapshot: Any, from_gen: int, receipt_id: str) -> dict[str, Any]:
        propagated: list[str] = []
        masked_boxes = snapshot.masked_count
        if self._tombstones is not None:
            mask = self._tombstones.on_generation_updated(
                generation_id=snapshot.generation_id,
                config_hash=snapshot.config_hash,
                rack_states=snapshot.rack_states,
                excursions=snapshot.excursions,
                windows=snapshot.windows,
                eval_timestamp_utc=snapshot.committed_at_utc,
            )
            masked_boxes = len(mask.masked_boxes)
            propagated.append("dewar_tombstone_map")
        if self._dual_index is not None:
            indexing_cfg = self._config_params.get("indexing", {})
            self._dual_index.on_generation_updated(
                generation_id=snapshot.generation_id,
                config_hash=snapshot.config_hash,
                states=snapshot.rack_states,
                bm25_k1=indexing_cfg.get("bm25_k1"),
                bm25_b=indexing_cfg.get("bm25_b"),
            )
            propagated.append("biosafety_dual_index")
        if self._matcher is not None:
            self._matcher.on_generation_updated(
                generation_id=snapshot.generation_id,
                config_hash=snapshot.config_hash,
            )
            propagated.append("aliquot_slot_matcher")

        ledger_id = ""
        if self._ledger is not None:
            slots = _summarize_slots(snapshot.rack_states)
            entry = self._ledger.append_entry(
                LedgerAppendRequest(
                    idempotency_key=(
                        f"INCREMENTAL_RELEASE:{receipt_id}:{from_gen}->"
                        f"{snapshot.generation_id}:{snapshot.state_hash}"
                    ),
                    event_type="COMMIT",
                    from_generation_id=from_gen,
                    to_generation_id=snapshot.generation_id,
                    config_hash=snapshot.config_hash,
                    state_hash=snapshot.state_hash,
                    total_capacity=slots["total_capacity"],
                    free_slots=slots["free_slots"],
                    occupied_slots=slots["occupied_slots"],
                    reserved_slots=slots["reserved_slots"],
                    quarantined_slots=slots["quarantined_slots"],
                    masked_boxes=masked_boxes,
                    recorded_at_utc=snapshot.committed_at_utc,
                    details={
                        "reason": snapshot.reason,
                        "operator_id": snapshot.operator_id,
                        "snapshot_path": snapshot.snapshot_path,
                        "receipt_id": receipt_id,
                        "release_mode": "INCREMENTAL",
                    },
                )
            )
            ledger_id = entry.entry_id
            propagated.append("biobank_index_ledger")
        return {"propagated_modules": tuple(propagated), "ledger_entry_id": ledger_id}

    def _build_provenance_rows(
        self,
        merge: Any,
        events_by_box: dict[str, RackDeltaEvent],
        incumbent_meta: dict[str, dict[str, Any]],
        active_states: tuple[Any, ...],
    ) -> tuple[dict[str, Any], ...]:
        rows: list[dict[str, Any]] = []
        active_by_box = {s.box_id: s for s in active_states}
        applied_set = set(merge.applied_box_ids)
        for state in merge.merged_states:
            box_id = state.box_id
            if box_id in applied_set and box_id in events_by_box:
                winner = events_by_box[box_id]
                rows.append(
                    {
                        "box_id": box_id,
                        "winning_event_id": winner.event_id,
                        "winning_rule_id": winner.rule_id,
                        "rule_priority": winner.rule_priority,
                        "event_ts_utc": winner.timestamp_utc,
                        "op_type": winner.op_type,
                    }
                )
            else:
                meta = incumbent_meta.get(box_id)
                if meta is not None:
                    rows.append(
                        {
                            "box_id": box_id,
                            "winning_event_id": meta["event_id"],
                            "winning_rule_id": meta["rule_id"],
                            "rule_priority": meta["rule_priority"],
                            "event_ts_utc": meta["event_ts_utc"],
                            "op_type": meta["op_type"],
                        }
                    )
                else:
                    incumbent = active_by_box[box_id]
                    # No provenance (legacy generation): record neutral metadata so the next
                    # release adjudicates purely on timestamps instead of a phantom priority.
                    rows.append(
                        {
                            "box_id": box_id,
                            "winning_event_id": incumbent.winning_event_id,
                            "winning_rule_id": incumbent.winning_rule_id,
                            "rule_priority": 0,
                            "event_ts_utc": incumbent.updated_at_utc,
                            "op_type": "UPSERT",
                        }
                    )
        return tuple(rows)
