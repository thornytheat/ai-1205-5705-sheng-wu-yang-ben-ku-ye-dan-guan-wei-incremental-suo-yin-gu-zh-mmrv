"""Public facade for idempotent incremental slot-index releases."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from biobank_cryo_index.aliquot_slot_matcher.service import AliquotSlotMatcherService
from biobank_cryo_index.biobank_index_ledger.service import BiobankIndexLedgerService
from biobank_cryo_index.biosafety_dual_index.service import BiosafetyDualIndexService
from biobank_cryo_index.cryo_gen_committer.snapshot_committer import CryoGenerationCommitter
from biobank_cryo_index.cryo_rack_ingest.service import CryoRackIngestService
from biobank_cryo_index.dewar_tombstone_map.service import DewarTombstoneService

from .contracts import IncrementalReleaseReceipt, IncrementalReleaseRequest
from .release_engine import IncrementalReleaseService


class IncrementalReleaseFacade:
    """Thin facade adapting the shared pipeline services to the release engine."""

    def __init__(
        self,
        db_path: str | Path,
        ingest: CryoRackIngestService,
        committer: CryoGenerationCommitter,
        dual_index: BiosafetyDualIndexService,
        tombstones: DewarTombstoneService,
        matcher: AliquotSlotMatcherService,
        ledger: BiobankIndexLedgerService,
        config_params: dict[str, Any],
    ) -> None:
        self._engine = IncrementalReleaseService(
            db_path=db_path,
            ingest=ingest,
            committer=committer,
            dual_index=dual_index,
            tombstones=tombstones,
            matcher=matcher,
            ledger=ledger,
            config_params=config_params,
        )

    def publish(self, request: IncrementalReleaseRequest) -> IncrementalReleaseReceipt:
        return self._engine.release(request)

    def get_receipt(self, idempotency_key: str) -> dict[str, Any] | None:
        return self._engine.get_receipt(idempotency_key)

    def list_receipts(self) -> list[dict[str, Any]]:
        return self._engine.list_receipts()

    def box_provenance(self, generation_id: int) -> dict[str, dict[str, Any]]:
        """Return winning event metadata per box for the given generation."""
        return self._engine._store.load_box_provenance(generation_id)
