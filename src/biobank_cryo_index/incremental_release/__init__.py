"""Idempotent incremental slot-index release subpackage."""

from .contracts import (
    APPLIED,
    IDEMPOTENT_REPLAY,
    REQUEST_FINGERPRINT_MISMATCH,
    SUPPRESSED_STALE,
    UNTOUCHED,
    BoxChangeDecision,
    IncrementalReleaseReceipt,
    IncrementalReleaseRequest,
    MergeOutcome,
    merge_batch_into_active,
    rule_outranks,
)
from .release_engine import IncrementalReleaseService
from .release_store import IncrementalReleaseStore
from .service import IncrementalReleaseFacade

__all__ = [
    "APPLIED",
    "IDEMPOTENT_REPLAY",
    "REQUEST_FINGERPRINT_MISMATCH",
    "SUPPRESSED_STALE",
    "UNTOUCHED",
    "BoxChangeDecision",
    "IncrementalReleaseFacade",
    "IncrementalReleaseReceipt",
    "IncrementalReleaseRequest",
    "IncrementalReleaseService",
    "IncrementalReleaseStore",
    "MergeOutcome",
    "merge_batch_into_active",
    "rule_outranks",
]
