"""Unit tests for incremental_release: cross-generation arbitration and merge semantics."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from biobank_cryo_index.cryo_rack_ingest import RackDeltaEvent
from biobank_cryo_index.incremental_release import (
    APPLIED,
    SUPPRESSED_STALE,
    UNTOUCHED,
    IncrementalReleaseRequest,
    rule_outranks,
)
from biobank_cryo_index.pipeline import BiobankCryoPipeline


def _delta(event_id, box_id, ts, free, occ, resv, quar=0, priority=20, op="UPSERT", **over):
    base = {
        "event_id": event_id,
        "seq_no": int("".join(ch for ch in event_id if ch.isdigit()) or "1"),
        "timestamp_utc": ts,
        "dewar_id": over.get("dewar_id", "DEWAR-LN2-01"),
        "rack_id": over.get("rack_id", "RACK-A1"),
        "box_id": box_id,
        "zone": "LN2_VAPOR",
        "biosafety_level": over.get("bsl", 2),
        "box_format": "9x9",
        "free_slots": free,
        "occupied_slots": occ,
        "reserved_slots": resv,
        "quarantined_slots": quar,
        "temp_celsius": over.get("temp", -191.0),
        "rule_id": f"R-{event_id}",
        "rule_priority": priority,
        "op_type": op,
        "specimen_tags": ["pbmc"],
        "thermal_signature": [0.9, 0.1, 0.8, 0.9],
    }
    base.update(over)
    return base


class TestRuleOutranks(unittest.TestCase):
    def test_higher_priority_wins_even_when_older(self) -> None:
        wins, reason = rule_outranks(90, "2026-12-06T08:00:00Z", 50, "2026-12-06T10:00:00Z")
        self.assertTrue(wins)
        self.assertEqual(reason, "HIGHER_RULE_PRIORITY")

    def test_equal_priority_requires_strictly_newer_timestamp(self) -> None:
        wins_newer, reason_newer = rule_outranks(
            50, "2026-12-06T11:00:00Z", 50, "2026-12-06T10:00:00Z"
        )
        self.assertTrue(wins_newer)
        self.assertEqual(reason_newer, "NEWER_TIMESTAMP_AT_EQUAL_PRIORITY")

        wins_stale, reason_stale = rule_outranks(
            50, "2026-12-06T09:00:00Z", 50, "2026-12-06T10:00:00Z"
        )
        self.assertFalse(wins_stale)
        self.assertEqual(reason_stale, "STALE_TIMESTAMP_AT_EQUAL_PRIORITY")

        wins_equal, reason_equal = rule_outranks(
            50, "2026-12-06T10:00:00Z", 50, "2026-12-06T10:00:00Z"
        )
        self.assertFalse(wins_equal)
        self.assertEqual(reason_equal, "EQUAL_PRIORITY_AND_TIMESTAMP")

    def test_lower_priority_never_overwrites(self) -> None:
        wins, reason = rule_outranks(10, "2026-12-06T12:00:00Z", 80, "2026-12-06T08:00:00Z")
        self.assertFalse(wins)
        self.assertEqual(reason, "LOWER_RULE_PRIORITY")


class TestIncrementalReleaseMerge(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.pipe = BiobankCryoPipeline(state_dir=Path(self.tmp.name) / "state")
        self.baseline = self.pipe.incremental_release(
            idempotency_key="REL-BASE",
            raw_deltas=[
                _delta("EV-1001", "BOX-A", "2026-12-06T08:00:00Z", 40, 36, 5),
                _delta("EV-1002", "BOX-B", "2026-12-06T08:05:00Z", 50, 26, 5),
            ],
            expected_generation=0,
            release_ts_utc="2026-12-06T09:00:00Z",
        )
        self.assertEqual(self.baseline.new_generation_id, 1)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_partial_handover_keeps_untouched_healthy_boxes_selectable(self) -> None:
        rec = self.pipe.incremental_release(
            idempotency_key="REL-PARTIAL",
            raw_deltas=[_delta("EV-1003", "BOX-A", "2026-12-06T09:30:00Z", 30, 46, 5)],
            expected_generation=1,
            release_ts_utc="2026-12-06T10:00:00Z",
        )
        self.assertTrue(rec.accepted)
        self.assertEqual(rec.applied_box_ids, ("BOX-A",))
        self.assertEqual(rec.untouched_box_ids, ("BOX-B",))
        snap = self.pipe.committer.get_snapshot(rec.new_generation_id)
        by_box = {s.box_id: s for s in snap.rack_states}
        self.assertEqual(by_box["BOX-A"].free_slots, 30)
        self.assertEqual(by_box["BOX-B"].free_slots, 50)
        self.assertFalse(by_box["BOX-B"].is_quarantined)
        untouched = next(d for d in rec.box_decisions if d.box_id == "BOX-B")
        self.assertEqual(untouched.decision, UNTOUCHED)
        self.assertTrue(untouched.selectable_after)

    def test_late_ordinary_scanner_record_cannot_roll_back_newest_occupancy(self) -> None:
        self.pipe.incremental_release(
            idempotency_key="REL-NEWER",
            raw_deltas=[_delta("EV-1003", "BOX-A", "2026-12-06T09:30:00Z", 30, 46, 5)],
            expected_generation=1,
            release_ts_utc="2026-12-06T10:00:00Z",
        )
        rec = self.pipe.incremental_release(
            idempotency_key="REL-LATE",
            raw_deltas=[_delta("EV-1004", "BOX-A", "2026-12-06T09:00:00Z", 39, 37, 5)],
            expected_generation=2,
            release_ts_utc="2026-12-06T10:30:00Z",
        )
        self.assertEqual(rec.suppressed_box_ids, ("BOX-A",))
        decision = next(d for d in rec.box_decisions if d.box_id == "BOX-A")
        self.assertEqual(decision.decision, SUPPRESSED_STALE)
        self.assertEqual(decision.reason_code, "STALE_TIMESTAMP_AT_EQUAL_PRIORITY")
        self.assertEqual(decision.free_slots_before, decision.free_slots_after)
        self.assertEqual(decision.free_slots_after, 30)

    def test_old_order_is_adjudicated_per_box_not_accepted_whole(self) -> None:
        # An old order carries a stale BOX-A snapshot alongside a brand new BOX-C.
        rec = self.pipe.incremental_release(
            idempotency_key="REL-MIXED",
            raw_deltas=[
                _delta("EV-1005", "BOX-A", "2026-12-06T07:30:00Z", 40, 36, 5),
                _delta("EV-1006", "BOX-C", "2026-12-06T10:45:00Z", 60, 18, 3),
            ],
            expected_generation=1,
            release_ts_utc="2026-12-06T11:00:00Z",
        )
        self.assertEqual(rec.suppressed_box_ids, ("BOX-A",))
        self.assertEqual(rec.applied_box_ids, ("BOX-C",))
        snap = self.pipe.committer.get_snapshot(rec.new_generation_id)
        by_box = {s.box_id: s for s in snap.rack_states}
        # Baseline occupancy of BOX-A is preserved instead of being rolled back.
        self.assertEqual(by_box["BOX-A"].free_slots, 40)
        self.assertEqual(by_box["BOX-C"].free_slots, 60)

    def test_late_high_priority_quarantine_takes_effect_after_release(self) -> None:
        rec = self.pipe.incremental_release(
            idempotency_key="REL-Q-LATE",
            raw_deltas=[
                _delta(
                    "EV-1007", "BOX-A", "2026-12-06T07:45:00Z",
                    free=0, occ=46, resv=5, quar=30, priority=90, op="QUARANTINE",
                )
            ],
            expected_generation=1,
            release_ts_utc="2026-12-06T11:30:00Z",
        )
        self.assertEqual(rec.applied_box_ids, ("BOX-A",))
        decision = next(d for d in rec.box_decisions if d.box_id == "BOX-A")
        self.assertEqual(decision.decision, APPLIED)
        self.assertEqual(decision.reason_code, "HIGHER_RULE_PRIORITY")
        self.assertTrue(decision.selectable_before)
        self.assertFalse(decision.selectable_after)
        self.assertTrue(decision.is_quarantined_after)
        self.assertEqual(decision.free_slots_after, 0)

        search = self.pipe.search_slots(
            {"query_id": "Q1", "required_zone": "LN2_VAPOR", "required_bsl": 2}
        )
        ids = {c["box_id"] for c in search["candidates"]}
        self.assertNotIn("BOX-A", ids)
        self.assertIn("BOX-B", ids)

    def test_in_batch_conflict_winner_feeds_cross_generation_merge(self) -> None:
        """The in-batch arbitration winner (not any loser) is what cross-generation rules see."""
        rec = self.pipe.incremental_release(
            idempotency_key="REL-CONFLICT",
            raw_deltas=[
                _delta("EV-C1", "BOX-A", "2026-12-06T12:00:00Z", 20, 56, 5, priority=20),
                # Conservation-valid QUARANTINE: 0 + 46 + 5 + 30 = 81
                _delta(
                    "EV-C2", "BOX-A", "2026-12-06T07:00:00Z",
                    free=0, occ=46, resv=5, quar=30, priority=90, op="QUARANTINE",
                ),
            ],
            expected_generation=1,
            release_ts_utc="2026-12-06T13:00:00Z",
        )
        decision = next(d for d in rec.box_decisions if d.box_id == "BOX-A")
        self.assertEqual(decision.incoming_event_id, "EV-C2")
        self.assertEqual(decision.decision, APPLIED)
        self.assertEqual(decision.reason_code, "HIGHER_RULE_PRIORITY")
        self.assertTrue(decision.is_quarantined_after)
        provenance = self.pipe.incremental.box_provenance(rec.new_generation_id)
        self.assertEqual(provenance["BOX-A"]["event_id"], "EV-C2")
        self.assertEqual(provenance["BOX-A"]["rule_priority"], 90)

    def test_rejected_delta_does_not_participate_in_arbitration(self) -> None:
        bad = _delta("EV-BAD", "BOX-A", "2026-12-06T12:00:00Z", 70, 20, 5, priority=95)
        # 70+20+5 = 95 != 81 -> SLOT_CONSERVATION_MISMATCH
        rec = self.pipe.incremental_release(
            idempotency_key="REL-BAD",
            raw_deltas=[bad],
            expected_generation=1,
            release_ts_utc="2026-12-06T12:10:00Z",
        )
        self.assertTrue(rec.accepted)  # release still completes; the box is simply untouched
        self.assertEqual(rec.rejected_deltas[0]["reason_code"], "SLOT_CONSERVATION_MISMATCH")
        self.assertEqual(rec.applied_box_ids, ())
        self.assertIn("BOX-A", rec.untouched_box_ids)

    def test_stale_expected_generation_is_rejected_without_mutation(self) -> None:
        rec = self.pipe.incremental_release(
            idempotency_key="REL-STALE",
            raw_deltas=[_delta("EV-1010", "BOX-B", "2026-12-06T12:05:00Z", 45, 31, 5)],
            expected_generation=0,
            release_ts_utc="2026-12-06T12:10:00Z",
        )
        self.assertFalse(rec.accepted)
        self.assertEqual(rec.status_code, "STALE_GENERATION_CONFLICT")
        self.assertEqual(rec.base_generation_id, 1)
        self.assertEqual(self.pipe.committer.get_active_generation_id(), 1)

    def test_legacy_generation_without_provenance_uses_timestamp_fallback(self) -> None:
        """A generation created via the legacy full-commit path has no provenance rows.

        The first incremental release over it must adjudicate by timestamp at neutral
        priority instead of letting the incoming event win on a phantom priority zero.
        """
        pipe = BiobankCryoPipeline(state_dir=Path(self.tmp.name) / "legacy")
        _, legacy = pipe.commit_deltas(
            expected_generation=0,
            raw_deltas=[_delta("EV-LEG-1", "BOX-LEG", "2026-12-06T08:00:00Z", 40, 36, 5)],
            commit_ts_utc="2026-12-06T09:00:00Z",
        )
        self.assertTrue(legacy.accepted)

        stale = pipe.incremental_release(
            idempotency_key="LEG-STALE",
            raw_deltas=[_delta("EV-LEG-2", "BOX-LEG", "2026-12-06T07:00:00Z", 50, 26, 5)],
            expected_generation=1,
            release_ts_utc="2026-12-06T10:00:00Z",
        )
        decision = next(d for d in stale.box_decisions if d.box_id == "BOX-LEG")
        self.assertEqual(decision.decision, SUPPRESSED_STALE)
        self.assertEqual(decision.reason_code, "STALE_TIMESTAMP_AT_EQUAL_PRIORITY")
        self.assertEqual(decision.free_slots_after, 40)

        newer = pipe.incremental_release(
            idempotency_key="LEG-NEWER",
            raw_deltas=[_delta("EV-LEG-3", "BOX-LEG", "2026-12-06T11:00:00Z", 25, 51, 5)],
            expected_generation=2,
            release_ts_utc="2026-12-06T12:00:00Z",
        )
        applied = next(d for d in newer.box_decisions if d.box_id == "BOX-LEG")
        self.assertEqual(applied.decision, APPLIED)
        self.assertEqual(applied.free_slots_after, 25)


class TestIncrementalReleaseIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.pipe = BiobankCryoPipeline(state_dir=Path(self.tmp.name) / "state")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _release(self, key: str, expected: int = 0):
        return self.pipe.incremental_release(
            idempotency_key=key,
            raw_deltas=[_delta("EV-2001", "BOX-A", "2026-12-06T08:00:00Z", 40, 36, 5)],
            expected_generation=expected,
            release_ts_utc="2026-12-06T09:00:00Z",
        )

    def test_retry_returns_original_receipt_and_applies_once(self) -> None:
        first = self._release("REL-IDEM")
        second = self._release("REL-IDEM", expected=1)
        self.assertTrue(first.accepted)
        self.assertEqual(second.status_code, "IDEMPOTENT_REPLAY")
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(second.receipt_id, first.receipt_id)
        self.assertEqual(second.new_generation_id, first.new_generation_id)
        self.assertEqual(self.pipe.committer.get_active_generation_id(), 1)
        self.assertEqual(len(self.pipe.ledger.list_entries()), 1)
        receipts = self.pipe.incremental.list_receipts()
        self.assertEqual(len(receipts), 1)

    def test_same_key_with_different_payload_is_conflict(self) -> None:
        first = self._release("REL-DUP")
        other = self.pipe.incremental_release(
            idempotency_key="REL-DUP",
            raw_deltas=[_delta("EV-2002", "BOX-B", "2026-12-06T10:00:00Z", 20, 56, 5)],
            expected_generation=1,
            release_ts_utc="2026-12-06T10:30:00Z",
        )
        self.assertFalse(other.accepted)
        self.assertEqual(other.status_code, "REQUEST_FINGERPRINT_MISMATCH")
        self.assertEqual(other.receipt_id, first.receipt_id)
        self.assertEqual(self.pipe.committer.get_active_generation_id(), 1)

    def test_receipt_survives_pipeline_restart(self) -> None:
        first = self._release("REL-RESTART")
        state_dir = self.pipe.state_dir
        reopened = BiobankCryoPipeline(state_dir=state_dir)
        cached = reopened.incremental.get_receipt("REL-RESTART")
        self.assertIsNotNone(cached)
        retry = reopened.incremental_release(
            idempotency_key="REL-RESTART",
            raw_deltas=[_delta("EV-2001", "BOX-A", "2026-12-06T08:00:00Z", 40, 36, 5)],
            expected_generation=1,
            release_ts_utc="2026-12-06T09:00:00Z",
        )
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(retry.receipt_id, first.receipt_id)
        self.assertEqual(reopened.committer.get_active_generation_id(), 1)

    def test_missing_idempotency_key_raises(self) -> None:
        with self.assertRaises(ValueError):
            self.pipe.incremental.publish(
                IncrementalReleaseRequest(
                    idempotency_key="   ",
                    expected_generation=0,
                    raw_deltas=(),
                )
            )

    def test_concurrent_identical_retries_apply_exactly_once(self) -> None:
        import threading

        payload = [
            _delta("EV-CONC-1", "BOX-CONC", "2026-12-06T08:00:00Z", 40, 36, 5)
        ]
        statuses: list[str] = []
        errors: list[Exception] = []

        def worker() -> None:
            try:
                rec = self.pipe.incremental_release(
                    idempotency_key="CONCURRENT-KEY",
                    raw_deltas=payload,
                    expected_generation=0,
                    release_ts_utc="2026-12-06T09:00:00Z",
                )
                statuses.append(rec.status_code)
            except Exception as exc:  # pragma: no cover - surfaced via assertion below
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(statuses.count("RELEASED"), 1)
        self.assertEqual(statuses.count("IDEMPOTENT_REPLAY"), 7)
        self.assertEqual(self.pipe.committer.get_active_generation_id(), 1)
        self.assertEqual(len(self.pipe.incremental.list_receipts()), 1)
        self.assertEqual(len(self.pipe.ledger.list_entries()), 1)


if __name__ == "__main__":
    unittest.main()
