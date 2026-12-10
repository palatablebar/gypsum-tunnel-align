"""Regression tests for the narrative-driven reconciliation hardening.

Covers strict unknown-version rejection, inactive-version write rejection, abnormal
retransmission rejection, layer-by-layer wetness/temperature/pressure verification with
subtle tamper detection, adaptive deep/shallow adjudication with sealed evidence receipts,
file-DB restart consistency, and concurrent retract/reconcile consistency.
"""

from __future__ import annotations

import json
import re
import tempfile
import threading
import time
import unittest
from pathlib import Path

from gypsum_tunnel_align.board_batch_replay import (
    ReconciliationAdjudicator,
    verify_evidence_receipt,
)
from gypsum_tunnel_align.deck_board_ingest import (
    BoardMoistureSample,
    DeckBoardIngestor,
    make_synthetic_deck_samples,
)
from gypsum_tunnel_align.dryer_ckpt_store import (
    AbnormalRetransmissionError,
    DEFAULT_RULE_V1,
    DryerCheckpointStore,
    OptimisticLockError,
    RuleVersionNotFoundError,
)
from gypsum_tunnel_align.http_api import DryerHTTPDispatcher
from gypsum_tunnel_align.cli import run_cli
from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator
from gypsum_tunnel_align.tunnel_tier_reduce import (
    accumulator_to_delta,
    reduce_records_to_tiers,
)


def _samples_payload(count: int, seed: int) -> list[dict]:
    return [s.to_dict() for s in make_synthetic_deck_samples(count=count, seed=seed)]


class TestVersionAndRetransmissionGuards(unittest.TestCase):
    """Wrong-version queries, inactive writes, and conflicting retransmissions are rejected."""

    def setUp(self) -> None:
        self.orch = GypsumTunnelOrchestrator(":memory:")
        self.disp = DryerHTTPDispatcher(self.orch)

    def tearDown(self) -> None:
        self.orch.close()

    def test_unknown_version_query_returns_404_instead_of_active_state(self) -> None:
        for path in (
            "/api/v1/dryer/state?rule_version=v99-ghost",
            "/api/v1/dryer/reconcile?rule_version=v99-ghost",
        ):
            code, payload = self.disp.dispatch("GET", path)
            self.assertEqual(code, 404, msg=path)
            self.assertEqual(payload["error"], "rule_not_found")
        with self.assertRaises(RuleVersionNotFoundError):
            self.orch.get_state("v99-ghost")
        with self.assertRaises(RuleVersionNotFoundError):
            self.orch.reconcile("v99-ghost")

    def test_unknown_rollback_target_returns_404(self) -> None:
        code, payload = self.disp.dispatch(
            "POST", "/api/v1/dryer/rollback",
            json.dumps({"target_version": "v99-ghost"}).encode("utf-8"),
        )
        self.assertEqual(code, 404)
        self.assertEqual(payload["error"], "rule_not_found")

    def test_inactive_version_write_is_rejected_but_active_named_write_allowed(self) -> None:
        samples = _samples_payload(8, seed=11)
        code, payload = self.disp.dispatch(
            "POST", "/api/v1/dryer/decks",
            json.dumps({"batch_key": "inactive-target", "rule_version": "v2.0-high-density",
                         "samples": samples}).encode("utf-8"),
        )
        self.assertEqual(code, 409)
        self.assertEqual(payload["error"], "optimistic_lock_conflict")
        self.assertEqual(payload["code"], "rule_version_inactive")
        self.assertTrue(any("non-active" in d for d in [payload["detail"]]))
        # Nothing landed under the inactive version.
        self.assertEqual(self.orch.store.list_commits("v2.0-high-density"), [])

        code_unknown, payload_unknown = self.disp.dispatch(
            "POST", "/api/v1/dryer/decks",
            json.dumps({"batch_key": "unknown-target", "rule_version": "v77-nope",
                         "samples": samples}).encode("utf-8"),
        )
        self.assertEqual(code_unknown, 404)
        self.assertEqual(payload_unknown["error"], "rule_not_found")

        code_ok, payload_ok = self.disp.dispatch(
            "POST", "/api/v1/dryer/decks",
            json.dumps({"batch_key": "active-target", "rule_version": "v1.0-std-gypsum",
                         "samples": samples}).encode("utf-8"),
        )
        self.assertEqual(code_ok, 200)
        self.assertEqual(payload_ok["submitted_rule_version"], "v1.0-std-gypsum")

    def test_conflicting_retransmission_is_rejected_identical_replay_is_idempotent(self) -> None:
        first = _samples_payload(6, seed=21)
        code1, p1 = self.disp.dispatch(
            "POST", "/api/v1/dryer/decks",
            json.dumps({"batch_key": "retx", "samples": first}).encode("utf-8"),
        )
        self.assertEqual(code1, 200)
        self.assertFalse(p1["commit"]["idempotent_replay"])
        digest1 = p1["checkpoint_digest"]

        code_same, p_same = self.disp.dispatch(
            "POST", "/api/v1/dryer/decks",
            json.dumps({"batch_key": "retx", "samples": first}).encode("utf-8"),
        )
        self.assertEqual(code_same, 200)
        self.assertTrue(p_same["commit"]["idempotent_replay"])
        self.assertEqual(p_same["checkpoint_digest"], digest1)

        conflicting = _samples_payload(8, seed=22)
        code_bad, p_bad = self.disp.dispatch(
            "POST", "/api/v1/dryer/decks",
            json.dumps({"batch_key": "retx", "samples": conflicting}).encode("utf-8"),
        )
        self.assertEqual(code_bad, 409)
        self.assertEqual(p_bad["code"], "abnormal_retransmission")
        # The original ledger payload and digest are untouched.
        ledger = [c for c in self.orch.store.list_commits("v1.0-std-gypsum") if c["batch_key"] == "retx"]
        self.assertEqual(len(ledger), 1)
        self.assertEqual(ledger[0]["record_count"], 6)

        # Store-level contract: a different payload for the same key raises the conflict type,
        # which is itself an OptimisticLockError (maps to HTTP 409).
        rule = self.orch.store.get_active_rule()
        other_records = DeckBoardIngestor().ingest(make_synthetic_deck_samples(count=8, seed=22)).records
        other_snap = reduce_records_to_tiers(other_records, rule)
        other_deltas = [accumulator_to_delta(a) for a in other_snap.accumulators.values()]
        with self.assertRaises(AbnormalRetransmissionError):
            self.orch.store.commit_tier_deltas("retx", rule.rule_version, other_deltas, "different-digest")
        self.assertIsInstance(AbnormalRetransmissionError("x"), OptimisticLockError)


class TestLayerWiseReconciliationAndEvidence(unittest.TestCase):
    """Reconciliation truly verifies integer wetness/temp/pressure values and seals evidence."""

    def setUp(self) -> None:
        self.orch = GypsumTunnelOrchestrator(":memory:")
        self.disp = DryerHTTPDispatcher(self.orch)
        for key, count, seed in (("batch-a", 12, 31), ("batch-b", 10, 32)):
            code, _ = self.disp.dispatch(
                "POST", "/api/v1/dryer/decks",
                json.dumps({"batch_key": key, "samples": _samples_payload(count, seed)}).encode("utf-8"),
            )
            self.assertEqual(code, 200)

    def tearDown(self) -> None:
        self.orch.close()

    def test_healthy_reconcile_passes_with_sealed_persisted_evidence(self) -> None:
        code, p = self.disp.dispatch("GET", "/api/v1/dryer/reconcile")
        self.assertEqual(code, 200)
        # Legacy contract keys remain stable.
        self.assertIn("counts_reconciled", p)
        self.assertTrue(p["counts_reconciled"])
        self.assertTrue(p["parity_probe"]["passed"])
        self.assertEqual(p["verdict"], "PASS")
        self.assertTrue(p["values_reconciled"])
        self.assertTrue(p["reconciled"])

        audit = p["audit"]
        self.assertEqual(audit["mismatched_layers"], 0)
        self.assertGreaterEqual(audit["deep_checked_batches"] + audit["shallow_checked_batches"], 2)
        receipt = p["evidence"]
        self.assertTrue(receipt["receipt_id"].startswith("RCP-"))
        self.assertEqual(len(receipt["evidence_hash"]), 64)
        self.assertTrue(verify_evidence_receipt(receipt))
        self.assertTrue(audit["evidence_persisted"])

        history = self.orch.list_reconcile_evidence()
        self.assertTrue(any(e["receipt_id"] == receipt["receipt_id"] for e in history))

        code_list, p_list = self.disp.dispatch("GET", "/api/v1/dryer/evidence?rule_version=v1.0-std-gypsum")
        self.assertEqual(code_list, 200)
        self.assertGreaterEqual(p_list["count"], 1)
        code_one, p_one = self.disp.dispatch(
            "GET", f"/api/v1/dryer/evidence?receipt_id={receipt['receipt_id']}"
        )
        self.assertEqual(code_one, 200)
        self.assertEqual(p_one["evidence"]["evidence_hash"], receipt["evidence_hash"])
        code_missing, p_missing = self.disp.dispatch(
            "GET", "/api/v1/dryer/evidence?receipt_id=RCP-does-not-exist"
        )
        self.assertEqual(code_missing, 404)
        self.assertEqual(p_missing["error"], "evidence_not_found")

    def test_subtle_wetness_integer_deviation_is_detected_and_ruled_fail_with_credential(self) -> None:
        # Shallow count-only reconciliation would miss this: a single 7-micro-unit wetness sum tamper.
        conn = self.orch.store._conn
        conn.execute(
            "UPDATE tier_checkpoints SET sum_wet_dev_q = sum_wet_dev_q + 7 "
            "WHERE rule_version='v1.0-std-gypsum' AND zone_id='ZONE-A' AND deck_level=1"
        )
        code, p = self.disp.dispatch("GET", "/api/v1/dryer/reconcile?mode=deep")
        self.assertEqual(code, 200)  # Audit endpoints return the ruling in-band.
        self.assertEqual(p["verdict"], "FAIL")
        self.assertFalse(p["reconciled"])
        self.assertFalse(p["values_reconciled"])
        audit = p["audit"]
        self.assertGreaterEqual(audit["mismatched_layers"], 1)
        finding = next(f for f in audit["findings"] if f["zone_id"] == "ZONE-A" and f["deck_level"] == 1)
        self.assertEqual(finding["field_diffs"].get("sum_wet_dev_q"), 7)
        self.assertGreater(finding["max_wetness_abs_delta"], 0.0)
        self.assertLess(finding["max_wetness_abs_delta"], 1e-6)  # subtle, but real
        failed_checks = [c["name"] for c in audit["checks"] if not c["passed"]]
        self.assertIn("layer_exact_integer_match", failed_checks)
        # The adverse ruling is itself left as a verifiable credential.
        self.assertEqual(p["evidence"]["verdict"], "FAIL")
        self.assertTrue(verify_evidence_receipt(p["evidence"]))
        stored = self.orch.get_reconcile_evidence(p["evidence"]["receipt_id"])
        self.assertEqual(stored["verdict"], "FAIL")

    def test_ledger_delta_corruption_is_detected(self) -> None:
        conn = self.orch.store._conn
        row = conn.execute(
            "SELECT deltas_json FROM deck_commits WHERE batch_key='batch-a'"
        ).fetchone()
        # Flip one integer micro-sum inside the stored ledger delta JSON.
        corrupted = re.sub(
            r'("sum_wet_dev_q":")(\d+)',
            lambda m: m.group(1) + str(int(m.group(2)) + 1000),
            str(row["deltas_json"]),
            count=1,
        )
        self.assertNotEqual(corrupted, row["deltas_json"])
        conn.execute("UPDATE deck_commits SET deltas_json=? WHERE batch_key='batch-a'", (corrupted,))
        p = self.orch.reconcile(mode="deep")
        self.assertEqual(p["verdict"], "FAIL")
        self.assertGreaterEqual(p["audit"]["mismatched_layers"], 1)


class TestAdaptiveAdjudicationPolicy(unittest.TestCase):
    """Adaptive mode targets high-risk batches and deterministically samples the rest within budget."""

    def _commit_low_risk_batches(self, store: DryerCheckpointStore, count: int) -> None:
        rule = store.get_active_rule()
        ingestor = DeckBoardIngestor()
        zones = ("ZONE-A", "ZONE-B", "ZONE-C", "ZONE-D")
        for i in range(count):
            samples = [
                BoardMoistureSample(f"LOW-{i}-{zone}", zone, 1, 1000 + i * 4 + zi, 12.5, 150.0, 420.0)
                for zi, zone in enumerate(zones)
            ]
            records = ingestor.ingest(samples).records
            snap = reduce_records_to_tiers(records, rule)
            deltas = [accumulator_to_delta(acc) for acc in snap.accumulators.values()]
            store.commit_tier_deltas(f"low-{i:03d}", rule.rule_version, deltas, snap.digest)

    def test_adaptive_budget_sampling_is_deterministic_and_modes_cover_all(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            rule = store.get_active_rule()
            self._commit_low_risk_batches(store, 30)
            adj = ReconciliationAdjudicator()

            r1 = adj.adjudicate(store, rule, mode="adaptive", deep_budget=8)
            r2 = adj.adjudicate(store, rule, mode="adaptive", deep_budget=8)
            self.assertEqual(r1.verdict, "PASS")
            self.assertEqual(r1.deep_checked_batches, 8)
            self.assertEqual(r1.shallow_checked_batches, 22)
            deep1 = {b.batch_key for b in r1.batches if b.check_depth == "deep"}
            deep2 = {b.batch_key for b in r2.batches if b.check_depth == "deep"}
            self.assertEqual(deep1, deep2)  # deterministic risk-ranked sample

            deep_report = adj.adjudicate(store, rule, mode="deep")
            self.assertEqual(deep_report.deep_checked_batches, 30)
            self.assertEqual(deep_report.shallow_checked_batches, 0)

            shallow_report = adj.adjudicate(store, rule, mode="shallow")
            self.assertEqual(shallow_report.deep_checked_batches, 0)
            self.assertEqual(shallow_report.shallow_checked_batches, 30)

            with self.assertRaises(ValueError):
                adj.adjudicate(store, rule, mode="bogus")
        finally:
            store.close()

    def test_high_risk_batch_is_always_deep_even_with_zero_budget(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            rule = store.get_active_rule()
            self._commit_low_risk_batches(store, 10)
            ingestor = DeckBoardIngestor()
            hot = [BoardMoistureSample("HOT-1", "ZONE-A", 1, 9000, 30.0, 150.0, 420.0)]
            snap = reduce_records_to_tiers(ingestor.ingest(hot).records, rule)
            store.commit_tier_deltas(
                "high-risk-1", rule.rule_version,
                [accumulator_to_delta(a) for a in snap.accumulators.values()], snap.digest,
            )
            report = ReconciliationAdjudicator().adjudicate(
                store, rule, mode="adaptive", deep_budget=0
            )
            self.assertEqual(report.verdict, "PASS")
            self.assertEqual(report.high_risk_batches, 1)
            hot_ruling = next(b for b in report.batches if b.batch_key == "high-risk-1")
            self.assertEqual(hot_ruling.risk_level, "high")
            self.assertEqual(hot_ruling.check_depth, "deep")
            self.assertEqual(report.deep_checked_batches, 1)
        finally:
            store.close()


class TestRestartAndConcurrency(unittest.TestCase):
    """Reconciliation stays consistent across process restart and concurrent retract/reconcile."""

    def test_file_db_restart_reproduces_verdict_digest_and_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "shift.db")
            orch = GypsumTunnelOrchestrator(db_path)
            try:
                for i in range(6):
                    orch.submit_deck_batch(
                        f"restart-{i}", make_synthetic_deck_samples(count=10, seed=400 + i),
                        apply_valve_step=False,
                    )
                for key in ("restart-0", "restart-2"):
                    orch.retract_deck_batch(key)
                before = orch.reconcile()
                self.assertEqual(before["verdict"], "PASS")
                digest = before["checkpoint_digest"]
                snap_digest = before["snapshot_digest"]
                receipt_id = before["evidence"]["receipt_id"]
            finally:
                orch.close()

            reopened = GypsumTunnelOrchestrator(db_path)
            try:
                after = reopened.reconcile()
                self.assertEqual(after["verdict"], "PASS")
                self.assertEqual(after["checkpoint_digest"], digest)
                self.assertEqual(after["snapshot_digest"], snap_digest)
                self.assertEqual(after["evidence"]["receipt_id"], receipt_id)
                self.assertTrue(verify_evidence_receipt(after["evidence"]))
                history = reopened.list_reconcile_evidence()
                self.assertTrue(any(e["receipt_id"] == receipt_id for e in history))
                self.assertEqual(reopened.get_state()["active_commit_count"], 4)
            finally:
                reopened.close()

    def test_concurrent_retracts_and_reconciles_leave_consistent_ledger(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        errors: list[str] = []
        try:
            for i in range(12):
                orch.submit_deck_batch(
                    f"cc-{i:02d}", make_synthetic_deck_samples(count=8, seed=600 + i),
                    apply_valve_step=False,
                )

            def retract_group(indexes: list[int]) -> None:
                try:
                    for i in indexes:
                        orch.retract_deck_batch(f"cc-{i:02d}")
                except Exception as exc:  # pragma: no cover - recorded for assertion
                    errors.append(f"retract: {type(exc).__name__}: {exc}")

            def reconcile_loop(rounds: int) -> None:
                try:
                    for _ in range(4):
                        report = orch.reconcile(mode="adaptive", deep_budget=8)
                        if report["verdict"] != "PASS":
                            errors.append(f"reconcile verdict {report['verdict']}")
                except Exception as exc:  # pragma: no cover
                    errors.append(f"reconcile: {type(exc).__name__}: {exc}")

            threads = [
                threading.Thread(target=retract_group, args=(list(range(0, 6)),)),
                threading.Thread(target=retract_group, args=(list(range(6, 12)),)),
                threading.Thread(target=reconcile_loop, args=(4,)),
                threading.Thread(target=reconcile_loop, args=(4,)),
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=60)
                self.assertFalse(t.is_alive(), "concurrency worker timed out")
            self.assertEqual(errors, [])

            final = orch.reconcile(mode="deep")
            self.assertEqual(final["verdict"], "PASS", msg=str(final["audit"]["checks"]))
            self.assertEqual(final["audit"]["active_batches"], 0)
            self.assertTrue(final["counts_reconciled"])
            self.assertTrue(final["values_reconciled"])
        finally:
            orch.close()

    def test_long_shift_adaptive_reconcile_is_fast_and_complete(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            for i in range(60):
                orch.submit_deck_batch(
                    f"long-{i:03d}", make_synthetic_deck_samples(count=8, seed=800 + i),
                    apply_valve_step=False,
                )
            started = time.perf_counter()
            report = orch.reconcile(mode="adaptive", deep_budget=12)
            elapsed = time.perf_counter() - started
            self.assertEqual(report["verdict"], "PASS")
            self.assertLess(elapsed, 5.0)
            audit = report["audit"]
            self.assertEqual(
                audit["deep_checked_batches"] + audit["shallow_checked_batches"],
                audit["active_batches"],
            )
            self.assertLessEqual(
                audit["deep_checked_batches"], audit["high_risk_batches"] + 12
            )
        finally:
            orch.close()


class TestReconcileCli(unittest.TestCase):
    def test_cli_reconcile_command_reports_verdict(self) -> None:
        code, payload = run_cli(["reconcile", "--mode", "shallow"])
        self.assertEqual(code, 0)
        assert payload is not None
        self.assertEqual(payload["verdict"], "PASS")
        self.assertIn("evidence", payload)


if __name__ == "__main__":
    unittest.main()
