"""Five-mode parity verification, fault-replay harness, adaptive reconciliation, and benchmarks."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import random
import time
import tracemalloc
from typing import Any, Sequence

from gypsum_tunnel_align.board_batch_replay.types import (
    AuditCheck,
    BatchAdjudication,
    BenchmarkResult,
    FaultCheckOutcome,
    FaultReplayReport,
    FiveModeParityReport,
    LayerReconcileFinding,
    ReconciliationReport,
)
from gypsum_tunnel_align.calcine_drift_guard.api import compute_stable_risk_weights
from gypsum_tunnel_align.core_wetness_align.api import compute_shifted_moments
from gypsum_tunnel_align.deck_board_ingest.api import DeckBoardIngestor, make_synthetic_deck_samples
from gypsum_tunnel_align.deck_board_ingest.types import BoardMoistureSample, IngestPolicy, MaskedBoardRecord
from gypsum_tunnel_align.dryer_ckpt_store.api import DEFAULT_RULE_V1, DEFAULT_RULE_V2, DryerCheckpointStore
from gypsum_tunnel_align.dryer_ckpt_store.types import DryerRuleVersion, LedgerEntry, OptimisticLockError
from gypsum_tunnel_align.steam_valve_step.api import SteamValveController, compute_valve_update_from_snapshot
from gypsum_tunnel_align.steam_valve_step.types import ValveStepResult
from gypsum_tunnel_align.tunnel_tier_reduce.api import (
    MICRO_SCALE,
    TunnelTierReducer,
    accumulator_from_checkpoint,
    accumulator_from_delta,
    accumulator_to_delta,
    materialize_summary,
    merge_tier_maps,
    merge_two_accumulators,
    reduce_records_to_tiers,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierAccumulator, TierMismatchError, TierReductionSnapshot

RECONCILE_VALUE_TOL = 1e-12
ADAPTIVE_MODES: tuple[str, ...] = ("adaptive", "deep", "shallow")
DEFAULT_DEEP_BUDGET = 12
# Risk thresholds on per-tier mean micro-unit deviations. Wetness anchor is the target center;
# the exhaust-temp anchor is the over-burn LIMIT, so only positive (over-limit) temp deviation is risk.
RISK_WET_MEAN_Q = 6_000_000_000        # 6.0 percentage points off target wetness
RISK_TEMP_OVERLIMIT_Q = 2_000_000_000  # 2.0 deg C above the rule exhaust limit
RISK_PRESSURE_MEAN_Q = 25_000_000_000  # 25.0 kPa off the 420 kPa nominal


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_evidence_hash(facts: dict[str, Any]) -> str:
    """Seal an adjudication fact block with a SHA-256 evidence hash."""
    return hashlib.sha256(_canonical_json(facts).encode("utf-8")).hexdigest()


def verify_evidence_receipt(receipt: dict[str, Any]) -> bool:
    """Recompute the evidence hash of a persisted receipt and compare it with the credential."""
    try:
        stored = str(receipt.get("evidence_hash", ""))
        facts = {k: v for k, v in receipt.items() if k not in ("receipt_id", "evidence_hash", "issued_at")}
        return bool(stored) and compute_evidence_hash(facts) == stored
    except (TypeError, ValueError):
        return False


def batch_fingerprint(entry: LedgerEntry) -> str:
    """Exact fingerprint of a committed batch: payload digest plus canonical integer deltas."""
    raw = json.dumps(
        {
            "batch_key": entry.batch_key,
            "rule_version": entry.rule_version,
            "payload_digest": entry.payload_digest,
            "deltas": [d.to_serializable() for d in entry.deltas],
        },
        sort_keys=True, separators=(",", ":"),
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


@dataclass(slots=True)
class _BatchPlan:
    entry: LedgerEntry
    fingerprint: str
    tier_count: int
    max_wet_mean_dev_q: int
    max_temp_mean_dev_q: int
    max_pressure_mean_dev_q: int
    risk_level: str
    rank_score: int


def _batch_risk_plan(entry: LedgerEntry) -> _BatchPlan:
    fp = batch_fingerprint(entry)
    max_wet = max_temp_over = max_pres = 0
    max_temp_abs = 0
    for d in entry.deltas:
        n = max(1, d.active_count)
        wet_mean = abs(d.sum_wet_dev_q) // n
        temp_mean_signed = d.sum_temp_dev_q // n
        pres_mean = abs(d.sum_pressure_dev_q) // n
        max_wet = max(max_wet, wet_mean)
        max_temp_abs = max(max_temp_abs, abs(temp_mean_signed))
        max_temp_over = max(max_temp_over, temp_mean_signed)
        max_pres = max(max_pres, pres_mean)
    if (
        max_wet >= RISK_WET_MEAN_Q
        or max_temp_over >= RISK_TEMP_OVERLIMIT_Q
        or max_pres >= RISK_PRESSURE_MEAN_Q
    ):
        risk = "high"
    elif max_wet > 2_000_000_000 or max_temp_over > 0 or max_pres > 10_000_000_000:
        risk = "normal"
    else:
        risk = "low"
    rank_score = int(hashlib.sha256(fp.encode("utf-8")).hexdigest()[:12], 16)
    return _BatchPlan(
        entry=entry, fingerprint=fp, tier_count=len(entry.deltas),
        max_wet_mean_dev_q=max_wet, max_temp_mean_dev_q=max_temp_abs, max_pressure_mean_dev_q=max_pres,
        risk_level=risk, rank_score=rank_score,
    )


def _zero_accumulator(rule: DryerRuleVersion, zone_id: str, deck_level: int) -> TierAccumulator:
    return TierAccumulator(
        rule.rule_version, zone_id, deck_level, 0,
        int(round(rule.target_wetness_pct * MICRO_SCALE)),
        int(round(rule.max_exhaust_temp_c * MICRO_SCALE)),
        0, 0, 0, 0, 0, int(round(420.0 * MICRO_SCALE)), 0, 0,
    )


def _layer_float_deltas(expected: TierAccumulator, actual: TierAccumulator) -> tuple[float, float, float, float]:
    e = materialize_summary(expected)
    a = materialize_summary(actual)
    return (
        abs(a.wetness_mean - e.wetness_mean),
        abs(a.exhaust_temp_mean - e.exhaust_temp_mean),
        abs(a.pressure_mean_kpa - e.pressure_mean_kpa),
        abs(a.mean_valve_gradient - e.mean_valve_gradient),
    )


class ReconciliationAdjudicator:
    """Layer-wise exact ledger/checkpoint reconciliation with risk-adaptive deep/shallow ruling.

    The mandatory backbone replays every non-retracted commit's exact integer deltas into fixed
    (zone, deck) buckets and compares them field-by-field against the persisted checkpoints, so even
    sub-micro-unit wetness/temperature/pressure drift is caught. Expensive per-batch materialization
    is reserved for high-risk batches plus a deterministic budgeted sample (``adaptive`` mode);
    ``deep`` verifies every batch and ``shallow`` relies on the exact aggregate replay plus fingerprints.
    Every ruling is sealed into a content-addressed evidence receipt persisted in the checkpoint store.
    """

    def __init__(self, deep_budget: int | None = DEFAULT_DEEP_BUDGET) -> None:
        self._default_deep_budget = deep_budget

    def adjudicate(
        self,
        store: DryerCheckpointStore,
        rule: DryerRuleVersion,
        *,
        mode: str = "adaptive",
        deep_budget: int | None = None,
    ) -> ReconciliationReport:
        active_mode = (mode or "adaptive").strip().lower()
        if active_mode not in ADAPTIVE_MODES:
            raise ValueError(f"Unknown reconcile mode {mode!r}; expected one of {ADAPTIVE_MODES}")
        budget = self._default_deep_budget if deep_budget is None else max(0, int(deep_budget))
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        try:
            return self._adjudicate_locked(store, rule, active_mode, budget, now)
        except Exception as exc:  # A corrupted ledger must produce a FAIL credential, never a 500.
            return self._failure_report(store, rule, active_mode, budget, now, exc)

    def _adjudicate_locked(
        self, store: DryerCheckpointStore, rule: DryerRuleVersion, mode: str, budget: int, now: str
    ) -> ReconciliationReport:
        rv = rule.rule_version
        plans: list[_BatchPlan] = []
        expected_map: dict[tuple[str, int], TierAccumulator] = {}
        ledger_hasher = hashlib.sha256()
        compatibility_issues: list[str] = []
        zero_delta_batches = 0

        for entry in store.iter_ledger_entries(rv):
            plan = _batch_risk_plan(entry)
            plans.append(plan)
            ledger_hasher.update(
                f"{entry.batch_key}|{entry.retracted}|{entry.payload_digest}|{plan.fingerprint}\n".encode("utf-8")
            )
            if not entry.retracted:
                if not entry.deltas:
                    zero_delta_batches += 1
                for delta in entry.deltas:
                    acc = accumulator_from_delta(delta, rv)
                    key = acc.tier_key()
                    current = expected_map.get(key)
                    if current is None:
                        expected_map[key] = acc
                    else:
                        try:
                            expected_map[key] = merge_two_accumulators(current, acc)
                        except TierMismatchError as exc:  # anchor/rule incompatibility across batches
                            compatibility_issues.append(f"{entry.batch_key}: {exc}")

        ledger_digest = ledger_hasher.hexdigest()[:16]
        checkpoint_digest = store.version_digest(rv)
        replay_snap = merge_tier_maps([expected_map], rv)
        replay_digest = replay_snap.digest

        actual_rows = store.load_tier_checkpoints(rv)
        actual_map: dict[tuple[str, int], TierAccumulator] = {}
        for row in actual_rows:
            actual_map[(row.zone_id, row.deck_level)] = accumulator_from_checkpoint(row)

        active_plans = [p for p in plans if not p.entry.retracted]
        retracted_count = len(plans) - len(active_plans)
        expected_active_records = sum(p.entry.record_count for p in active_plans)
        checkpoint_active_records = sum(r.active_count for r in actual_rows)
        counts_ok = expected_active_records == checkpoint_active_records

        deep_keys = self._select_deep_keys(active_plans, mode, budget)
        high_keys = {p.entry.batch_key for p in active_plans if p.risk_level == "high"}

        findings: list[LayerReconcileFinding] = []
        max_wet = max_temp = max_pres = max_grad = 0.0
        field_names = (
            "active_count", "anchor_wetness_q", "anchor_temp_q", "sum_wet_dev_q", "sum_wet_sq_q",
            "sum_temp_dev_q", "sum_temp_sq_q", "sum_valve_grad_q", "anchor_pressure_q",
            "sum_pressure_dev_q", "sum_pressure_sq_q",
        )
        all_keys = sorted(set(expected_map) | set(actual_map))
        for key in all_keys:
            zone_id, deck_level = key
            expected = expected_map.get(key) or _zero_accumulator(rule, zone_id, deck_level)
            actual = actual_map.get(key) or _zero_accumulator(rule, zone_id, deck_level)
            e_vals = (
                expected.active_count, expected.anchor_wetness_q, expected.anchor_temp_q,
                expected.sum_wet_dev_q, expected.sum_wet_sq_q, expected.sum_temp_dev_q,
                expected.sum_temp_sq_q, expected.sum_valve_grad_q, expected.anchor_pressure_q,
                expected.sum_pressure_dev_q, expected.sum_pressure_sq_q,
            )
            a_vals = (
                actual.active_count, actual.anchor_wetness_q, actual.anchor_temp_q,
                actual.sum_wet_dev_q, actual.sum_wet_sq_q, actual.sum_temp_dev_q,
                actual.sum_temp_sq_q, actual.sum_valve_grad_q, actual.anchor_pressure_q,
                actual.sum_pressure_dev_q, actual.sum_pressure_sq_q,
            )
            field_diffs = {
                name: a - e for name, a, e in zip(field_names, a_vals, e_vals) if a != e
            }
            d_wet, d_temp, d_pres, d_grad = _layer_float_deltas(expected, actual)
            max_wet = max(max_wet, d_wet)
            max_temp = max(max_temp, d_temp)
            max_pres = max(max_pres, d_pres)
            max_grad = max(max_grad, d_grad)
            if field_diffs or d_wet > RECONCILE_VALUE_TOL or d_temp > RECONCILE_VALUE_TOL or d_pres > RECONCILE_VALUE_TOL or d_grad > RECONCILE_VALUE_TOL:
                findings.append(
                    LayerReconcileFinding(
                        rule_version=rv, zone_id=zone_id, deck_level=deck_level,
                        expected_count=expected.active_count, actual_count=actual.active_count,
                        exact_match=not field_diffs, field_diffs=field_diffs,
                        max_wetness_abs_delta=d_wet, max_temp_abs_delta=d_temp,
                        max_pressure_abs_delta=d_pres, max_valve_abs_delta=d_grad,
                    )
                )

        batch_rulings: list[BatchAdjudication] = []
        deep_count = shallow_count = high_count = 0
        deep_issues_total = 0
        for plan in sorted(plans, key=lambda p: (p.entry.committed_at, p.entry.batch_key)):
            entry = plan.entry
            if entry.retracted:
                batch_rulings.append(
                    BatchAdjudication(
                        batch_key=entry.batch_key, rule_version=rv, retracted=True,
                        payload_digest=entry.payload_digest, fingerprint=plan.fingerprint,
                        record_count=entry.record_count, tier_count=plan.tier_count,
                        risk_level=plan.risk_level, check_depth="excluded", status="retracted",
                        issue_count=0, detail="retracted batch excluded from current ledger truth",
                    )
                )
                continue
            is_deep = entry.batch_key in deep_keys
            issues: list[str] = []
            detail = ""
            if is_deep:
                deep_count += 1
                deep_entry = store.load_commit_entry(entry.batch_key, rv)
                issues, deep_metrics = self._deep_verify_batch(deep_entry, rule, plan.fingerprint)
                deep_issues_total += len(issues)
                detail = (
                    f"deep materialized {deep_metrics['tiers']} tiers; "
                    f"max|wet_mean_dev|={deep_metrics['max_wet_mean_dev_q'] / MICRO_SCALE:.6f}%; "
                    f"max|temp_mean_dev|={deep_metrics['max_temp_mean_dev_q'] / MICRO_SCALE:.6f}C"
                )
                status = "deep_verified" if not issues else "deep_issue"
            else:
                shallow_count += 1
                status = "fingerprint_verified"
                detail = f"shallow fingerprint + exact aggregate replay across {plan.tier_count} tiers; risk={plan.risk_level}"
            batch_rulings.append(
                BatchAdjudication(
                    batch_key=entry.batch_key, rule_version=rv, retracted=False,
                    payload_digest=entry.payload_digest, fingerprint=plan.fingerprint,
                    record_count=entry.record_count, tier_count=plan.tier_count,
                    risk_level=plan.risk_level, check_depth="deep" if is_deep else "shallow",
                    status=status, issue_count=len(issues), detail="; ".join(issues) if issues else detail,
                )
            )

        high_count = len(high_keys)
        coverage_ok = all(p.entry.batch_key in deep_keys for p in active_plans if p.risk_level == "high")
        if mode == "adaptive":
            coverage_ok = coverage_ok and deep_count <= len(active_plans)

        checks = self._build_checks(
            plans=plans, active_plans=active_plans, counts_ok=counts_ok,
            findings=findings, max_wet=max_wet, max_temp=max_temp, max_pres=max_pres, max_grad=max_grad,
            compatibility_issues=compatibility_issues, coverage_ok=coverage_ok,
            mode=mode, deep_count=deep_count, shallow_count=shallow_count, high_count=high_count,
            zero_delta_batches=zero_delta_batches, retracted_count=retracted_count,
            deep_issues_total=deep_issues_total,
        )
        critical_passed = all(
            c.passed for c in checks if c.name in {
                "commit_ledger_integrity", "record_count_consistency", "layer_exact_integer_match",
                "wetness_layer_value_consistency", "temperature_pressure_layer_value_consistency",
                "valve_gradient_layer_consistency", "rule_anchor_compatibility",
            }
        )
        verdict = "PASS" if critical_passed and coverage_ok and deep_issues_total == 0 else "FAIL"
        passed = verdict == "PASS"

        facts: dict[str, Any] = {
            "rule_version": rv,
            "mode": mode,
            "verdict": verdict,
            "counts": {
                "total_batches": len(plans),
                "active_batches": len(active_plans),
                "retracted_batches": retracted_count,
                "expected_active_records": expected_active_records,
                "checkpoint_active_records": checkpoint_active_records,
                "zero_delta_batches": zero_delta_batches,
            },
            "digests": {
                "ledger_digest": ledger_digest,
                "checkpoint_digest": checkpoint_digest,
                "replay_digest": replay_digest,
            },
            "tolerances": {"value_abs": RECONCILE_VALUE_TOL},
            "max_abs_deltas": {
                "wetness_mean": max_wet, "exhaust_temp_mean": max_temp,
                "pressure_mean_kpa": max_pres, "valve_gradient_mean": max_grad,
            },
            "adaptive": {
                "deep_checked_batches": deep_count,
                "shallow_checked_batches": shallow_count,
                "high_risk_batches": high_count,
                "deep_budget": budget,
                "coverage_ok": coverage_ok,
            },
            "layer_count": len(all_keys),
            "mismatched_layers": len(findings),
            "checks": [c.to_dict() for c in checks],
            "findings": [f.to_dict() for f in findings],
            "batches": [b.to_dict() for b in batch_rulings],
        }
        receipt_core: dict[str, Any] = {
            "ledger_digest": ledger_digest,
            "checkpoint_digest": checkpoint_digest,
            "replay_digest": replay_digest,
            **facts,
        }
        evidence_hash = compute_evidence_hash(receipt_core)
        receipt: dict[str, Any] = {
            "receipt_id": f"RCP-{evidence_hash[:24]}",
            "evidence_hash": evidence_hash,
            "issued_at": now,
            **receipt_core,
        }
        saved = store.save_reconcile_evidence(receipt)
        persisted_receipt = saved.to_dict()
        sealed_ok = verify_evidence_receipt(persisted_receipt) and persisted_receipt.get("evidence_hash") == evidence_hash
        checks.append(
            AuditCheck(
                name="evidence_sealed_and_persisted", passed=sealed_ok,
                detail=f"receipt={saved.receipt_id} hash={evidence_hash[:16]} persisted=True",
            )
        )
        if not sealed_ok:
            verdict = "FAIL"
            passed = False

        return ReconciliationReport(
            rule_version=rv, mode=mode, passed=passed, verdict=verdict,
            values_reconciled=(not findings and not compatibility_issues),
            counts_reconciled=counts_ok,
            expected_active_records=expected_active_records,
            checkpoint_active_records=checkpoint_active_records,
            ledger_digest=ledger_digest, checkpoint_digest=checkpoint_digest, replay_digest=replay_digest,
            max_wetness_abs_delta=max_wet, max_temp_abs_delta=max_temp,
            max_pressure_abs_delta=max_pres, max_valve_abs_delta=max_grad,
            total_batches=len(plans), active_batches=len(active_plans),
            deep_checked_batches=deep_count, shallow_checked_batches=shallow_count,
            high_risk_batches=high_count, layer_count=len(all_keys),
            mismatched_layers=len(findings), checks=tuple(checks), findings=tuple(findings),
            batches=tuple(batch_rulings), evidence=persisted_receipt, evidence_persisted=True,
        )

    @staticmethod
    def _select_deep_keys(active_plans: Sequence[_BatchPlan], mode: str, budget: int) -> set[str]:
        if mode == "deep":
            return {p.entry.batch_key for p in active_plans}
        if mode == "shallow":
            return set()
        deep: set[str] = {p.entry.batch_key for p in active_plans if p.risk_level == "high"}
        remaining = [p for p in active_plans if p.entry.batch_key not in deep]
        slots = max(0, budget - len(deep))
        if slots >= len(remaining):
            deep.update(p.entry.batch_key for p in remaining)
        else:
            ranked = sorted(remaining, key=lambda p: (p.rank_score, p.entry.batch_key))
            deep.update(p.entry.batch_key for p in ranked[:slots])
        return deep

    @staticmethod
    def _deep_verify_batch(entry: LedgerEntry, rule: DryerRuleVersion, expected_fp: str) -> tuple[list[str], dict[str, Any]]:
        issues: list[str] = []
        if batch_fingerprint(entry) != expected_fp:
            issues.append("batch fingerprint changed during adjudication")
        exp_wet_anchor = int(round(rule.target_wetness_pct * MICRO_SCALE))
        exp_temp_anchor = int(round(rule.max_exhaust_temp_c * MICRO_SCALE))
        exp_pres_anchor = int(round(420.0 * MICRO_SCALE))
        max_wet_dev = max_temp_dev = max_pres_dev = 0
        for d in entry.deltas:
            if d.active_count <= 0:
                issues.append(f"non-positive active_count on ({d.zone_id},{d.deck_level})")
            if d.anchor_wetness_q != exp_wet_anchor or d.anchor_temp_q != exp_temp_anchor:
                issues.append(f"rule anchor mismatch on ({d.zone_id},{d.deck_level}) for {rule.rule_version}")
            if d.anchor_pressure_q != exp_pres_anchor:
                issues.append(f"pressure anchor mismatch on ({d.zone_id},{d.deck_level})")
            acc = accumulator_from_delta(d, rule.rule_version)
            summary = materialize_summary(acc)
            for value in (
                summary.wetness_mean, summary.wetness_variance, summary.exhaust_temp_mean,
                summary.exhaust_temp_variance, summary.pressure_mean_kpa, summary.pressure_variance,
                summary.mean_valve_gradient,
            ):
                if not math.isfinite(value):
                    issues.append(f"non-finite materialized statistic on ({d.zone_id},{d.deck_level})")
                    break
            n = max(1, d.active_count)
            max_wet_dev = max(max_wet_dev, abs(d.sum_wet_dev_q) // n)
            max_temp_dev = max(max_temp_dev, abs(d.sum_temp_dev_q) // n)
            max_pres_dev = max(max_pres_dev, abs(d.sum_pressure_dev_q) // n)
        return issues, {
            "tiers": len(entry.deltas),
            "max_wet_mean_dev_q": max_wet_dev,
            "max_temp_mean_dev_q": max_temp_dev,
            "max_pressure_mean_dev_q": max_pres_dev,
        }

    @staticmethod
    def _build_checks(
        *, plans: Sequence[_BatchPlan], active_plans: Sequence[_BatchPlan], counts_ok: bool,
        findings: Sequence[LayerReconcileFinding], max_wet: float, max_temp: float, max_pres: float,
        max_grad: float, compatibility_issues: Sequence[str], coverage_ok: bool, mode: str,
        deep_count: int, shallow_count: int, high_count: int, zero_delta_batches: int,
        retracted_count: int, deep_issues_total: int,
    ) -> list[AuditCheck]:
        integrity_ok = all(p.entry.batch_key and p.entry.payload_digest and p.fingerprint for p in plans)
        return [
            AuditCheck(
                "commit_ledger_integrity", integrity_ok,
                f"{len(plans)} commit rows readable; {zero_delta_batches} zero-effect batches; "
                f"{retracted_count} retracted",
            ),
            AuditCheck(
                "record_count_consistency", counts_ok,
                "sum(active commit record_count) vs sum(checkpoint active_count)",
            ),
            AuditCheck(
                "layer_exact_integer_match", not findings and not compatibility_issues,
                f"{len(findings)} mismatched layers; {len(compatibility_issues)} anchor incompatibilities",
                float(len(findings)),
            ),
            AuditCheck(
                "wetness_layer_value_consistency", max_wet <= RECONCILE_VALUE_TOL,
                f"max wetness mean abs delta={max_wet:.3e} (tol={RECONCILE_VALUE_TOL:g})", max_wet,
            ),
            AuditCheck(
                "temperature_pressure_layer_value_consistency",
                max_temp <= RECONCILE_VALUE_TOL and max_pres <= RECONCILE_VALUE_TOL,
                f"max temp mean abs delta={max_temp:.3e}; max pressure mean abs delta={max_pres:.3e}",
                max(max_temp, max_pres),
            ),
            AuditCheck(
                "valve_gradient_layer_consistency", max_grad <= RECONCILE_VALUE_TOL,
                f"max valve gradient mean abs delta={max_grad:.3e}", max_grad,
            ),
            AuditCheck(
                "rule_anchor_compatibility", not compatibility_issues,
                "; ".join(compatibility_issues[:3]) or "all tiers share the rule version anchors",
            ),
            AuditCheck(
                "adaptive_ruling_coverage", coverage_ok and deep_issues_total == 0,
                f"mode={mode} deep={deep_count} shallow={shallow_count} high_risk={high_count} "
                f"deep_issues={deep_issues_total}",
            ),
        ]

    def _failure_report(
        self, store: DryerCheckpointStore, rule: DryerRuleVersion, mode: str, budget: int, now: str, exc: Exception
    ) -> ReconciliationReport:
        check = AuditCheck("adjudication_execution", False, f"{type(exc).__name__}: {exc}")
        facts: dict[str, Any] = {
            "rule_version": rule.rule_version, "mode": mode, "verdict": "FAIL",
            "error": f"{type(exc).__name__}: {exc}",
            "checks": [check.to_dict()], "findings": [], "batches": [],
            "adaptive": {"deep_budget": budget},
        }
        evidence_hash = compute_evidence_hash(facts)
        receipt = {
            "receipt_id": f"RCP-{evidence_hash[:24]}", "evidence_hash": evidence_hash, "issued_at": now, **facts,
        }
        try:
            saved = store.save_reconcile_evidence(receipt)
            evidence = saved.to_dict()
            persisted = True
        except Exception:
            evidence = receipt
            persisted = False
        return ReconciliationReport(
            rule_version=rule.rule_version, mode=mode, passed=False, verdict="FAIL",
            values_reconciled=False, counts_reconciled=False,
            expected_active_records=0, checkpoint_active_records=0,
            ledger_digest="", checkpoint_digest="", replay_digest="",
            max_wetness_abs_delta=0.0, max_temp_abs_delta=0.0,
            max_pressure_abs_delta=0.0, max_valve_abs_delta=0.0,
            total_batches=0, active_batches=0, deep_checked_batches=0, shallow_checked_batches=0,
            high_risk_batches=0, layer_count=0, mismatched_layers=0,
            checks=(check,), findings=(), batches=(), evidence=evidence, evidence_persisted=persisted,
        )


def adjudicate_reconciliation(
    store: DryerCheckpointStore, rule: DryerRuleVersion, *, mode: str = "adaptive", deep_budget: int | None = None
) -> ReconciliationReport:
    """Functional shortcut for the adaptive layer-wise reconciliation adjudicator."""
    return ReconciliationAdjudicator(deep_budget=deep_budget).adjudicate(store, rule, mode=mode)



def _max_snapshot_delta(ref: TierReductionSnapshot, other: TierReductionSnapshot) -> float:
    ref_map = {(s.zone_id, s.deck_level): s for s in ref.summaries}
    oth_map = {(s.zone_id, s.deck_level): s for s in other.summaries}
    if set(ref_map.keys()) != set(oth_map.keys()):
        return math.inf
    max_delta = 0.0
    for key, r in ref_map.items():
        o = oth_map[key]
        if r.active_count != o.active_count:
            return math.inf
        max_delta = max(
            max_delta,
            abs(r.wetness_mean - o.wetness_mean),
            abs(r.wetness_variance - o.wetness_variance),
            abs(r.exhaust_temp_mean - o.exhaust_temp_mean),
            abs(r.exhaust_temp_variance - o.exhaust_temp_variance),
            abs(r.mean_valve_gradient - o.mean_valve_gradient),
        )
    return max_delta


def _max_valve_delta(ref: ValveStepResult, other: ValveStepResult) -> float:
    ref_map = {u.zone_id: u for u in ref.updates}
    oth_map = {u.zone_id: u for u in other.updates}
    if set(ref_map.keys()) != set(oth_map.keys()):
        return math.inf
    max_delta = abs(ref.global_grad_norm - other.global_grad_norm)
    for zone, ru in ref_map.items():
        ou = oth_map[zone]
        max_delta = max(
            max_delta,
            abs(ru.raw_mean_gradient - ou.raw_mean_gradient),
            abs(ru.clipped_gradient - ou.clipped_gradient),
            abs(ru.new_opening_pct - ou.new_opening_pct),
        )
    return max_delta


class BoardBatchReplayVerifier:
    """Runs deterministic five-mode parity, fault-injection replay, and memory scaling checks."""

    def verify_five_modes(
        self,
        samples: Sequence[BoardMoistureSample],
        rule: DryerRuleVersion | None = None,
        micro_batch_size: int = 5,
        seed: int = 9909,
        watermark_ts: int | None = None,
    ) -> FiveModeParityReport:
        active_rule = rule or DEFAULT_RULE_V1
        ingestor = DeckBoardIngestor(IngestPolicy(watermark_ts=watermark_ts))
        full_ingest = ingestor.ingest(samples)
        records = list(full_ingest.records)

        full_snap = reduce_records_to_tiers(records, active_rule)
        full_valve = compute_valve_update_from_snapshot(full_snap, active_rule)

        single_red = TunnelTierReducer(active_rule)
        single_ctl = SteamValveController(active_rule)
        for rec in records:
            single_red.fold_record(rec)
            single_ctl.accumulate_snapshot(reduce_records_to_tiers([rec], active_rule))
        single_snap, single_valve = single_red.snapshot(), single_ctl.apply_step()

        step = max(1, micro_batch_size)
        micro_maps = []
        micro_ctl = SteamValveController(active_rule)
        for idx in range(0, len(records), step):
            chunk_snap = reduce_records_to_tiers(records[idx : idx + step], active_rule)
            micro_maps.append(chunk_snap.accumulators)
            micro_ctl.accumulate_snapshot(chunk_snap)
        micro_snap = merge_tier_maps(micro_maps, active_rule.rule_version)
        micro_valve = micro_ctl.apply_step()

        shuffled_samples = list(samples)
        random.Random(seed).shuffle(shuffled_samples)
        shuffled_snap = reduce_records_to_tiers(ingestor.ingest(shuffled_samples).records, active_rule)
        shuffled_valve = compute_valve_update_from_snapshot(shuffled_snap, active_rule)

        shards: dict[str, list[MaskedBoardRecord]] = defaultdict(list)
        for rec in records:
            shards[rec.shard_id].append(rec)
        shard_maps = [reduce_records_to_tiers(r, active_rule).accumulators for _, r in sorted(shards.items())]
        sharded_snap = merge_tier_maps(shard_maps, active_rule.rule_version)
        sharded_valve = compute_valve_update_from_snapshot(sharded_snap, active_rule)

        padded = list(samples) + [
            BoardMoistureSample(
                f"PAD-{i}", "ZONE-A", 1, 1_700_000_000,
                999_999.0 if i % 2 == 0 else -999.0, 888_888.0,
                slot_mask=0 if i % 2 == 0 else 1, board_broken=(i % 3 == 0), shard_id="shard-pad",
            )
            for i in range(6)
        ]
        padded_delta = _max_snapshot_delta(
            full_snap, reduce_records_to_tiers(ingestor.ingest(padded).records, active_rule)
        )

        mode_snaps = {
            "full_batch": full_snap, "single": single_snap, "micro_batch": micro_snap,
            "shuffled": shuffled_snap, "sharded": sharded_snap,
        }
        mode_digests = {k: v.digest for k, v in mode_snaps.items()}
        max_tier = max(_max_snapshot_delta(full_snap, s) for s in mode_snaps.values())
        max_valve = max(
            _max_valve_delta(full_valve, v)
            for v in (single_valve, micro_valve, shuffled_valve, sharded_valve)
        )
        all_eq = len(set(mode_digests.values())) == 1
        passed = all_eq and max_tier <= 1e-12 and max_valve <= 1e-12 and padded_delta <= 1e-12
        return FiveModeParityReport(
            active_rule.rule_version, len(samples), full_ingest.active_count, step,
            mode_digests, all_eq, max_tier, max_valve, padded_delta, passed,
        )

    def run_fault_replay(self, seed: int = 9909) -> FaultReplayReport:
        base_ts = 1_700_000_000
        samples = make_synthetic_deck_samples(count=36, seed=seed, include_faults=True, base_ts=base_ts)
        watermark = base_ts + 36 * 5
        parity = self.verify_five_modes(samples, DEFAULT_RULE_V1, 5, seed, watermark)
        checks: list[FaultCheckOutcome] = []

        shifted = compute_shifted_moments([10_000_000.01, 10_000_000.03, 10_000_000.05])
        base = compute_shifted_moments([0.01, 0.03, 0.05])
        var_delta = abs(shifted.variance - base.variance)
        ing_rep = DeckBoardIngestor(IngestPolicy(watermark_ts=watermark)).ingest(samples)
        checks = [
            FaultCheckOutcome("high_offset_variance_stability", var_delta <= 1e-12, f"delta={var_delta:.12f}", var_delta),
            FaultCheckOutcome("causal_watermark_quarantine", len(ing_rep.quarantined_future_ids) == 1, f"q={list(ing_rep.quarantined_future_ids)}"),
        ]

        store = DryerCheckpointStore(":memory:")
        try:
            v1 = store.get_active_rule()
            snap_a = reduce_records_to_tiers(ing_rep.records[:16], v1)
            deltas_a = [accumulator_to_delta(a) for a in snap_a.accumulators.values()]
            c1 = store.commit_tier_deltas("batch-a", v1.rule_version, deltas_a, snap_a.digest, v1.lock_epoch)
            c1_dup = store.commit_tier_deltas("batch-a", v1.rule_version, deltas_a, snap_a.digest)
            checks.append(FaultCheckOutcome(
                "idempotent_commit_replay",
                c1_dup.idempotent_replay and c1.checkpoint_digest == c1_dup.checkpoint_digest,
                f"digest={c1.checkpoint_digest}",
            ))

            snap_b = reduce_records_to_tiers(ing_rep.records[16:], v1)
            store.commit_tier_deltas("batch-b", v1.rule_version, [accumulator_to_delta(a) for a in snap_b.accumulators.values()], snap_b.digest)
            ret = store.retract_commit("batch-b", v1.rule_version)
            checks.append(FaultCheckOutcome(
                "late_shard_exact_retraction",
                (not ret.already_retracted) and ret.checkpoint_digest == c1.checkpoint_digest,
                f"post={ret.checkpoint_digest}",
            ))

            stale_epoch = v1.lock_epoch
            v2 = store.switch_active_rule(DEFAULT_RULE_V2.rule_version, expected_lock_epoch=stale_epoch)
            lock_rejected = False
            try:
                store.switch_active_rule(DEFAULT_RULE_V1.rule_version, expected_lock_epoch=stale_epoch)
            except OptimisticLockError:
                lock_rejected = True
            checks.append(FaultCheckOutcome("optimistic_lock_version_switch", lock_rejected, f"stale={stale_epoch},active={v2.lock_epoch}"))

            snap_v2 = reduce_records_to_tiers(ing_rep.records, v2)
            store.commit_tier_deltas("batch-v2", v2.rule_version, [accumulator_to_delta(a) for a in snap_v2.accumulators.values()], snap_v2.digest)
            v1_back = store.switch_active_rule(DEFAULT_RULE_V1.rule_version, expected_lock_epoch=v2.lock_epoch)
            v1_dig = store.version_digest(v1_back.rule_version)
            checks.append(FaultCheckOutcome("rollback_version_isolation", v1_dig == c1.checkpoint_digest, f"v1_digest={v1_dig}"))
        finally:
            store.close()

        ext_w = compute_stable_risk_weights({"ZONE-A": 1e5, "ZONE-B": 1e5 - 2.0, "ZONE-C": -1e5}, {"ZONE-A": True, "ZONE-B": True, "ZONE-C": True}, 2.0)
        w_sum = sum(ext_w.values())
        checks.append(FaultCheckOutcome(
            "extreme_score_weight_stability",
            all(math.isfinite(v) for v in ext_w.values()) and abs(w_sum - 1.0) <= 1e-12,
            f"weight_sum={w_sum:.12f}", abs(w_sum - 1.0),
        ))
        return FaultReplayReport(seed, parity.passed and all(c.passed for c in checks), parity, tuple(checks))

    def benchmark(self, total_items: int = 800, batch_count: int = 8, seed: int = 9909) -> BenchmarkResult:
        items, batches = max(16, int(total_items)), max(1, int(batch_count))
        batch_size = max(1, math.ceil(items / batches))
        ingestor, reducer = DeckBoardIngestor(IngestPolicy()), TunnelTierReducer(DEFAULT_RULE_V1)

        tracemalloc.start()
        t_start = time.perf_counter()
        latencies: list[float] = []
        processed = 0
        for b_idx in range(batches):
            cur_n = min(batch_size, items - processed)
            if cur_n <= 0:
                break
            t0 = time.perf_counter()
            raw = make_synthetic_deck_samples(cur_n, seed + b_idx, False, 1_700_000_000 + processed * 5)
            reducer.fold_batch(ingestor.ingest(raw).records)
            latencies.append((time.perf_counter() - t0) * 1000.0)
            processed += cur_n
        snap = reducer.snapshot()
        elapsed = max(1e-9, time.perf_counter() - t_start)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        sorted_lat = sorted(latencies)
        p95_ms = sorted_lat[min(len(sorted_lat) - 1, int(math.ceil(0.95 * len(sorted_lat))) - 1)] if sorted_lat else 0.0
        return BenchmarkResult(
            processed, len(latencies), batch_size, elapsed, processed / elapsed,
            p95_ms, peak_bytes / 1024.0, peak_bytes / max(1, processed), len(snap.summaries), snap.digest,
        )


def verify_five_mode_parity(
    samples: Sequence[BoardMoistureSample], rule: DryerRuleVersion | None = None,
    micro_batch_size: int = 5, seed: int = 9909, watermark_ts: int | None = None,
) -> FiveModeParityReport:
    return BoardBatchReplayVerifier().verify_five_modes(samples, rule, micro_batch_size, seed, watermark_ts)


def run_fault_replay(seed: int = 9909) -> FaultReplayReport:
    return BoardBatchReplayVerifier().run_fault_replay(seed=seed)


def run_scaling_benchmark(total_items: int = 800, batch_count: int = 8, seed: int = 9909) -> BenchmarkResult:
    return BoardBatchReplayVerifier().benchmark(total_items=total_items, batch_count=batch_count, seed=seed)
