"""Public contracts for five-mode parity verification, fault replay, and benchmarks."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class FiveModeParityReport:
    """Comparison across single, micro-batch, full-batch, shuffled, and sharded runs."""

    rule_version: str
    sample_count: int
    active_count: int
    micro_batch_size: int
    mode_digests: dict[str, str]
    all_digests_equal: bool
    max_tier_abs_delta: float
    max_valve_abs_delta: float
    padded_isolation_delta: float
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["mode_digests"] = dict(sorted(self.mode_digests.items()))
        return out


@dataclass(frozen=True, slots=True)
class FaultCheckOutcome:
    """Outcome of a single deterministic fault-injection verification check."""

    check_name: str
    passed: bool
    detail: str
    max_delta: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class FaultReplayReport:
    """Aggregated outcome of all fault-replay and five-mode parity scenarios."""

    seed: int
    all_passed: bool
    parity: FiveModeParityReport
    checks: tuple[FaultCheckOutcome, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "all_passed": self.all_passed,
            "parity": self.parity.to_dict(),
            "checks": [c.to_dict() for c in self.checks],
        }


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    """Throughput, P95 batch latency, and tracemalloc peak memory metrics."""

    total_items: int
    batch_count: int
    batch_size: int
    elapsed_sec: float
    items_per_sec: float
    p95_batch_ms: float
    peak_memory_kib: float
    bytes_per_item: float
    tier_count: int
    digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_items": self.total_items,
            "batch_count": self.batch_count,
            "batch_size": self.batch_size,
            "elapsed_sec": round(self.elapsed_sec, 6),
            "items_per_sec": round(self.items_per_sec, 2),
            "p95_batch_ms": round(self.p95_batch_ms, 4),
            "peak_memory_kib": round(self.peak_memory_kib, 2),
            "bytes_per_item": round(self.bytes_per_item, 2),
            "tier_count": self.tier_count,
            "digest": self.digest,
        }


@dataclass(frozen=True, slots=True)
class AuditCheck:
    """One named adjudication check with a deterministic pass/fail ruling."""

    name: str
    passed: bool
    detail: str
    max_delta: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class LayerReconcileFinding:
    """Layer-by-layer (zone, deck) comparison between ledger replay and checkpoint."""

    rule_version: str
    zone_id: str
    deck_level: int
    expected_count: int
    actual_count: int
    exact_match: bool
    field_diffs: dict[str, int]
    max_wetness_abs_delta: float
    max_temp_abs_delta: float
    max_pressure_abs_delta: float
    max_valve_abs_delta: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class BatchAdjudication:
    """Per-batch adaptive ruling: risk signal and chosen verification depth."""

    batch_key: str
    rule_version: str
    retracted: bool
    payload_digest: str
    fingerprint: str
    record_count: int
    tier_count: int
    risk_level: str
    check_depth: str
    status: str
    issue_count: int
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    """Full adaptive reconciliation verdict, layer findings, batch rulings, and evidence receipt."""

    rule_version: str
    mode: str
    passed: bool
    verdict: str
    values_reconciled: bool
    counts_reconciled: bool
    expected_active_records: int
    checkpoint_active_records: int
    ledger_digest: str
    checkpoint_digest: str
    replay_digest: str
    max_wetness_abs_delta: float
    max_temp_abs_delta: float
    max_pressure_abs_delta: float
    max_valve_abs_delta: float
    total_batches: int
    active_batches: int
    deep_checked_batches: int
    shallow_checked_batches: int
    high_risk_batches: int
    layer_count: int
    mismatched_layers: int
    checks: tuple[AuditCheck, ...]
    findings: tuple[LayerReconcileFinding, ...]
    batches: tuple[BatchAdjudication, ...]
    evidence: dict[str, Any]
    evidence_persisted: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "mode": self.mode,
            "passed": self.passed,
            "verdict": self.verdict,
            "reconciled": self.passed,
            "values_reconciled": self.values_reconciled,
            "counts_reconciled": self.counts_reconciled,
            "expected_active_records": self.expected_active_records,
            "checkpoint_active_records": self.checkpoint_active_records,
            "ledger_digest": self.ledger_digest,
            "checkpoint_digest": self.checkpoint_digest,
            "replay_digest": self.replay_digest,
            "max_wetness_abs_delta": self.max_wetness_abs_delta,
            "max_temp_abs_delta": self.max_temp_abs_delta,
            "max_pressure_abs_delta": self.max_pressure_abs_delta,
            "max_valve_abs_delta": self.max_valve_abs_delta,
            "total_batches": self.total_batches,
            "active_batches": self.active_batches,
            "deep_checked_batches": self.deep_checked_batches,
            "shallow_checked_batches": self.shallow_checked_batches,
            "high_risk_batches": self.high_risk_batches,
            "layer_count": self.layer_count,
            "mismatched_layers": self.mismatched_layers,
            "checks": [c.to_dict() for c in self.checks],
            "findings": [f.to_dict() for f in self.findings],
            "batches": [b.to_dict() for b in self.batches],
            "evidence": self.evidence,
            "evidence_persisted": self.evidence_persisted,
        }
