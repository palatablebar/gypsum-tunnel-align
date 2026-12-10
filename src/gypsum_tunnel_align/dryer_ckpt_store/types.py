"""Public contracts for SQLite WAL dryer rule versions and tier checkpoints."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


class OptimisticLockError(RuntimeError):
    """Raised when an expected lock version or epoch conflicts with persisted state."""

    conflict_code: str = "optimistic_lock_conflict"


class RuleVersionNotFoundError(KeyError):
    """Raised when a requested dryer rule version does not exist in the store."""


class RuleVersionInactiveError(OptimisticLockError):
    """Raised when a write names a registered rule version that is not currently active."""

    conflict_code = "rule_version_inactive"


class AbnormalRetransmissionError(OptimisticLockError):
    """Raised when the same (batch_key, rule_version) is re-sent with different payload/deltas."""

    conflict_code = "abnormal_retransmission"


class EvidenceNotFoundError(KeyError):
    """Raised when a requested reconciliation evidence receipt does not exist."""


@dataclass(frozen=True, slots=True)
class DryerRuleVersion:
    """Versioned drying tunnel operating parameters propagated across pipeline modules."""

    rule_version: str
    target_wetness_pct: float
    max_exhaust_temp_c: float
    valve_step_lr: float
    drift_temp_scale: float
    max_grad_norm: float
    is_active: bool = False
    lock_epoch: int = 1
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class TierDeltaPayload:
    """Exact arbitrary-precision integer accumulator delta for one (zone, deck) tier."""

    zone_id: str
    deck_level: int
    active_count: int
    anchor_wetness_q: int
    anchor_temp_q: int
    sum_wet_dev_q: int
    sum_wet_sq_q: int
    sum_temp_dev_q: int
    sum_temp_sq_q: int
    sum_valve_grad_q: int
    # Steam pressure dimension (10**9 micro-units, anchored at the 420.0 kPa default).
    anchor_pressure_q: int = 420_000_000_000
    sum_pressure_dev_q: int = 0
    sum_pressure_sq_q: int = 0

    def to_serializable(self) -> dict[str, Any]:
        raw = asdict(self)
        for key in (
            "anchor_wetness_q", "anchor_temp_q", "sum_wet_dev_q",
            "sum_wet_sq_q", "sum_temp_dev_q", "sum_temp_sq_q", "sum_valve_grad_q",
            "anchor_pressure_q", "sum_pressure_dev_q", "sum_pressure_sq_q",
        ):
            raw[key] = str(raw[key])
        return raw

    @classmethod
    def from_serializable(cls, raw: dict[str, Any]) -> TierDeltaPayload:
        return cls(
            zone_id=str(raw["zone_id"]),
            deck_level=int(raw["deck_level"]),
            active_count=int(raw["active_count"]),
            anchor_wetness_q=int(raw["anchor_wetness_q"]),
            anchor_temp_q=int(raw["anchor_temp_q"]),
            sum_wet_dev_q=int(raw["sum_wet_dev_q"]),
            sum_wet_sq_q=int(raw["sum_wet_sq_q"]),
            sum_temp_dev_q=int(raw["sum_temp_dev_q"]),
            sum_temp_sq_q=int(raw["sum_temp_sq_q"]),
            sum_valve_grad_q=int(raw["sum_valve_grad_q"]),
            anchor_pressure_q=int(raw.get("anchor_pressure_q", 420_000_000_000)),
            sum_pressure_dev_q=int(raw.get("sum_pressure_dev_q", 0)),
            sum_pressure_sq_q=int(raw.get("sum_pressure_sq_q", 0)),
        )


@dataclass(frozen=True, slots=True)
class TierCheckpointRow:
    """Persisted integer-scaled checkpoint state for one versioned (zone, deck) tier."""

    rule_version: str
    zone_id: str
    deck_level: int
    active_count: int
    anchor_wetness_q: int
    anchor_temp_q: int
    sum_wet_dev_q: int
    sum_wet_sq_q: int
    sum_temp_dev_q: int
    sum_temp_sq_q: int
    sum_valve_grad_q: int
    lock_version: int
    digest: str
    updated_at: str
    anchor_pressure_q: int = 420_000_000_000
    sum_pressure_dev_q: int = 0
    sum_pressure_sq_q: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "zone_id": self.zone_id,
            "deck_level": self.deck_level,
            "active_count": self.active_count,
            "lock_version": self.lock_version,
            "digest": self.digest,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class LedgerEntry:
    """One committed (or retracted) batch row together with its exact tier deltas."""

    batch_key: str
    rule_version: str
    record_count: int
    retracted: bool
    payload_digest: str
    committed_at: str
    deltas: tuple[TierDeltaPayload, ...]


@dataclass(frozen=True, slots=True)
class ReconcileEvidenceRecord:
    """Persisted adjudication receipt (the auditable credential left by a reconciliation)."""

    receipt_id: str
    rule_version: str
    verdict: str
    mode: str
    evidence_hash: str
    ledger_digest: str
    checkpoint_digest: str
    replay_digest: str
    created_at: str
    receipt: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return dict(self.receipt)


@dataclass(frozen=True, slots=True)
class CommitOutcome:
    """Result of committing a board batch delta to SQLite WAL storage."""

    batch_key: str
    rule_version: str
    idempotent_replay: bool
    record_count: int
    checkpoint_digest: str
    lock_epoch: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RetractOutcome:
    """Result of retracting a previously committed board batch from checkpoints."""

    batch_key: str
    rule_version: str
    already_retracted: bool
    retracted_records: int
    checkpoint_digest: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
