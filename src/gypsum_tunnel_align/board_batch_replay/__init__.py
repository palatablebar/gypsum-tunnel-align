"""Five-mode batch parity verifier, adaptive reconciliation, fault replay, and benchmarks."""

from gypsum_tunnel_align.board_batch_replay.api import (
    ADAPTIVE_MODES,
    DEFAULT_DEEP_BUDGET,
    BoardBatchReplayVerifier,
    ReconciliationAdjudicator,
    adjudicate_reconciliation,
    batch_fingerprint,
    compute_evidence_hash,
    run_fault_replay,
    run_scaling_benchmark,
    verify_evidence_receipt,
    verify_five_mode_parity,
)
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

__all__ = [
    "ADAPTIVE_MODES",
    "AuditCheck",
    "BatchAdjudication",
    "BenchmarkResult",
    "BoardBatchReplayVerifier",
    "DEFAULT_DEEP_BUDGET",
    "FaultCheckOutcome",
    "FaultReplayReport",
    "FiveModeParityReport",
    "LayerReconcileFinding",
    "ReconciliationAdjudicator",
    "ReconciliationReport",
    "adjudicate_reconciliation",
    "batch_fingerprint",
    "compute_evidence_hash",
    "run_fault_replay",
    "run_scaling_benchmark",
    "verify_evidence_receipt",
    "verify_five_mode_parity",
]
