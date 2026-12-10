"""SQLite WAL repository for dryer rule versions, commits, and tier checkpoints."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import sqlite3
import threading
from typing import Any, Iterator, Sequence

from gypsum_tunnel_align.dryer_ckpt_store.types import (
    AbnormalRetransmissionError,
    CommitOutcome,
    DryerRuleVersion,
    EvidenceNotFoundError,
    LedgerEntry,
    OptimisticLockError,
    RetractOutcome,
    ReconcileEvidenceRecord,
    RuleVersionNotFoundError,
    TierCheckpointRow,
    TierDeltaPayload,
)

DEFAULT_RULE_V1 = DryerRuleVersion("v1.0-std-gypsum", 12.5, 175.0, 0.05, 4.0, 2.5, True, 1)
DEFAULT_RULE_V2 = DryerRuleVersion("v2.0-high-density", 10.8, 168.0, 0.035, 3.0, 1.8, False, 1)

PRESSURE_ANCHOR_Q: int = 420_000_000_000

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dryer_rule_versions (
    rule_version TEXT PRIMARY KEY, target_wetness_pct REAL NOT NULL, max_exhaust_temp_c REAL NOT NULL,
    valve_step_lr REAL NOT NULL, drift_temp_scale REAL NOT NULL, max_grad_norm REAL NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 0, lock_epoch INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deck_commits (
    batch_key TEXT NOT NULL, rule_version TEXT NOT NULL, record_count INTEGER NOT NULL,
    retracted INTEGER NOT NULL DEFAULT 0, payload_digest TEXT NOT NULL, deltas_json TEXT NOT NULL,
    committed_at TEXT NOT NULL, PRIMARY KEY (batch_key, rule_version),
    FOREIGN KEY (rule_version) REFERENCES dryer_rule_versions(rule_version)
);
CREATE TABLE IF NOT EXISTS tier_checkpoints (
    rule_version TEXT NOT NULL, zone_id TEXT NOT NULL, deck_level INTEGER NOT NULL, active_count INTEGER NOT NULL,
    anchor_wetness_q TEXT NOT NULL, anchor_temp_q TEXT NOT NULL, sum_wet_dev_q TEXT NOT NULL,
    sum_wet_sq_q TEXT NOT NULL, sum_temp_dev_q TEXT NOT NULL, sum_temp_sq_q TEXT NOT NULL,
    sum_valve_grad_q TEXT NOT NULL,
    anchor_pressure_q TEXT NOT NULL DEFAULT '420000000000',
    sum_pressure_dev_q TEXT NOT NULL DEFAULT '0',
    sum_pressure_sq_q TEXT NOT NULL DEFAULT '0',
    lock_version INTEGER NOT NULL DEFAULT 1, digest TEXT NOT NULL,
    updated_at TEXT NOT NULL, PRIMARY KEY (rule_version, zone_id, deck_level),
    FOREIGN KEY (rule_version) REFERENCES dryer_rule_versions(rule_version)
);
CREATE TABLE IF NOT EXISTS reconcile_evidence (
    receipt_id TEXT PRIMARY KEY, rule_version TEXT NOT NULL, verdict TEXT NOT NULL, mode TEXT NOT NULL,
    evidence_hash TEXT NOT NULL, ledger_digest TEXT NOT NULL, checkpoint_digest TEXT NOT NULL,
    replay_digest TEXT NOT NULL, created_at TEXT NOT NULL, receipt_json TEXT NOT NULL
);
"""

_TIER_INT_FIELDS = (
    "active_count", "sum_wet_dev_q", "sum_wet_sq_q", "sum_temp_dev_q", "sum_temp_sq_q",
    "sum_valve_grad_q", "anchor_pressure_q", "sum_pressure_dev_q", "sum_pressure_sq_q",
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _tier_digest(rule_version: str, zone_id: str, deck_level: int, vals: Sequence[int]) -> str:
    return hashlib.sha256("|".join([rule_version, zone_id, str(deck_level), *(str(v) for v in vals)]).encode()).hexdigest()[:16]


class DryerCheckpointStore:
    """Transactional SQLite WAL store with optimistic locking and version isolation."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, timeout=10.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON;")
            if db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL;")
                self._conn.execute("PRAGMA synchronous = NORMAL;")
            self._conn.executescript(_SCHEMA_SQL)
            self._migrate_tier_columns()
            if self._conn.execute("SELECT COUNT(*) FROM dryer_rule_versions").fetchone()[0] == 0:
                self.register_rule_version(DEFAULT_RULE_V1, activate=True)
                self.register_rule_version(DEFAULT_RULE_V2, activate=False)

    def _migrate_tier_columns(self) -> None:
        """Add the phase-3 pressure fixed-point columns to databases created by older snapshots."""
        existing = {str(r["name"]) for r in self._conn.execute("PRAGMA table_info(tier_checkpoints)").fetchall()}
        additions = (
            ("anchor_pressure_q", "TEXT NOT NULL DEFAULT '420000000000'"),
            ("sum_pressure_dev_q", "TEXT NOT NULL DEFAULT '0'"),
            ("sum_pressure_sq_q", "TEXT NOT NULL DEFAULT '0'"),
        )
        for column, declaration in additions:
            if column not in existing:
                self._conn.execute(f"ALTER TABLE tier_checkpoints ADD COLUMN {column} {declaration}")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _to_rule(r: sqlite3.Row) -> DryerRuleVersion:
        return DryerRuleVersion(
            str(r["rule_version"]), float(r["target_wetness_pct"]), float(r["max_exhaust_temp_c"]),
            float(r["valve_step_lr"]), float(r["drift_temp_scale"]), float(r["max_grad_norm"]),
            bool(r["is_active"]), int(r["lock_epoch"]), str(r["created_at"]),
        )

    def register_rule_version(self, rule: DryerRuleVersion, activate: bool = False) -> DryerRuleVersion:
        now, flag = rule.created_at or _utc_now(), 1 if activate else 0
        with self._immediate_tx() as conn:
            if activate:
                conn.execute("UPDATE dryer_rule_versions SET is_active=0, lock_epoch=lock_epoch+1")
            conn.execute(
                "INSERT INTO dryer_rule_versions VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(rule_version) DO UPDATE SET target_wetness_pct=excluded.target_wetness_pct, "
                "max_exhaust_temp_c=excluded.max_exhaust_temp_c, valve_step_lr=excluded.valve_step_lr, "
                "drift_temp_scale=excluded.drift_temp_scale, max_grad_norm=excluded.max_grad_norm, "
                "is_active=CASE WHEN ?=1 THEN 1 ELSE dryer_rule_versions.is_active END",
                (rule.rule_version, rule.target_wetness_pct, rule.max_exhaust_temp_c, rule.valve_step_lr,
                 rule.drift_temp_scale, rule.max_grad_norm, flag, max(1, rule.lock_epoch), now, flag),
            )
            return self._to_rule(conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule.rule_version,)).fetchone())

    def get_active_rule(self) -> DryerRuleVersion:
        with self._lock:
            row = self._conn.execute("SELECT * FROM dryer_rule_versions WHERE is_active=1 LIMIT 1").fetchone()
            if row is None:
                raise RuleVersionNotFoundError("No active dryer rule version configured")
            return self._to_rule(row)

    def get_rule(self, rule_version: str) -> DryerRuleVersion:
        """Fetch any registered rule version (active or inactive), raising when unknown."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule_version,)
            ).fetchone()
            if row is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {rule_version}")
            return self._to_rule(row)

    def list_rule_versions(self) -> tuple[DryerRuleVersion, ...]:
        with self._lock:
            return tuple(self._to_rule(r) for r in self._conn.execute("SELECT * FROM dryer_rule_versions ORDER BY rule_version ASC"))

    def switch_active_rule(self, target_version: str, expected_lock_epoch: int | None = None) -> DryerRuleVersion:
        """Atomically switch or roll back active rule version with optimistic locking."""
        with self._immediate_tx() as conn:
            cur = conn.execute("SELECT * FROM dryer_rule_versions WHERE is_active=1 LIMIT 1").fetchone()
            if cur is None:
                raise RuleVersionNotFoundError("No active dryer rule version")
            if expected_lock_epoch is not None and int(cur["lock_epoch"]) != expected_lock_epoch:
                raise OptimisticLockError(f"Active rule epoch conflict: expected {expected_lock_epoch}, actual {cur['lock_epoch']}")
            tgt = conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (target_version,)).fetchone()
            if tgt is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {target_version}")
            new_epoch = max(int(cur["lock_epoch"]), int(tgt["lock_epoch"])) + 1
            conn.execute("UPDATE dryer_rule_versions SET is_active=0, lock_epoch=?", (new_epoch,))
            conn.execute("UPDATE dryer_rule_versions SET is_active=1, lock_epoch=? WHERE rule_version=?", (new_epoch, target_version))
            return self._to_rule(conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (target_version,)).fetchone())

    def _compute_version_digest(self, conn: sqlite3.Connection, rule_version: str) -> str:
        rows = conn.execute(
            "SELECT zone_id, deck_level, active_count, digest FROM tier_checkpoints WHERE rule_version=? ORDER BY zone_id, deck_level",
            (rule_version,),
        ).fetchall()
        tiers = [(r["zone_id"], int(r["deck_level"]), int(r["active_count"]), r["digest"]) for r in rows if int(r["active_count"]) > 0]
        return hashlib.sha256(json.dumps({"rule_version": rule_version, "tiers": tiers}, separators=(",", ":")).encode()).hexdigest()[:16]

    def _apply_deltas(self, conn: sqlite3.Connection, rule_version: str, deltas: Sequence[TierDeltaPayload], sign: int, now: str) -> None:
        add_fields = (
            "active_count", "sum_wet_dev_q", "sum_wet_sq_q", "sum_temp_dev_q", "sum_temp_sq_q",
            "sum_valve_grad_q", "sum_pressure_dev_q", "sum_pressure_sq_q",
        )
        for d in deltas:
            row = conn.execute(
                "SELECT * FROM tier_checkpoints WHERE rule_version=? AND zone_id=? AND deck_level=?",
                (rule_version, d.zone_id, d.deck_level),
            ).fetchone()
            dv = tuple(int(getattr(d, f)) for f in add_fields)
            if row is None:
                if sign < 0:
                    raise OptimisticLockError(f"Cannot retract missing tier ({d.zone_id}, {d.deck_level})")
                digest_vals = (
                    d.active_count, d.anchor_wetness_q, d.anchor_temp_q,
                    d.sum_wet_dev_q, d.sum_wet_sq_q, d.sum_temp_dev_q, d.sum_temp_sq_q,
                    d.sum_valve_grad_q, d.anchor_pressure_q, d.sum_pressure_dev_q, d.sum_pressure_sq_q,
                )
                conn.execute(
                    "INSERT INTO tier_checkpoints (rule_version, zone_id, deck_level, active_count, "
                    "anchor_wetness_q, anchor_temp_q, sum_wet_dev_q, sum_wet_sq_q, sum_temp_dev_q, "
                    "sum_temp_sq_q, sum_valve_grad_q, anchor_pressure_q, sum_pressure_dev_q, sum_pressure_sq_q, "
                    "lock_version, digest, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,1,?,?)",
                    (rule_version, d.zone_id, d.deck_level, d.active_count,
                     str(d.anchor_wetness_q), str(d.anchor_temp_q),
                     str(d.sum_wet_dev_q), str(d.sum_wet_sq_q), str(d.sum_temp_dev_q),
                     str(d.sum_temp_sq_q), str(d.sum_valve_grad_q),
                     str(d.anchor_pressure_q), str(d.sum_pressure_dev_q), str(d.sum_pressure_sq_q),
                     _tier_digest(rule_version, d.zone_id, d.deck_level, digest_vals), now),
                )
            else:
                expected_lock = int(row["lock_version"])
                cv = tuple(int(row[k]) for k in add_fields)
                nv = tuple(c + sign * x for c, x in zip(cv, dv))
                if nv[0] < 0:
                    raise OptimisticLockError(f"Negative active_count on ({d.zone_id}, {d.deck_level})")
                digest_vals = (
                    nv[0], int(row["anchor_wetness_q"]), int(row["anchor_temp_q"]),
                    nv[1], nv[2], nv[3], nv[4], nv[5],
                    int(row["anchor_pressure_q"]), nv[6], nv[7],
                )
                cur = conn.execute(
                    "UPDATE tier_checkpoints SET active_count=?, sum_wet_dev_q=?, sum_wet_sq_q=?, sum_temp_dev_q=?, "
                    "sum_temp_sq_q=?, sum_valve_grad_q=?, sum_pressure_dev_q=?, sum_pressure_sq_q=?, "
                    "lock_version=lock_version+1, digest=?, updated_at=? "
                    "WHERE rule_version=? AND zone_id=? AND deck_level=? AND lock_version=?",
                    (nv[0], *(str(v) for v in nv[1:]),
                     _tier_digest(rule_version, d.zone_id, d.deck_level, digest_vals), now,
                     rule_version, d.zone_id, d.deck_level, expected_lock),
                )
                if cur.rowcount != 1:
                    raise OptimisticLockError(f"Optimistic lock conflict on ({d.zone_id}, {d.deck_level})")

    def commit_tier_deltas(
        self, batch_key: str, rule_version: str, deltas: Sequence[TierDeltaPayload],
        payload_digest: str, expected_lock_epoch: int | None = None,
    ) -> CommitOutcome:
        """Idempotently commit fixed-point tier deltas under an optimistic lock check."""
        now = _utc_now()
        with self._immediate_tx() as conn:
            rule_row = conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule_version,)).fetchone()
            if rule_row is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {rule_version}")
            if expected_lock_epoch is not None and int(rule_row["lock_epoch"]) != expected_lock_epoch:
                raise OptimisticLockError(f"Commit lock_epoch conflict: expected {expected_lock_epoch}, actual {rule_row['lock_epoch']}")
            existing = conn.execute("SELECT * FROM deck_commits WHERE batch_key=? AND rule_version=?", (batch_key, rule_version)).fetchone()
            incoming_deltas_json = json.dumps(
                [d.to_serializable() for d in deltas], separators=(",", ":")
            )
            if existing is not None:
                stored_deltas_json = str(existing["deltas_json"])
                if (
                    str(existing["payload_digest"]) != str(payload_digest)
                    or stored_deltas_json != incoming_deltas_json
                ):
                    raise AbnormalRetransmissionError(
                        f"Abnormal retransmission rejected for batch_key={batch_key!r} "
                        f"under rule_version={rule_version!r}: same batch key was already committed "
                        f"with a different payload (stored_digest={existing['payload_digest']}, "
                        f"incoming_digest={payload_digest}). Resend the identical payload for idempotent "
                        f"replay or use a new batch_key for a genuinely different batch."
                    )
                return CommitOutcome(batch_key, rule_version, True, int(existing["record_count"]), self._compute_version_digest(conn, rule_version), int(rule_row["lock_epoch"]))
            total = sum(d.active_count for d in deltas)
            conn.execute(
                "INSERT INTO deck_commits (batch_key, rule_version, record_count, retracted, payload_digest, deltas_json, committed_at) "
                "VALUES (?,?,?,0,?,?,?)",
                (batch_key, rule_version, total, payload_digest, incoming_deltas_json, now),
            )
            self._apply_deltas(conn, rule_version, deltas, sign=1, now=now)
            return CommitOutcome(batch_key, rule_version, False, total, self._compute_version_digest(conn, rule_version), int(rule_row["lock_epoch"]))

    def retract_commit(self, batch_key: str, rule_version: str) -> RetractOutcome:
        """Atomically retract a committed batch's exact fixed-point deltas."""
        now = _utc_now()
        with self._immediate_tx() as conn:
            row = conn.execute("SELECT * FROM deck_commits WHERE batch_key=? AND rule_version=?", (batch_key, rule_version)).fetchone()
            if row is None:
                raise KeyError(f"Commit not found for batch_key={batch_key}, rule={rule_version}")
            if int(row["retracted"]) == 1:
                return RetractOutcome(batch_key, rule_version, True, 0, self._compute_version_digest(conn, rule_version))
            deltas = [TierDeltaPayload.from_serializable(x) for x in json.loads(str(row["deltas_json"]))]
            self._apply_deltas(conn, rule_version, deltas, sign=-1, now=now)
            conn.execute("UPDATE deck_commits SET retracted=1 WHERE batch_key=? AND rule_version=?", (batch_key, rule_version))
            return RetractOutcome(batch_key, rule_version, False, int(row["record_count"]), self._compute_version_digest(conn, rule_version))

    def load_tier_checkpoints(self, rule_version: str) -> tuple[TierCheckpointRow, ...]:
        """Load all isolated tier checkpoints belonging strictly to rule_version."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM tier_checkpoints WHERE rule_version=? ORDER BY zone_id, deck_level", (rule_version,)).fetchall()
            return tuple(
                TierCheckpointRow(
                    str(r["rule_version"]), str(r["zone_id"]), int(r["deck_level"]), int(r["active_count"]),
                    int(r["anchor_wetness_q"]), int(r["anchor_temp_q"]), int(r["sum_wet_dev_q"]), int(r["sum_wet_sq_q"]),
                    int(r["sum_temp_dev_q"]), int(r["sum_temp_sq_q"]), int(r["sum_valve_grad_q"]),
                    int(r["lock_version"]), str(r["digest"]), str(r["updated_at"]),
                    int(r["anchor_pressure_q"]) if "anchor_pressure_q" in r.keys() else PRESSURE_ANCHOR_Q,
                    int(r["sum_pressure_dev_q"]) if "sum_pressure_dev_q" in r.keys() else 0,
                    int(r["sum_pressure_sq_q"]) if "sum_pressure_sq_q" in r.keys() else 0,
                )
                for r in rows
            )

    def list_commits(self, rule_version: str | None = None) -> list[dict[str, object]]:
        with self._lock:
            sql = "SELECT batch_key, rule_version, record_count, retracted, payload_digest, committed_at FROM deck_commits"
            params = (rule_version,) if rule_version is not None else ()
            if rule_version is not None:
                sql += " WHERE rule_version=?"
            rows = self._conn.execute(sql + " ORDER BY committed_at ASC, batch_key ASC", params).fetchall()
            return [
                {"batch_key": str(r["batch_key"]), "rule_version": str(r["rule_version"]), "record_count": int(r["record_count"]),
                 "retracted": bool(r["retracted"]), "payload_digest": str(r["payload_digest"]), "committed_at": str(r["committed_at"])}
                for r in rows
            ]

    def load_ledger_entries(self, rule_version: str) -> tuple[LedgerEntry, ...]:
        """Load every commit row (including retracted ones) with its exact stored deltas."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_key, rule_version, record_count, retracted, payload_digest, deltas_json, committed_at "
                "FROM deck_commits WHERE rule_version=? ORDER BY committed_at ASC, batch_key ASC",
                (rule_version,),
            ).fetchall()
            entries: list[LedgerEntry] = []
            for r in rows:
                deltas = tuple(TierDeltaPayload.from_serializable(x) for x in json.loads(str(r["deltas_json"])))
                entries.append(
                    LedgerEntry(
                        batch_key=str(r["batch_key"]), rule_version=str(r["rule_version"]),
                        record_count=int(r["record_count"]), retracted=bool(int(r["retracted"])),
                        payload_digest=str(r["payload_digest"]), committed_at=str(r["committed_at"]), deltas=deltas,
                    )
                )
            return tuple(entries)

    def iter_ledger_entries(self, rule_version: str) -> Iterator[LedgerEntry]:
        """Yield commit rows with deltas in canonical order without retaining the whole ledger."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_key, rule_version, record_count, retracted, payload_digest, deltas_json, committed_at "
                "FROM deck_commits WHERE rule_version=? ORDER BY committed_at ASC, batch_key ASC",
                (rule_version,),
            ).fetchall()
        for r in rows:
            yield LedgerEntry(
                batch_key=str(r["batch_key"]), rule_version=str(r["rule_version"]),
                record_count=int(r["record_count"]), retracted=bool(int(r["retracted"])),
                payload_digest=str(r["payload_digest"]), committed_at=str(r["committed_at"]),
                deltas=tuple(TierDeltaPayload.from_serializable(x) for x in json.loads(str(r["deltas_json"]))),
            )

    def load_commit_entry(self, batch_key: str, rule_version: str) -> LedgerEntry:
        """Load a single committed batch entry with its exact deltas."""
        with self._lock:
            r = self._conn.execute(
                "SELECT batch_key, rule_version, record_count, retracted, payload_digest, deltas_json, committed_at "
                "FROM deck_commits WHERE batch_key=? AND rule_version=?",
                (batch_key, rule_version),
            ).fetchone()
            if r is None:
                raise KeyError(f"Commit not found for batch_key={batch_key!r}, rule={rule_version!r}")
            return LedgerEntry(
                batch_key=str(r["batch_key"]), rule_version=str(r["rule_version"]),
                record_count=int(r["record_count"]), retracted=bool(int(r["retracted"])),
                payload_digest=str(r["payload_digest"]), committed_at=str(r["committed_at"]),
                deltas=tuple(TierDeltaPayload.from_serializable(x) for x in json.loads(str(r["deltas_json"]))),
            )

    def save_reconcile_evidence(self, receipt: dict[str, Any]) -> ReconcileEvidenceRecord:
        """Content-address and persist an adjudication receipt; identical facts keep the first credential."""
        receipt_id = str(receipt["receipt_id"])
        created_at = str(receipt.get("issued_at") or _utc_now())
        digests = receipt.get("digests") if isinstance(receipt.get("digests"), dict) else {}
        ledger_digest = str(receipt.get("ledger_digest") or digests.get("ledger_digest") or "")
        checkpoint_digest = str(receipt.get("checkpoint_digest") or digests.get("checkpoint_digest") or "")
        replay_digest = str(receipt.get("replay_digest") or digests.get("replay_digest") or "")
        receipt_json = json.dumps(receipt, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        with self._immediate_tx() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO reconcile_evidence "
                "(receipt_id, rule_version, verdict, mode, evidence_hash, ledger_digest, checkpoint_digest, "
                "replay_digest, created_at, receipt_json) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (receipt_id, str(receipt["rule_version"]), str(receipt["verdict"]), str(receipt["mode"]),
                 str(receipt["evidence_hash"]), ledger_digest, checkpoint_digest,
                 replay_digest, created_at, receipt_json),
            )
            row = conn.execute("SELECT * FROM reconcile_evidence WHERE receipt_id=?", (receipt_id,)).fetchone()
        return self._evidence_row(row)

    def get_reconcile_evidence(self, receipt_id: str) -> ReconcileEvidenceRecord:
        with self._lock:
            row = self._conn.execute("SELECT * FROM reconcile_evidence WHERE receipt_id=?", (receipt_id,)).fetchone()
            if row is None:
                raise EvidenceNotFoundError(f"Reconcile evidence not found: {receipt_id}")
            return self._evidence_row(row)

    def list_reconcile_evidence(self, rule_version: str | None = None, limit: int = 50) -> tuple[ReconcileEvidenceRecord, ...]:
        with self._lock:
            if rule_version is None:
                rows = self._conn.execute(
                    "SELECT * FROM reconcile_evidence ORDER BY created_at DESC, receipt_id DESC LIMIT ?", (int(limit),)
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM reconcile_evidence WHERE rule_version=? ORDER BY created_at DESC, receipt_id DESC LIMIT ?",
                    (rule_version, int(limit)),
                ).fetchall()
            return tuple(self._evidence_row(r) for r in rows)

    @staticmethod
    def _evidence_row(r: sqlite3.Row) -> ReconcileEvidenceRecord:
        return ReconcileEvidenceRecord(
            receipt_id=str(r["receipt_id"]), rule_version=str(r["rule_version"]), verdict=str(r["verdict"]),
            mode=str(r["mode"]), evidence_hash=str(r["evidence_hash"]), ledger_digest=str(r["ledger_digest"]),
            checkpoint_digest=str(r["checkpoint_digest"]), replay_digest=str(r["replay_digest"]),
            created_at=str(r["created_at"]), receipt=json.loads(str(r["receipt_json"])),
        )

    def version_digest(self, rule_version: str) -> str:
        with self._lock:
            return self._compute_version_digest(self._conn, rule_version)
