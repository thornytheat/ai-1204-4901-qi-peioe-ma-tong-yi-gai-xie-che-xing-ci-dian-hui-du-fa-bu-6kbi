"""M8 recovery engine: boundary adjudication, coherence closure, scope gate, atomic apply.

The engine reuses the M3 epoch table and transition audit stream but owns the
multi-brand recovery transaction so that a boundary expansion touching several
scopes commits atomically with its receipt and idempotency record.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import sqlite3
import threading
from typing import Any, Callable

from auto_oe_rewriter.core import OeLedgerDB, compute_canonical_digest
from auto_oe_rewriter.dict_epoch_gate.epoch_gate_engine import (
    _row_to_epoch,
    half_open_overlap,
    parse_iso_utc,
    utc_now_iso,
)
from auto_oe_rewriter.dict_epoch_gate.contracts import EpochStatus, LexiconEpochRecord

from auto_oe_rewriter.emergency_recovery.contracts import (
    BoundaryPlan,
    BoundaryPolicy,
    CoherenceGap,
    CrossScopeBoundaryError,
    GenericAliasGapError,
    PlanMember,
    RecoveryBoundaryUnresolvedError,
    RecoveryCommand,
    RecoveryDecision,
    RecoveryReceipt,
    RecoveryScope,
    RecoveryTargetNotFoundError,
    ScopeContentionError,
    ScopeRef,
    VersionBasis,
    CHANNEL_WILDCARD,
    SelectionRule,
    BasisRole,
)


LIVE_STATUSES = (EpochStatus.ACTIVE.value, EpochStatus.CANARY.value)
#: Admission lease; a contender only loses to a fresh holder. Operations are short.
ADMISSION_LEASE_SECONDS = 120


# ---------------------------------------------------------------------------
# Generic-alias coherence helpers
# ---------------------------------------------------------------------------


def payload_of(record: LexiconEpochRecord | dict[str, Any] | None) -> dict[str, Any]:
    if record is None:
        return {}
    if isinstance(record, LexiconEpochRecord):
        return record.payload or {}
    if isinstance(record, dict):
        payload = record.get("payload")
        if isinstance(payload, dict):
            return payload
        return record
    return {}


def generic_alias_map(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Index the channel-shared generic alias catalog by alias_key."""
    indexed: dict[str, dict[str, Any]] = {}
    for item in payload.get("generic_aliases") or ():
        if isinstance(item, dict) and item.get("alias_key"):
            indexed[str(item["alias_key"])] = item
    return indexed


def generic_alias_refs(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract brand -> generic-layer version references.

    Supports the explicit ``generic_alias_refs`` section plus alias edges that are
    explicitly tagged as shared generic-layer edges.
    """
    refs: list[dict[str, Any]] = []
    for item in payload.get("generic_alias_refs") or ():
        if isinstance(item, dict) and item.get("alias_key"):
            refs.append(item)
    for edge in payload.get("alias_edges") or ():
        if not isinstance(edge, dict):
            continue
        if edge.get("layer") == "GENERIC" or edge.get("shared") is True:
            key = edge.get("alias_key") or edge.get("generic_alias_key")
            if key:
                refs.append(
                    {
                        "alias_key": str(key),
                        "canonical_oe": edge.get("target_oe") or edge.get("canonical_oe"),
                    }
                )
    return refs


def coherence_gaps(
    brand_record: LexiconEpochRecord | dict[str, Any] | None,
    generic_record: LexiconEpochRecord | dict[str, Any] | None,
) -> list[CoherenceGap]:
    """Return generic-alias落差 between a brand recovery basis and a generic layer."""
    brand_payload = payload_of(brand_record)
    generic_payload = payload_of(generic_record)
    generic_epoch_id = ""
    if isinstance(generic_record, LexiconEpochRecord):
        generic_epoch_id = generic_record.epoch_id
    elif isinstance(generic_record, dict):
        generic_epoch_id = str(generic_record.get("epoch_id") or "")

    gmap = generic_alias_map(generic_payload)
    gaps: list[CoherenceGap] = []
    for ref in generic_alias_refs(brand_payload):
        key = str(ref["alias_key"])
        expected = ref.get("canonical_oe") or ref.get("canonical")
        expected_str = str(expected) if expected else None
        generic_item = gmap.get(key)
        if generic_item is None:
            gaps.append(
                CoherenceGap(
                    kind="GENERIC_ALIAS_MISSING",
                    alias_key=key,
                    expected_canonical_oe=expected_str,
                    active_canonical_oe=None,
                    generic_epoch_id=generic_epoch_id or None,
                    detail=f"品牌版本依据引用的通用别名 {key} 在在用渠道通用词典中缺失",
                )
            )
            continue
        actual = generic_item.get("canonical_oe") or generic_item.get("canonical")
        actual_str = str(actual) if actual else None
        if expected_str and actual_str and expected_str != actual_str:
            gaps.append(
                CoherenceGap(
                    kind="GENERIC_ALIAS_CANONICAL_DRIFT",
                    alias_key=key,
                    expected_canonical_oe=expected_str,
                    active_canonical_oe=actual_str,
                    generic_epoch_id=generic_epoch_id or str(generic_item.get("epoch_id") or ""),
                    detail=(
                        f"通用别名 {key} 版本落差：品牌恢复依据指向 {expected_str}，"
                        f"在用渠道通用层指向 {actual_str}"
                    ),
                )
            )
    return gaps


def coherence_report(
    brand_record: LexiconEpochRecord | None,
    generic_record: LexiconEpochRecord | None,
) -> dict[str, Any]:
    gaps = coherence_gaps(brand_record, generic_record)
    refs = generic_alias_refs(payload_of(brand_record))
    return {
        "checked_generic_refs": len(refs),
        "gap_count": len(gaps),
        "compatible": not gaps,
        "generic_layer_epoch_id": generic_record.epoch_id if generic_record else None,
        "generic_layer_fingerprint": generic_record.epoch_fingerprint if generic_record else None,
        "gaps": [g.to_dict() for g in gaps],
    }


# ---------------------------------------------------------------------------
# In-process per-scope first-arrival lock (deterministic for threads / dispatch)
# ---------------------------------------------------------------------------


class ScopeLockManager:
    """Non-blocking per-scope locks: concurrent contenders fail fast (first wins)."""

    def __init__(self) -> None:
        self._registry_guard = threading.Lock()
        self._locks: dict[str, threading.Lock] = {}
        self._owners: dict[str, str] = {}

    def _get_lock(self, key: str) -> threading.Lock:
        with self._registry_guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._locks[key] = lock
            return lock

    def holder_of(self, key: str) -> str | None:
        with self._registry_guard:
            return self._owners.get(key)

    def acquire_many(
        self, keys: list[str] | tuple[str, ...], request_id: str
    ) -> list[tuple[str, threading.Lock]]:
        tokens: list[tuple[str, threading.Lock]] = []
        for key in sorted(set(keys)):
            lock = self._get_lock(key)
            if not lock.acquire(blocking=False):
                holder = self.holder_of(key)
                for acquired_key, acquired_lock in reversed(tokens):
                    acquired_lock.release()
                    with self._registry_guard:
                        self._owners.pop(acquired_key, None)
                raise ScopeContentionError(key, holder or request_id)
            tokens.append((key, lock))
            with self._registry_guard:
                self._owners[key] = request_id
        return tokens

    def release_many(self, tokens: list[tuple[str, threading.Lock]]) -> None:
        for key, lock in tokens:
            lock.release()
            with self._registry_guard:
                if self._owners.get(key) is not None:
                    self._owners.pop(key, None)


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


class RecoveryEngine:
    """Transactional SQLite engine for boundary adjudication and recovery apply."""

    def __init__(self, ledger_db: OeLedgerDB) -> None:
        self._db = ledger_db
        #: Test/injection hook invoked inside the apply transaction (fault drills).
        self.before_apply: Callable[[BoundaryPlan], None] | None = None

    # -- small row helpers --------------------------------------------------

    def _load_record(self, conn: sqlite3.Connection, epoch_id: str) -> LexiconEpochRecord | None:
        row = conn.execute("SELECT * FROM lexicon_epochs WHERE epoch_id = ?", (epoch_id,)).fetchone()
        return _row_to_epoch(row) if row is not None else None

    def _current_live(
        self, conn: sqlite3.Connection, scope: ScopeRef, as_of: str | None = None
    ) -> LexiconEpochRecord | None:
        """Resolve the live epoch exactly like M3's active snapshot resolver."""
        as_of_dt = parse_iso_utc(as_of) if as_of else None
        rows = conn.execute(
            """
            SELECT * FROM lexicon_epochs
            WHERE channel = ? AND brand_scope = ? AND status IN (?, ?)
            ORDER BY effective_from DESC, epoch_id DESC
            """,
            (scope.channel, scope.brand_scope, LIVE_STATUSES[0], LIVE_STATUSES[1]),
        ).fetchall()
        matched: LexiconEpochRecord | None = None
        for row in rows:
            rec = _row_to_epoch(row)
            if as_of_dt is None:
                matched = rec
                break
            start_dt = parse_iso_utc(rec.effective_from)
            end_dt = parse_iso_utc(rec.effective_to) if rec.effective_to else None
            if start_dt <= as_of_dt and (end_dt is None or as_of_dt < end_dt):
                matched = rec
                break
        return matched

    def _predecessor(
        self, conn: sqlite3.Connection, scope: ScopeRef, exclude_epoch_id: str
    ) -> LexiconEpochRecord | None:
        """Pick the latest previously in-use epoch of the SAME scope.

        LIVE/ACTIVE and SUPERSEDED bases rank ahead of ROLLED_BACK candidates so a
        failed canary is never chosen as the version basis.
        """
        rows = conn.execute(
            """
            SELECT * FROM lexicon_epochs
            WHERE channel = ? AND brand_scope = ? AND epoch_id != ?
              AND status IN ('ACTIVE', 'CANARY', 'SUPERSEDED', 'ROLLED_BACK')
            ORDER BY CASE status
                         WHEN 'ACTIVE' THEN 0
                         WHEN 'SUPERSEDED' THEN 1
                         WHEN 'CANARY' THEN 2
                         WHEN 'ROLLED_BACK' THEN 3
                         ELSE 4
                     END,
                     effective_from DESC, created_at DESC, epoch_id DESC
            """,
            (scope.channel, scope.brand_scope, exclude_epoch_id),
        ).fetchall()
        return _row_to_epoch(rows[0]) if rows else None

    def _find_window_conflicts(
        self,
        conn: sqlite3.Connection,
        scope: ScopeRef,
        start_dt: datetime,
        end_dt: datetime | None,
        exclude_epoch_id: str,
    ) -> list[dict[str, Any]]:
        rows = conn.execute(
            """
            SELECT epoch_id, status, effective_from, effective_to
            FROM lexicon_epochs
            WHERE channel = ? AND brand_scope = ? AND status IN (?, ?)
            ORDER BY effective_from ASC, epoch_id ASC
            """,
            (scope.channel, scope.brand_scope, LIVE_STATUSES[0], LIVE_STATUSES[1]),
        ).fetchall()
        conflicts: list[dict[str, Any]] = []
        for row in rows:
            existing_id = str(row["epoch_id"])
            if existing_id == exclude_epoch_id:
                continue
            ex_start = parse_iso_utc(str(row["effective_from"]))
            ex_end = parse_iso_utc(str(row["effective_to"])) if row["effective_to"] else None
            overlap = half_open_overlap(start_dt, end_dt, ex_start, ex_end)
            if overlap is not None:
                ov_start, ov_end = overlap
                conflicts.append(
                    {
                        "conflicting_epoch_id": existing_id,
                        "conflicting_status": str(row["status"]),
                        "existing_from": str(row["effective_from"]),
                        "existing_to": (str(row["effective_to"]) if row["effective_to"] else None),
                        "overlap_start": ov_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "overlap_end": ov_end.strftime("%Y-%m-%dT%H:%M:%SZ") if ov_end else None,
                    }
                )
        return conflicts

    def _append_transition(
        self,
        conn: sqlite3.Connection,
        record: LexiconEpochRecord,
        action: str,
        from_status: str,
        to_status: str,
        reason: str,
        now_ts: str,
    ) -> None:
        conn.execute(
            """
            INSERT INTO epoch_transitions (
                epoch_id, brand_scope, channel, action, from_status, to_status,
                previous_fingerprint, new_fingerprint, reason, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.epoch_id,
                record.brand_scope,
                record.channel,
                action,
                from_status,
                to_status,
                record.epoch_fingerprint,
                record.epoch_fingerprint,
                reason,
                now_ts,
            ),
        )

    # -- idempotency / operation store --------------------------------------

    def get_operation(self, request_id: str) -> dict[str, Any] | None:
        with self._db.readonly() as conn:
            row = conn.execute(
                "SELECT * FROM coordination_requests WHERE request_id = ?", (request_id,)
            ).fetchone()
        if row is None:
            return None
        return {
            "request_id": str(row["request_id"]),
            "operation": str(row["operation"]),
            "scope_key": str(row["scope_key"]),
            "content_fingerprint": str(row["content_fingerprint"]),
            "status": str(row["status"]),
            "http_status": int(row["http_status"]),
            "result": json.loads(str(row["result_json"])),
            "created_at": str(row["created_at"]),
            "finished_at": str(row["finished_at"]),
        }

    def list_operations(self, scope_key: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(500, int(limit)))
        with self._db.readonly() as conn:
            if scope_key:
                rows = conn.execute(
                    "SELECT request_id, operation, scope_key, content_fingerprint, status, http_status, created_at, finished_at "
                    "FROM coordination_requests WHERE scope_key = ? ORDER BY created_at DESC LIMIT ?",
                    (scope_key, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT request_id, operation, scope_key, content_fingerprint, status, http_status, created_at, finished_at "
                    "FROM coordination_requests ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [dict(row) for row in rows]

    def list_receipts(self, request_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(500, int(limit)))
        with self._db.readonly() as conn:
            if request_id:
                rows = conn.execute(
                    "SELECT receipt_json FROM recovery_receipts WHERE request_id = ? ORDER BY created_at DESC LIMIT ?",
                    (request_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT receipt_json FROM recovery_receipts ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [json.loads(str(row["receipt_json"])) for row in rows]

    def store_operation(
        self,
        request_id: str,
        operation: str,
        scope_key: str,
        content_fingerprint: str,
        http_status: int,
        result: dict[str, Any],
    ) -> None:
        now_ts = utc_now_iso()
        with self._db.transaction(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO coordination_requests (
                    request_id, operation, scope_key, content_fingerprint, status,
                    http_status, result_json, created_at, finished_at
                ) VALUES (?, ?, ?, ?, 'COMPLETED', ?, ?, ?, ?)
                """,
                (
                    request_id,
                    operation,
                    scope_key,
                    content_fingerprint,
                    http_status,
                    json.dumps(result, ensure_ascii=False, sort_keys=True),
                    now_ts,
                    now_ts,
                ),
            )

    # -- cross-instance scope admission gate ---------------------------------

    def admit_scopes(self, keys: list[str], request_id: str) -> None:
        now_dt = datetime.now(timezone.utc)
        lease_until = now_dt + timedelta(seconds=ADMISSION_LEASE_SECONDS)
        now_ts = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        lease_ts = lease_until.strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._db.transaction(immediate=True) as conn:
            for key in sorted(set(keys)):
                existing = conn.execute(
                    "SELECT request_id, lease_expires_at FROM scope_admissions WHERE scope_key = ?", (key,)
                ).fetchone()
                if existing is not None:
                    try:
                        expired = parse_iso_utc(str(existing["lease_expires_at"])) <= now_dt
                    except Exception:  # noqa: BLE001 - malformed lease treated as expired
                        expired = True
                    if not expired:
                        raise ScopeContentionError(key, str(existing["request_id"]))
                    conn.execute("DELETE FROM scope_admissions WHERE scope_key = ?", (key,))
                conn.execute(
                    "INSERT INTO scope_admissions (scope_key, request_id, acquired_at, lease_expires_at) "
                    "VALUES (?, ?, ?, ?)",
                    (key, request_id, now_ts, lease_ts),
                )

    def release_scopes(self, keys: list[str], request_id: str) -> None:
        if not keys:
            return
        with self._db.transaction(immediate=True) as conn:
            for key in set(keys):
                conn.execute(
                    "DELETE FROM scope_admissions WHERE scope_key = ? AND request_id = ?",
                    (key, request_id),
                )

    # -- adjudication --------------------------------------------------------

    def _ownership_checked(
        self, conn: sqlite3.Connection, epoch_id: str, scope: ScopeRef, *, what: str
    ) -> LexiconEpochRecord:
        record = self._load_record(conn, epoch_id)
        if record is None:
            raise RecoveryTargetNotFoundError(f"Unknown {what} epoch_id: {epoch_id}")
        if record.channel != scope.channel or record.brand_scope != scope.brand_scope:
            owner = ScopeRef(record.channel, record.brand_scope).key
            raise CrossScopeBoundaryError(
                f"{what} epoch {epoch_id} belongs to scope {owner}, but recovery boundary is {scope.key}; "
                "cross-brand old versions must not replace the in-use dictionary",
                {
                    "requested_scope": scope.key,
                    "epoch_owner_scope": owner,
                    "epoch_id": epoch_id,
                    "violation": "CROSS_BRAND_VERSION_BOUNDARY",
                },
            )
        return record

    def _brand_only_plan(
        self,
        command: RecoveryCommand,
        requested: ScopeRef,
        fault: LexiconEpochRecord,
        target: LexiconEpochRecord,
        generic_active: LexiconEpochRecord | None,
        gaps: list[CoherenceGap],
        rationale: list[str],
        decision: RecoveryDecision = RecoveryDecision.BRAND_ONLY,
        expansion: str = "NONE",
        level: str = "BRAND",
        extra_members: list[PlanMember] | None = None,
        coherence: dict[str, Any] | None = None,
    ) -> BoundaryPlan:
        primary = PlanMember(
            channel=requested.channel,
            brand_scope=requested.brand_scope,
            role=BasisRole.PRIMARY_FAULT.value,
            fault_epoch_id=fault.epoch_id,
            target_epoch_id=target.epoch_id,
            selection=(
                SelectionRule.EXPLICIT_REQUEST.value
                if command.restore_epoch_id
                else SelectionRule.LATEST_PREDECESSOR.value
            ),
        )
        members = [primary] + list(extra_members or [])
        brand_scopes = tuple(m.brand_scope for m in members if m.brand_scope != CHANNEL_WILDCARD)
        layers = ["brand_lexicon"]
        if any(m.brand_scope == CHANNEL_WILDCARD for m in members):
            layers.append("generic_alias")
        scope = RecoveryScope(
            channel=requested.channel,
            requested_brand_scope=requested.brand_scope,
            level=level,
            scope_keys=tuple(m.scope_key for m in members),
            brand_scopes=brand_scopes,
            layers=tuple(layers),
            touched_scopes=tuple(m.to_dict() for m in members),
            expansion=expansion,
            rationale=tuple(rationale),
        )
        report = coherence or coherence_report(target, generic_active)
        return BoundaryPlan(
            decision=decision,
            policy=command.policy,
            command=command,
            scope=scope,
            members=tuple(members),
            coherence=report,
            gaps=tuple(gaps),
        )

    def adjudicate(self, command: RecoveryCommand) -> BoundaryPlan:
        """Pure read-only boundary adjudication; raises on unresolvable boundaries."""
        with self._db.readonly() as conn:
            return self._adjudicate_conn(conn, command)

    def _adjudicate_conn(self, conn: sqlite3.Connection, command: RecoveryCommand) -> BoundaryPlan:
        requested = command.scope_ref()

        # --- Channel-wide emergency / explicit channel_full policy ----------
        if command.policy is BoundaryPolicy.CHANNEL_FULL or requested.is_channel_wide or command.scope_level == "channel":
            return self._adjudicate_channel_full(conn, command, requested)

        # --- Single faulty brand -------------------------------------------
        # Validate an explicit version basis first: a cross-scope old epoch must be
        # rejected as a boundary violation regardless of current fault resolution.
        explicit_target: LexiconEpochRecord | None = None
        if command.restore_epoch_id:
            explicit_target = self._ownership_checked(
                conn, command.restore_epoch_id, requested, what="restore"
            )

        if command.fault_epoch_id:
            fault = self._ownership_checked(
                conn, command.fault_epoch_id, requested, what="fault"
            )
        else:
            fault = self._current_live(conn, requested, command.as_of)
            if fault is None:
                raise RecoveryTargetNotFoundError(
                    f"No live lexicon epoch for scope {requested.key} as_of={command.as_of}; "
                    "supply fault_epoch_id explicitly"
                )

        if explicit_target is not None:
            target = explicit_target
        else:
            target = self._predecessor(conn, requested, fault.epoch_id)
            if target is None:
                raise RecoveryTargetNotFoundError(
                    f"No predecessor version found for {requested.key} excluding fault epoch {fault.epoch_id}; "
                    "supply restore_epoch_id within the same brand/channel scope"
                )

        generic_scope = ScopeRef(command.channel, CHANNEL_WILDCARD)
        generic_active = self._current_live(conn, generic_scope, command.as_of)
        gaps = coherence_gaps(target, generic_active)
        report = coherence_report(target, generic_active)
        report["adjudication_input"] = {
            "fault_epoch_id": fault.epoch_id,
            "restore_target_epoch_id": target.epoch_id,
            "generic_active_epoch_id": generic_active.epoch_id if generic_active else None,
        }

        # --- Explicit brand-only policy: safety first, gap is rejected ------
        if command.policy is BoundaryPolicy.BRAND_ONLY:
            if gaps:
                recommended = None
                try:
                    closure = self._build_generic_closure(
                        conn, command, requested, fault, target, generic_active, gaps
                    )
                    recommended = closure.to_dict()
                except RecoveryCoordinationError:
                    recommended = None
                raise GenericAliasGapError([g.to_dict() for g in gaps], recommended)
            return self._brand_only_plan(
                command,
                requested,
                fault,
                target,
                generic_active,
                gaps,
                rationale=[
                    "POLICY_BRAND_ONLY",
                    "通用别名层与故障厂牌恢复依据兼容，恢复边界限定在故障厂牌，不连带正常厂牌",
                ],
                coherence=report,
            )

        # --- Adaptive (default): system adjudicates the minimal coherent boundary
        if not gaps:
            rationale = ["ADAPTIVE_BRAND_BOUNDARY", "故障厂牌的历史版本与在用渠道通用别名层一致，无通用别名落差"]
            if generic_active is None and generic_alias_refs(payload_of(target)):
                rationale.append("CHANNEL_GENERIC_LAYER_ABSENT")
            return self._brand_only_plan(
                command, requested, fault, target, generic_active, gaps, rationale, coherence=report
            )

        return self._build_generic_closure(
            conn, command, requested, fault, target, generic_active, gaps, base_report=report
        )

    def _adjudicate_channel_full(
        self, conn: sqlite3.Connection, command: RecoveryCommand, requested: ScopeRef
    ) -> BoundaryPlan:
        rows = conn.execute(
            """
            SELECT DISTINCT brand_scope FROM lexicon_epochs
            WHERE channel = ? AND status IN (?, ?)
            ORDER BY brand_scope ASC
            """,
            (command.channel, LIVE_STATUSES[0], LIVE_STATUSES[1]),
        ).fetchall()
        brand_scopes = [str(r["brand_scope"]) for r in rows]
        if not brand_scopes:
            raise RecoveryTargetNotFoundError(f"No live catalog scopes in channel {command.channel}")

        members: list[PlanMember] = []
        targets: dict[str, LexiconEpochRecord] = {}
        for brand in brand_scopes:
            scope = ScopeRef(command.channel, brand)
            fault = self._current_live(conn, scope, command.as_of)
            if fault is None:
                continue
            target = self._predecessor(conn, scope, fault.epoch_id)
            if target is None:
                raise RecoveryTargetNotFoundError(
                    f"Channel-wide recovery cannot find a predecessor for scope {scope.key} "
                    f"(fault={fault.epoch_id})"
                )
            role = BasisRole.SHARED_GENERIC_LAYER.value if brand == CHANNEL_WILDCARD else BasisRole.CHANNEL_MEMBER.value
            members.append(
                PlanMember(
                    channel=command.channel,
                    brand_scope=brand,
                    role=role,
                    fault_epoch_id=fault.epoch_id,
                    target_epoch_id=target.epoch_id,
                    selection=SelectionRule.LATEST_PREDECESSOR.value,
                )
            )
            targets[brand] = target

        generic_target = targets.get(CHANNEL_WILDCARD)
        warnings: list[dict[str, Any]] = []
        checked = 0
        for brand, target_rec in targets.items():
            if brand == CHANNEL_WILDCARD or generic_target is None:
                continue
            checked += 1
            residual = coherence_gaps(target_rec, generic_target)
            for gap in residual:
                warnings.append({"brand_scope": brand, **gap.to_dict()})

        report = {
            "checked_generic_refs": checked,
            "gap_count": len(warnings),
            "compatible": not warnings,
            "generic_layer_epoch_id": generic_target.epoch_id if generic_target else None,
            "generic_layer_fingerprint": generic_target.epoch_fingerprint if generic_target else None,
            "warnings": warnings,
            "mode": "CHANNEL_FULL_PER_SCOPE_OWN_VERSION",
        }
        rationale = [
            "CHANNEL_WIDE_EMERGENCY_REQUEST"
            if requested.is_channel_wide or command.scope_level == "channel"
            else "POLICY_CHANNEL_FULL",
            "同渠道全系应急恢复：每个厂牌只回退到本 scope 自己的上一在用版本，跨厂牌旧版不越界顶替",
        ]
        scope = RecoveryScope(
            channel=command.channel,
            requested_brand_scope=requested.brand_scope,
            level="CHANNEL",
            scope_keys=tuple(m.scope_key for m in members),
            brand_scopes=tuple(m.brand_scope for m in members if m.brand_scope != CHANNEL_WILDCARD),
            layers=tuple(
                ["brand_lexicon", "generic_alias"]
                if any(m.brand_scope == CHANNEL_WILDCARD for m in members)
                else ["brand_lexicon"]
            ),
            touched_scopes=tuple(m.to_dict() for m in members),
            expansion="CHANNEL_FULL_POLICY",
            rationale=tuple(rationale),
        )
        return BoundaryPlan(
            decision=RecoveryDecision.CHANNEL_FULL,
            policy=command.policy,
            command=command,
            scope=scope,
            members=tuple(members),
            coherence=report,
            gaps=(),
        )

    def _build_generic_closure(
        self,
        conn: sqlite3.Connection,
        command: RecoveryCommand,
        requested: ScopeRef,
        fault: LexiconEpochRecord,
        target: LexiconEpochRecord,
        generic_active: LexiconEpochRecord | None,
        gaps: list[CoherenceGap],
        base_report: dict[str, Any] | None = None,
    ) -> BoundaryPlan:
        """Expand the boundary along the shared generic-alias dependency closure."""
        if generic_active is None:
            raise RecoveryBoundaryUnresolvedError(
                "Brand recovery basis references channel generic aliases but no live generic layer exists",
                {"gaps": [g.to_dict() for g in gaps], "reason": "GENERIC_ALIAS_LAYER_MISSING"},
            )
        generic_scope = ScopeRef(command.channel, CHANNEL_WILDCARD)
        generic_target = self._predecessor(conn, generic_scope, generic_active.epoch_id)
        if generic_target is None:
            raise RecoveryBoundaryUnresolvedError(
                f"Generic layer {generic_active.epoch_id} has no predecessor to restore the compatible basis",
                {"generic_active_epoch_id": generic_active.epoch_id, "reason": "GENERIC_LAYER_NO_FALLBACK"},
            )

        # The primary brand's restored basis must be coherent with the restored generic layer.
        primary_residual = coherence_gaps(target, generic_target)
        if primary_residual:
            raise RecoveryBoundaryUnresolvedError(
                "Primary brand recovery basis remains incompatible with the fallback generic layer",
                {"gaps": [g.to_dict() for g in primary_residual], "reason": "RECOVERY_BASIS_INCOMPATIBLE"},
            )

        closure_members: list[PlanMember] = [
            PlanMember(
                channel=requested.channel,
                brand_scope=requested.brand_scope,
                role=BasisRole.PRIMARY_FAULT.value,
                fault_epoch_id=fault.epoch_id,
                target_epoch_id=target.epoch_id,
                selection=(
                    SelectionRule.EXPLICIT_REQUEST.value
                    if command.restore_epoch_id
                    else SelectionRule.LATEST_PREDECESSOR.value
                ),
            ),
            PlanMember(
                channel=command.channel,
                brand_scope=CHANNEL_WILDCARD,
                role=BasisRole.SHARED_GENERIC_LAYER.value,
                fault_epoch_id=generic_active.epoch_id,
                target_epoch_id=generic_target.epoch_id,
                selection=SelectionRule.CLOSURE_COMPATIBLE.value,
            ),
        ]

        # Find other brands whose CURRENT live dictionary binds the active (drifted)
        # generic layer and would therefore suffer the same alias gap if left in place.
        coupled_brands: list[str] = []
        other_rows = conn.execute(
            """
            SELECT DISTINCT brand_scope FROM lexicon_epochs
            WHERE channel = ? AND status IN (?, ?) AND brand_scope <> ? AND brand_scope <> ?
            ORDER BY brand_scope ASC
            """,
            (command.channel, LIVE_STATUSES[0], LIVE_STATUSES[1], CHANNEL_WILDCARD, requested.brand_scope),
        ).fetchall()
        for row in other_rows:
            brand = str(row["brand_scope"])
            brand_scope_ref = ScopeRef(command.channel, brand)
            current = self._current_live(conn, brand_scope_ref, command.as_of)
            if current is None:
                continue
            # Current brand dict vs the OLD generic target: any gap means it is coupled
            # to the displaced generic version and must be restored to its own basis.
            coupled_gaps = coherence_gaps(current, generic_target)
            if not coupled_gaps:
                continue
            brand_target = self._predecessor(conn, brand_scope_ref, current.epoch_id)
            if brand_target is None:
                raise RecoveryBoundaryUnresolvedError(
                    f"Coupled brand {brand} has no predecessor version for the closure recovery",
                    {"brand_scope": brand, "reason": "COUPLED_BRAND_NO_FALLBACK"},
                )
            target_gaps = coherence_gaps(brand_target, generic_target)
            if target_gaps:
                raise RecoveryBoundaryUnresolvedError(
                    f"Predecessor of coupled brand {brand} is not coherent with the restored generic layer",
                    {"brand_scope": brand, "gaps": [g.to_dict() for g in target_gaps],
                     "reason": "CLOSURE_BASIS_INCOMPATIBLE"},
                )
            closure_members.append(
                PlanMember(
                    channel=command.channel,
                    brand_scope=brand,
                    role=BasisRole.COUPLED_BRAND.value,
                    fault_epoch_id=current.epoch_id,
                    target_epoch_id=brand_target.epoch_id,
                    selection=SelectionRule.CLOSURE_COMPATIBLE.value,
                )
            )
            coupled_brands.append(brand)

        decision = (
            RecoveryDecision.CHANNEL_CLOSURE if coupled_brands
            else RecoveryDecision.GENERIC_LAYER_EXPANDED
        )
        level = "CHANNEL" if coupled_brands else "GENERIC_LAYER"
        rationale = [
            "ADAPTIVE_COHERENCE_CLOSURE",
            f"故障厂牌恢复依据与在用通用别名层 {generic_active.epoch_id} 存在落差，"
            f"边界上扩至兼容的通用别名层版本 {generic_target.epoch_id}",
        ]
        if coupled_brands:
            rationale.append(
                f"依赖闭包波及同渠道厂牌 {coupled_brands}：其在用词典绑定被替换的通用别名版本，"
                "须各自回退到本 scope 兼容版本；其余无耦合厂牌保持在用，避免伤及正常车型"
            )
        else:
            rationale.append("无其他厂牌绑定受影响的通用别名版本，闭包止于通用别名层")

        scope = RecoveryScope(
            channel=command.channel,
            requested_brand_scope=requested.brand_scope,
            level=level,
            scope_keys=tuple(m.scope_key for m in closure_members),
            brand_scopes=tuple(m.brand_scope for m in closure_members if m.brand_scope != CHANNEL_WILDCARD),
            layers=("brand_lexicon", "generic_alias"),
            touched_scopes=tuple(m.to_dict() for m in closure_members),
            expansion="GENERIC_ALIAS_COHERENCE_CLOSURE",
            rationale=tuple(rationale),
        )
        report = dict(base_report or coherence_report(target, generic_active))
        report.update(
            {
                "compatible_after_closure": True,
                "resolved_by_generic_layer": generic_target.epoch_id,
                "resolved_generic_fingerprint": generic_target.epoch_fingerprint,
                "trigger_gaps": [g.to_dict() for g in gaps],
                "coupled_brands": coupled_brands,
                "closure_member_count": len(closure_members),
            }
        )
        return BoundaryPlan(
            decision=decision,
            policy=command.policy,
            command=command,
            scope=scope,
            members=tuple(closure_members),
            coherence=report,
            gaps=tuple(gaps),
        )

    # -- apply ---------------------------------------------------------------

    def execute(
        self,
        command: RecoveryCommand,
        plan: BoundaryPlan,
        content_fingerprint: str,
        cache_evicted_entries: int = 0,
    ) -> dict[str, Any]:
        """Apply the planned boundary atomically and persist the receipt."""
        now_ts = utc_now_iso()
        receipt_id = (
            "RCP-"
            + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
            + "-"
            + compute_canonical_digest([command.request_id, plan.decision.value, len(plan.members)], length=10)
        )

        if self.before_apply is not None:
            self.before_apply(plan)

        basis: list[VersionBasis] = []
        rolled_summaries: list[dict[str, Any]] = []
        restored_summaries: list[dict[str, Any]] = []
        transitions_appended = 0

        with self._db.transaction(immediate=True) as conn:
            duplicate = conn.execute(
                "SELECT result_json FROM coordination_requests WHERE request_id = ?",
                (command.request_id,),
            ).fetchone()
            if duplicate is not None:
                return json.loads(str(duplicate["result_json"]))

            for member in plan.members:
                scope = member.scope_ref()
                fault = self._load_record(conn, member.fault_epoch_id) if member.fault_epoch_id else None
                target = self._load_record(conn, member.target_epoch_id)
                if target is None:
                    raise RecoveryTargetNotFoundError(
                        f"Planned restore epoch missing: {member.target_epoch_id}"
                    )
                if target.channel != scope.channel or target.brand_scope != scope.brand_scope:
                    raise CrossScopeBoundaryError(
                        f"Planned target {target.epoch_id} owner {ScopeRef(target.channel, target.brand_scope).key} "
                        f"does not match boundary scope {scope.key}",
                        {"requested_scope": scope.key,
                         "epoch_owner_scope": ScopeRef(target.channel, target.brand_scope).key,
                         "epoch_id": target.epoch_id},
                    )
                if fault is not None and (fault.channel != scope.channel or fault.brand_scope != scope.brand_scope):
                    raise CrossScopeBoundaryError(
                        f"Planned fault epoch {fault.epoch_id} owner does not match boundary scope {scope.key}"
                    )

                fault_status_before = fault.status.value if fault is not None else None
                if fault is not None and fault.status.value in LIVE_STATUSES:
                    conn.execute(
                        "UPDATE lexicon_epochs SET status = ?, updated_at = ? WHERE epoch_id = ?",
                        (EpochStatus.ROLLED_BACK.value, now_ts, fault.epoch_id),
                    )
                    self._append_transition(
                        conn,
                        fault,
                        action="ROLLBACK",
                        from_status=fault.status.value,
                        to_status=EpochStatus.ROLLED_BACK.value,
                        reason=f"emergency_recovery:{plan.decision.value}:{command.request_id}:{member.role}",
                        now_ts=now_ts,
                    )
                    transitions_appended += 1
                    rolled_row = conn.execute(
                        "SELECT * FROM lexicon_epochs WHERE epoch_id = ?", (fault.epoch_id,)
                    ).fetchone()
                    rolled_summaries.append(_row_to_epoch(rolled_row).to_summary_dict())

                # Re-check the half-open window guard AFTER flipping the fault member
                # to ROLLED_BACK inside this same transaction.
                start_dt = parse_iso_utc(target.effective_from)
                end_dt = parse_iso_utc(target.effective_to) if target.effective_to else None
                conflicts = self._find_window_conflicts(
                    conn, scope, start_dt, end_dt, exclude_epoch_id=target.epoch_id
                )
                if conflicts:
                    raise RecoveryBoundaryUnresolvedError(
                        f"Restore target {target.epoch_id} window conflicts with live epoch(s)",
                        {"conflicts": conflicts, "reason": "RESTORE_WINDOW_OVERLAP"},
                    )

                target_status_before = target.status.value
                conn.execute(
                    "UPDATE lexicon_epochs SET status = ?, updated_at = ? WHERE epoch_id = ?",
                    (EpochStatus.ACTIVE.value, now_ts, target.epoch_id),
                )
                self._append_transition(
                    conn,
                    target,
                    action="RESTORE",
                    from_status=target_status_before,
                    to_status=EpochStatus.ACTIVE.value,
                    reason=f"emergency_recovery:{plan.decision.value}:{command.request_id}:basis",
                    now_ts=now_ts,
                )
                transitions_appended += 1
                updated_target = _row_to_epoch(
                    conn.execute("SELECT * FROM lexicon_epochs WHERE epoch_id = ?", (target.epoch_id,)).fetchone()
                )
                restored_summaries.append(updated_target.to_summary_dict())

                basis.append(
                    VersionBasis(
                        channel=scope.channel,
                        brand_scope=scope.brand_scope,
                        scope_key=scope.key,
                        role=member.role,
                        selection=member.selection,
                        fault_epoch_id=(fault.epoch_id if fault is not None else None),
                        fault_fingerprint=(fault.epoch_fingerprint if fault is not None else ""),
                        fault_status=fault_status_before,
                        restored_epoch_id=updated_target.epoch_id,
                        restored_fingerprint=updated_target.epoch_fingerprint,
                        restored_effective_from=updated_target.effective_from,
                        restored_status_before=target_status_before,
                        compatibility_note=plan.coherence.get("resolved_by_generic_layer", "")
                        if member.role == BasisRole.SHARED_GENERIC_LAYER.value
                        else "",
                    )
                )

            receipt = RecoveryReceipt(
                receipt_id=receipt_id,
                request_id=command.request_id,
                decision=plan.decision.value,
                boundary_policy=command.policy.value,
                scope=plan.scope,
                version_basis=tuple(basis),
                coherence=plan.coherence,
                rolled_back=tuple(rolled_summaries),
                restored=tuple(restored_summaries),
                transitions_appended=transitions_appended,
                cache_evicted_entries=int(cache_evicted_entries or 0),
                idempotent_replay=False,
                content_fingerprint=content_fingerprint,
                reason=command.reason,
                operator=command.operator,
                created_at=now_ts,
            )
            body = receipt.to_dict()
            conn.execute(
                """
                INSERT INTO coordination_requests (
                    request_id, operation, scope_key, content_fingerprint, status,
                    http_status, result_json, created_at, finished_at
                ) VALUES (?, 'RECOVERY', ?, ?, 'COMPLETED', 200, ?, ?, ?)
                """,
                (
                    command.request_id,
                    command.scope_ref().key,
                    content_fingerprint,
                    json.dumps(body, ensure_ascii=False, sort_keys=True),
                    now_ts,
                    now_ts,
                ),
            )
            conn.execute(
                """
                INSERT INTO recovery_receipts (
                    receipt_id, request_id, decision, boundary_policy, scope_json,
                    version_basis_json, coherence_json, receipt_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt_id,
                    command.request_id,
                    plan.decision.value,
                    command.policy.value,
                    json.dumps(plan.scope.to_dict(), ensure_ascii=False, sort_keys=True),
                    json.dumps([b.to_dict() for b in basis], ensure_ascii=False, sort_keys=True),
                    json.dumps(plan.coherence, ensure_ascii=False, sort_keys=True),
                    json.dumps(body, ensure_ascii=False, sort_keys=True),
                    now_ts,
                ),
            )
        return body
