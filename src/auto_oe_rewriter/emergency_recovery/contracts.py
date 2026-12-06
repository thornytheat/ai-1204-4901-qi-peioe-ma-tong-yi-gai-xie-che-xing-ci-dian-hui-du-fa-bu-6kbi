"""Typed contracts for M8: multi-brand lexicon emergency recovery coordination.

The coordination entry sits between dictionary version upgrades (M3 publishes)
and emergency recovery across a channel's brand catalogs. Every receipt carries
an explicit ``recovery_scope`` (the adjudicated blast boundary) and
``version_basis`` (the exact fault -> restored epoch/fingerprint pairs that
justify the boundary).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from auto_oe_rewriter.core import compute_canonical_digest


DEFAULT_CHANNEL = "garage_b2b"
CHANNEL_WILDCARD = "*"

#: Values accepted on the wire for a channel-wide ("同渠道全系") scope.
CHANNEL_WILDCARD_ALIASES = {
    "*",
    "ALL",
    "ALL_BRANDS",
    "ALLBRANDS",
    "CHANNEL",
    "CHANNEL_ALL",
    "CHANNEL_WIDE",
    "WHOLE_CHANNEL",
    "FULL_CHANNEL",
    "全系",
    "全品牌",
    "全渠道",
    "同渠道全系",
}

#: Client request-number field aliases (the 编号 used by the idempotency rule).
REQUEST_ID_FIELDS = (
    "request_id",
    "recovery_request_id",
    "command_id",
    "idempotency_key",
    "idempotencyKey",
    "req_id",
    "biz_request_id",
    "biz_id",
    "serial_no",
    "receipt_request_id",
    "请求编号",
    "编号",
)

BRAND_FIELDS = ("brand_scope", "brand", "fault_brand", "brand_name", "厂牌")
CHANNEL_FIELDS = ("channel", "channel_code", "渠道")
FAULT_EPOCH_FIELDS = (
    "fault_epoch_id",
    "faulty_epoch_id",
    "anomaly_epoch_id",
    "bad_epoch_id",
    "fault_version_id",
)
RESTORE_EPOCH_FIELDS = (
    "restore_epoch_id",
    "target_epoch_id",
    "recovery_epoch_id",
    "basis_epoch_id",
    "previous_epoch_id",
    "rollback_epoch_id",
)
POLICY_FIELDS = ("scope_policy", "boundary_policy", "recovery_policy", "policy", "边界策略")


class RecoveryDecision(str, Enum):
    """Adjudicated recovery boundary decision."""

    BRAND_ONLY = "BRAND_ONLY_RECOVERY"
    GENERIC_LAYER_EXPANDED = "GENERIC_LAYER_EXPANDED_RECOVERY"
    CHANNEL_CLOSURE = "CHANNEL_CLOSURE_RECOVERY"
    CHANNEL_FULL = "CHANNEL_FULL_RECOVERY"
    NOOP = "NO_RECOVERY_NEEDED"


class BoundaryPolicy(str, Enum):
    """Caller-declared boundary policy; ``adaptive`` lets the system adjudicate."""

    ADAPTIVE = "adaptive"
    BRAND_ONLY = "brand_only"
    CHANNEL_FULL = "channel_full"


class ScopeLevel(str, Enum):
    BRAND = "BRAND"
    GENERIC_LAYER = "GENERIC_LAYER"
    CHANNEL = "CHANNEL"


class BasisRole(str, Enum):
    PRIMARY_FAULT = "PRIMARY_FAULT"
    SHARED_GENERIC_LAYER = "SHARED_GENERIC_LAYER"
    COUPLED_BRAND = "COUPLED_BRAND"
    CHANNEL_MEMBER = "CHANNEL_MEMBER"


class SelectionRule(str, Enum):
    EXPLICIT_REQUEST = "EXPLICIT_REQUEST"
    LATEST_PREDECESSOR = "LATEST_PREDECESSOR"
    CLOSURE_COMPATIBLE = "CLOSURE_COMPATIBLE"


# ---------------------------------------------------------------------------
# Error types (each maps to a stable HTTP status / machine-readable code)
# ---------------------------------------------------------------------------


class RecoveryCoordinationError(Exception):
    """Base class for M8 coordination failures."""

    code = "RECOVERY_COORDINATION_ERROR"
    http_status = 400

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.details: dict[str, Any] = details or {}

    def to_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "ok": False,
            "error": self.code,
            "code": self.code,
            "message": str(self),
        }
        body.update(self.details)
        return body


class RecoveryRequestError(RecoveryCoordinationError):
    code = "INVALID_RECOVERY_REQUEST"
    http_status = 400


class RecoveryTargetNotFoundError(RecoveryCoordinationError):
    code = "RECOVERY_TARGET_NOT_FOUND"
    http_status = 404


class CrossScopeBoundaryError(RecoveryCoordinationError):
    """A cross-brand/cross-channel old version must not replace the in-use dictionary."""

    code = "CROSS_BRAND_VERSION_BOUNDARY"
    http_status = 409


class ScopeContentionError(RecoveryCoordinationError):
    """Concurrent upgrade/recovery on the same scope: only the first arrival wins."""

    code = "SCOPE_OPERATION_CONFLICT"
    http_status = 409

    def __init__(self, scope_key: str, winner_request_id: str | None, message: str | None = None) -> None:
        self.scope_key = scope_key
        self.winner_request_id = winner_request_id
        super().__init__(
            message or f"Scope {scope_key} already has an in-flight coordinated operation "
            f"(winner={winner_request_id}); first-arriving operation takes effect",
            {"scope_key": scope_key, "winner_request_id": winner_request_id},
        )


class IdempotencyConflictError(RecoveryCoordinationError):
    """Same request number reused with different content: reject."""

    code = "IDEMPOTENCY_CONTENT_MISMATCH"
    http_status = 409

    def __init__(self, request_id: str, stored_fingerprint: str, incoming_fingerprint: str) -> None:
        super().__init__(
            f"Request number {request_id} was already used with different content",
            {
                "request_id": request_id,
                "stored_content_fingerprint": stored_fingerprint,
                "incoming_content_fingerprint": incoming_fingerprint,
            },
        )


class GenericAliasGapError(RecoveryCoordinationError):
    """Brand-only restore would leave a generic-alias coherence gap."""

    code = "GENERIC_ALIAS_GAP"
    http_status = 409

    def __init__(self, gaps: list[dict[str, Any]], recommended_boundary: dict[str, Any] | None = None) -> None:
        super().__init__(
            "Brand-only recovery would create generic-alias drift; an expanded boundary is required",
            {"gaps": gaps, "recommended_boundary": recommended_boundary},
        )


class RecoveryBoundaryUnresolvedError(RecoveryCoordinationError):
    """The coherence closure cannot be built (missing fallback/incompatible basis)."""

    code = "RECOVERY_BOUNDARY_UNRESOLVED"
    http_status = 409


# ---------------------------------------------------------------------------
# Value objects
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ScopeRef:
    """Normalized catalog scope: a channel plus a brand (``*`` = channel-wide)."""

    channel: str
    brand_scope: str

    @property
    def key(self) -> str:
        return f"{self.channel.strip()}::{self.brand_scope.strip().upper()}"

    @property
    def is_channel_wide(self) -> bool:
        return self.brand_scope == CHANNEL_WILDCARD

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "brand_scope": self.brand_scope,
            "scope_key": self.key,
            "level": ScopeLevel.CHANNEL.value if self.is_channel_wide else ScopeLevel.BRAND.value,
        }


def normalize_channel(raw: Any) -> str:
    channel = str(raw or DEFAULT_CHANNEL).strip()
    if not channel:
        channel = DEFAULT_CHANNEL
    return channel


def normalize_brand(raw: Any) -> str:
    brand = str(raw or "").strip()
    if not brand:
        raise RecoveryRequestError("brand_scope is required (use '*' for the whole channel)")
    if brand.upper() in CHANNEL_WILDCARD_ALIASES or brand in CHANNEL_WILDCARD_ALIASES:
        return CHANNEL_WILDCARD
    return brand.upper()


def _first_field(body: dict[str, Any], fields: tuple[str, ...]) -> Any:
    for name in fields:
        if name in body and body[name] is not None and str(body[name]).strip() != "":
            return body[name]
    return None


def _generate_request_id() -> str:
    from datetime import datetime, timezone

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    return f"REC-{stamp}-{compute_canonical_digest({'nonce': stamp}, length=6)}"


@dataclass(frozen=True)
class RecoveryCommand:
    """Normalized emergency-recovery request (the command carried by one 编号)."""

    request_id: str
    channel: str
    brand_scope: str
    fault_epoch_id: str | None
    restore_epoch_id: str | None
    policy: BoundaryPolicy
    as_of: str | None
    reason: str
    operator: str
    scope_level: str | None
    content_fingerprint: str
    raw: dict[str, Any] = field(default_factory=dict, compare=False)

    @classmethod
    def from_request(cls, body: dict[str, Any]) -> "RecoveryCommand":
        if not isinstance(body, dict):
            raise RecoveryRequestError("Request body must be a JSON object")
        request_id = str(_first_field(body, REQUEST_ID_FIELDS) or "").strip() or _generate_request_id()
        channel = normalize_channel(_first_field(body, CHANNEL_FIELDS))
        brand_raw = _first_field(body, BRAND_FIELDS)
        brand_scope = normalize_brand(brand_raw if brand_raw is not None else body.get("brand_scope"))

        policy_raw = str(_first_field(body, POLICY_FIELDS) or BoundaryPolicy.ADAPTIVE.value).strip().lower()
        try:
            policy = BoundaryPolicy(policy_raw)
        except ValueError as exc:
            raise RecoveryRequestError(
                f"Unknown boundary policy '{policy_raw}'; expected one of adaptive/brand_only/channel_full"
            ) from exc

        scope_level = body.get("scope_level")
        if scope_level is not None:
            scope_level = str(scope_level).strip().lower()
            if scope_level not in {"brand", "generic_layer", "channel"}:
                raise RecoveryRequestError(f"Unknown scope_level '{scope_level}'")

        as_of = body.get("as_of")
        reason = str(body.get("reason") or body.get("fault_reason") or "emergency_recovery").strip()
        operator = str(body.get("operator") or body.get("operator_id") or body.get("actor") or "emergency_entry").strip()

        command = cls(
            request_id=request_id,
            channel=channel,
            brand_scope=brand_scope,
            fault_epoch_id=(str(_first_field(body, FAULT_EPOCH_FIELDS)).strip()
                            if _first_field(body, FAULT_EPOCH_FIELDS) else None),
            restore_epoch_id=(str(_first_field(body, RESTORE_EPOCH_FIELDS)).strip()
                              if _first_field(body, RESTORE_EPOCH_FIELDS) else None),
            policy=policy,
            as_of=(str(as_of).strip() if as_of else None),
            reason=reason,
            operator=operator,
            scope_level=scope_level,
            content_fingerprint="",
            raw=dict(body),
        )
        object.__setattr__(command, "content_fingerprint", command.compute_content_fingerprint())
        return command

    def scope_ref(self) -> ScopeRef:
        return ScopeRef(self.channel, self.brand_scope)

    def content_dict(self) -> dict[str, Any]:
        """Canonical, order-independent content covered by the idempotency hash."""
        return {
            "request_id": self.request_id,
            "channel": self.channel,
            "brand_scope": self.brand_scope,
            "fault_epoch_id": self.fault_epoch_id,
            "restore_epoch_id": self.restore_epoch_id,
            "scope_policy": self.policy.value,
            "scope_level": self.scope_level,
            "as_of": self.as_of,
            "reason": self.reason,
            "operator": self.operator,
        }

    def compute_content_fingerprint(self) -> str:
        return compute_canonical_digest(self.content_dict(), length=20)


@dataclass(frozen=True)
class CoherenceGap:
    """One generic-alias mismatch between a brand recovery basis and the live generic layer."""

    kind: str
    alias_key: str
    expected_canonical_oe: str | None
    active_canonical_oe: str | None
    generic_epoch_id: str | None
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "alias_key": self.alias_key,
            "expected_canonical_oe": self.expected_canonical_oe,
            "active_canonical_oe": self.active_canonical_oe,
            "generic_epoch_id": self.generic_epoch_id,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class PlanMember:
    """One scope that the adjudicated recovery boundary will touch."""

    channel: str
    brand_scope: str
    role: str
    fault_epoch_id: str | None
    target_epoch_id: str
    selection: str

    def scope_ref(self) -> ScopeRef:
        return ScopeRef(self.channel, self.brand_scope)

    @property
    def scope_key(self) -> str:
        return self.scope_ref().key

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "brand_scope": self.brand_scope,
            "scope_key": self.scope_key,
            "role": self.role,
            "fault_epoch_id": self.fault_epoch_id,
            "target_epoch_id": self.target_epoch_id,
            "selection": self.selection,
        }


@dataclass(frozen=True)
class RecoveryScope:
    """The adjudicated recovery boundary reported back in every receipt."""

    channel: str
    requested_brand_scope: str
    level: str
    scope_keys: tuple[str, ...]
    brand_scopes: tuple[str, ...]
    layers: tuple[str, ...]
    touched_scopes: tuple[dict[str, Any], ...]
    expansion: str
    rationale: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "requested_brand_scope": self.requested_brand_scope,
            "level": self.level,
            "scope_keys": list(self.scope_keys),
            "brand_scopes": list(self.brand_scopes),
            "layers": list(self.layers),
            "touched_scopes": list(self.touched_scopes),
            "expansion": self.expansion,
            "rationale": list(self.rationale),
        }


@dataclass(frozen=True)
class VersionBasis:
    """Exact version evidence for one touched scope (the 版本依据)."""

    channel: str
    brand_scope: str
    scope_key: str
    role: str
    selection: str
    fault_epoch_id: str | None
    fault_fingerprint: str
    fault_status: str | None
    restored_epoch_id: str
    restored_fingerprint: str
    restored_effective_from: str
    restored_status_before: str
    compatibility_note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "brand_scope": self.brand_scope,
            "scope_key": self.scope_key,
            "role": self.role,
            "selection": self.selection,
            "fault": {
                "epoch_id": self.fault_epoch_id,
                "epoch_fingerprint": self.fault_fingerprint,
                "status_before": self.fault_status,
            },
            "restored": {
                "epoch_id": self.restored_epoch_id,
                "epoch_fingerprint": self.restored_fingerprint,
                "effective_from": self.restored_effective_from,
                "status_before": self.restored_status_before,
            },
            "compatibility_note": self.compatibility_note,
        }


@dataclass(frozen=True)
class BoundaryPlan:
    """Read-only adjudication result; ``execute`` applies it atomically."""

    decision: RecoveryDecision
    policy: BoundaryPolicy
    command: RecoveryCommand
    scope: RecoveryScope
    members: tuple[PlanMember, ...]
    coherence: dict[str, Any]
    gaps: tuple[CoherenceGap, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision": self.decision.value,
            "boundary_policy": self.policy.value,
            "recovery_scope": self.scope.to_dict(),
            "members": [m.to_dict() for m in self.members],
            "coherence": self.coherence,
            "gaps": [g.to_dict() for g in self.gaps],
        }


@dataclass(frozen=True)
class RecoveryReceipt:
    """The emergency-recovery receipt: scope + version basis + audit trail."""

    receipt_id: str
    request_id: str
    decision: str
    boundary_policy: str
    scope: RecoveryScope
    version_basis: tuple[VersionBasis, ...]
    coherence: dict[str, Any]
    rolled_back: tuple[dict[str, Any], ...]
    restored: tuple[dict[str, Any], ...]
    transitions_appended: int
    cache_evicted_entries: int
    idempotent_replay: bool
    content_fingerprint: str
    reason: str
    operator: str
    created_at: str
    status: str = "COMPLETED"

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "receipt_id": self.receipt_id,
            "recovery_id": self.receipt_id,
            "request_id": self.request_id,
            "decision": self.decision,
            "boundary_policy": self.boundary_policy,
            "recovery_scope": self.scope.to_dict(),
            "version_basis": [b.to_dict() for b in self.version_basis],
            "coherence": self.coherence,
            "rolled_back": list(self.rolled_back),
            "restored": list(self.restored),
            "transitions_appended": self.transitions_appended,
            "cache_evicted_entries": self.cache_evicted_entries,
            "idempotent_replay": self.idempotent_replay,
            "content_fingerprint": self.content_fingerprint,
            "reason": self.reason,
            "operator": self.operator,
            "created_at": self.created_at,
        }
