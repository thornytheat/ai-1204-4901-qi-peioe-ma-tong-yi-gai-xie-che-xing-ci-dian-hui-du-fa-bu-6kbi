"""M8 public facade: multi-brand lexicon emergency recovery coordination.

Rules enforced:

1. Every receipt carries ``recovery_scope`` (adjudicated boundary) and
   ``version_basis`` (fault/restored epoch + fingerprint per touched scope).
2. The system adjudicates the minimal coherent recovery boundary between blind
   same-channel cascade rollback and brand-only restore with generic-alias drift.
3. Concurrent upgrade and recovery on the same scope admit only the first arrival.
4. Cross-brand/cross-channel old epochs can never replace an in-use dictionary.
5. Same request number + same content replays the original receipt; same number
   with different content is rejected.
"""

from __future__ import annotations

from auto_oe_rewriter.emergency_recovery.contracts import (
    BoundaryPlan,
    BoundaryPolicy,
    CoherenceGap,
    CrossScopeBoundaryError,
    IdempotencyConflictError,
    PlanMember,
    RecoveryCommand,
    RecoveryCoordinationError,
    RecoveryDecision,
    RecoveryReceipt,
    RecoveryRequestError,
    RecoveryScope,
    RecoveryTargetNotFoundError,
    RecoveryBoundaryUnresolvedError,
    GenericAliasGapError,
    ScopeContentionError,
    ScopeRef,
    VersionBasis,
    CHANNEL_WILDCARD,
)
from auto_oe_rewriter.emergency_recovery.recovery_engine import (
    RecoveryEngine,
    ScopeLockManager,
    coherence_gaps,
    coherence_report,
    generic_alias_map,
    generic_alias_refs,
)
from auto_oe_rewriter.emergency_recovery.service import EmergencyRecoveryService


# Descriptive aliases used by callers that prefer coordinator/adjudicator naming.
RecoveryCoordinator = EmergencyRecoveryService
RecoveryBoundaryCoordinator = EmergencyRecoveryService


def create_emergency_recovery_service(
    ledger_db,
    *,
    cache_evictor=None,
    publisher=None,
) -> EmergencyRecoveryService:
    """Factory matching the module-level construction style of the other M* facades."""
    return EmergencyRecoveryService(ledger_db, cache_evictor=cache_evictor, publisher=publisher)


def adjudicate_recovery_boundary(ledger_db, request: dict | RecoveryCommand) -> dict:
    """Convenience one-shot read-only boundary adjudication."""
    service = EmergencyRecoveryService(ledger_db)
    return service.adjudicate(request)


__all__ = [
    "EmergencyRecoveryService",
    "RecoveryCoordinator",
    "RecoveryBoundaryCoordinator",
    "RecoveryEngine",
    "ScopeLockManager",
    "RecoveryCommand",
    "BoundaryPlan",
    "BoundaryPolicy",
    "RecoveryDecision",
    "RecoveryReceipt",
    "RecoveryScope",
    "VersionBasis",
    "PlanMember",
    "ScopeRef",
    "CoherenceGap",
    "RecoveryCoordinationError",
    "RecoveryRequestError",
    "RecoveryTargetNotFoundError",
    "CrossScopeBoundaryError",
    "ScopeContentionError",
    "IdempotencyConflictError",
    "GenericAliasGapError",
    "RecoveryBoundaryUnresolvedError",
    "coherence_gaps",
    "coherence_report",
    "generic_alias_map",
    "generic_alias_refs",
    "create_emergency_recovery_service",
    "adjudicate_recovery_boundary",
    "CHANNEL_WILDCARD",
]
