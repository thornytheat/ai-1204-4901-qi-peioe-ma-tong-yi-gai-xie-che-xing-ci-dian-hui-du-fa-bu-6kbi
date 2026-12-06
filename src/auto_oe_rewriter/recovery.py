"""Compatibility shortcut module for M8 emergency recovery coordination.

The canonical implementation lives in
:mod:`auto_oe_rewriter.emergency_recovery`; this module re-exports its public
facade so callers (and test suites) may import the capability under the shorter
``auto_oe_rewriter.recovery`` path.
"""

from __future__ import annotations

from auto_oe_rewriter.emergency_recovery import (  # noqa: F401
    BoundaryPlan,
    BoundaryPolicy,
    CrossScopeBoundaryError,
    EmergencyRecoveryService,
    GenericAliasGapError,
    IdempotencyConflictError,
    RecoveryCommand,
    RecoveryDecision,
    RecoveryReceipt,
    RecoveryScope,
    ScopeContentionError,
    ScopeRef,
    VersionBasis,
    adjudicate_recovery_boundary,
    create_emergency_recovery_service,
)

__all__ = [
    "EmergencyRecoveryService",
    "BoundaryPlan",
    "BoundaryPolicy",
    "CrossScopeBoundaryError",
    "GenericAliasGapError",
    "IdempotencyConflictError",
    "RecoveryCommand",
    "RecoveryDecision",
    "RecoveryReceipt",
    "RecoveryScope",
    "ScopeContentionError",
    "ScopeRef",
    "VersionBasis",
    "adjudicate_recovery_boundary",
    "create_emergency_recovery_service",
]
