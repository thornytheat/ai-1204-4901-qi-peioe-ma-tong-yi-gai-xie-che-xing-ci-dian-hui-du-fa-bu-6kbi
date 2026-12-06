"""Compatibility alias module for the M8 recovery coordination entry."""

from __future__ import annotations

from auto_oe_rewriter.emergency_recovery import (  # noqa: F401
    EmergencyRecoveryService as RecoveryCoordinator,
    RecoveryEngine,
    ScopeLockManager,
    create_emergency_recovery_service,
)

__all__ = ["RecoveryCoordinator", "RecoveryEngine", "ScopeLockManager", "create_emergency_recovery_service"]
