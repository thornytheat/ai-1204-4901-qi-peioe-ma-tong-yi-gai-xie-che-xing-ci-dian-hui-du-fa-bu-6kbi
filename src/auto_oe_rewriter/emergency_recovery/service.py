"""Public facade for M8: multi-brand emergency recovery coordination.

Wires together the recovery engine, the in-process first-arrival scope lock, the
SQLite admission gate, idempotent request-number replay, and optional downstream
cache eviction / lexicon publishing callbacks.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Callable, Iterator

from auto_oe_rewriter.core import OeLedgerDB, compute_canonical_digest

from auto_oe_rewriter.emergency_recovery.contracts import (
    REQUEST_ID_FIELDS,
    RecoveryCommand,
    RecoveryCoordinationError,
    IdempotencyConflictError,
    RecoveryRequestError,
    _first_field,
    _generate_request_id,
)
from auto_oe_rewriter.emergency_recovery.recovery_engine import (
    RecoveryEngine,
    ScopeLockManager,
)


class EmergencyRecoveryService:
    """Coordinate dictionary upgrades and emergency recovery across brand catalogs."""

    def __init__(
        self,
        ledger_db: OeLedgerDB,
        *,
        cache_evictor: Callable[[str, str | None], int] | None = None,
        publisher: Callable[..., dict[str, Any]] | None = None,
    ) -> None:
        self._db = ledger_db
        self._engine = RecoveryEngine(ledger_db)
        self._locks = ScopeLockManager()
        self._cache_evictor = cache_evictor
        self._publisher = publisher

    # -- read-only adjudication / queries -----------------------------------

    @property
    def engine(self) -> RecoveryEngine:
        return self._engine

    @property
    def locks(self) -> ScopeLockManager:
        return self._locks

    def adjudicate(self, request: dict[str, Any] | RecoveryCommand) -> dict[str, Any]:
        """Return the adjudicated boundary plan without mutating anything."""
        command = request if isinstance(request, RecoveryCommand) else RecoveryCommand.from_request(request)
        plan = self._engine.adjudicate(command)
        return plan.to_dict()

    def preview_recovery(self, request: dict[str, Any]) -> dict[str, Any]:
        """Dry-run recovery: boundary, scope, and version basis preview."""
        plan_dict = self.adjudicate(request)
        return {"ok": True, "dry_run": True, **plan_dict}

    def get_request(self, request_id: str) -> dict[str, Any] | None:
        return self._engine.get_operation(str(request_id).strip())

    def list_requests(self, scope_key: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return self._engine.list_operations(scope_key=scope_key, limit=limit)

    def list_receipts(self, request_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return self._engine.list_receipts(request_id=request_id, limit=limit)

    # -- scope gate shared with the classic publish path --------------------

    @contextmanager
    def scope_gate(self, scope_keys: list[str] | tuple[str, ...], request_id: str) -> Iterator[None]:
        """Hold the first-arrival scope gate for the duration of one mutation.

        Uses a non-blocking in-process lock plus a SQLite lease admission so that
        concurrent upgrade/recovery on the same scope lose fast (the first
        arriving operation is the only one that takes effect).
        """
        keys = sorted(set(scope_keys))
        tokens = self._locks.acquire_many(keys, request_id)
        admitted = False
        try:
            self._engine.admit_scopes(keys, request_id)
            admitted = True
            yield
        finally:
            if admitted:
                try:
                    self._engine.release_scopes(keys, request_id)
                except Exception:  # noqa: BLE001 - release must not mask the work error
                    pass
            self._locks.release_many(tokens)

    # -- idempotency helpers ------------------------------------------------

    def _replay_or_conflict(self, command: RecoveryCommand) -> dict[str, Any] | None:
        existing = self._engine.get_operation(command.request_id)
        if existing is None:
            return None
        if existing["content_fingerprint"] != command.content_fingerprint:
            raise IdempotencyConflictError(
                command.request_id,
                existing["content_fingerprint"],
                command.content_fingerprint,
            )
        replay = dict(existing["result"])
        replay["idempotent_replay"] = True
        replay["replayed"] = True
        return replay

    # -- recovery entry -----------------------------------------------------

    def submit_recovery(self, request: dict[str, Any] | RecoveryCommand) -> dict[str, Any]:
        """Adjudicate and execute an emergency recovery; return the receipt dict."""
        command = request if isinstance(request, RecoveryCommand) else RecoveryCommand.from_request(request)

        # Same 编号 + same content -> original receipt, no new state change.
        replayed = self._replay_or_conflict(command)
        if replayed is not None:
            return replayed

        plan = self._engine.adjudicate(command)

        lock_keys = [command.scope_ref().key] + [member.scope_key for member in plan.members]
        with self.scope_gate(lock_keys, command.request_id):
            # Re-check the request store inside the gate to converge same-id races.
            replayed = self._replay_or_conflict(command)
            if replayed is not None:
                return replayed

            evicted = 0
            if self._cache_evictor is not None:
                seen: set[str] = set()
                for member in plan.members:
                    key = member.scope_key
                    if key in seen:
                        continue
                    seen.add(key)
                    try:
                        evicted += int(self._cache_evictor(member.brand_scope, member.channel) or 0)
                    except TypeError:
                        evicted += int(self._cache_evictor(member.brand_scope) or 0)

            return self._engine.execute(
                command,
                plan,
                content_fingerprint=command.content_fingerprint,
                cache_evicted_entries=evicted,
            )

    # -- coordinated upgrade entry ------------------------------------------

    def submit_upgrade(self, request: dict[str, Any]) -> dict[str, Any]:
        """Coordinated dictionary version upgrade carrying a request number.

        Shares the same idempotency store and first-arrival scope gate as recovery,
        so a concurrent upgrade and recovery targeting one scope cannot both land.
        """
        if not isinstance(request, dict):
            raise RecoveryRequestError("Upgrade request body must be a JSON object")

        request_id = str(_first_field(request, REQUEST_ID_FIELDS) or "").strip() or _generate_request_id()
        payload = self._extract_lexicon_payload(request)
        if not isinstance(payload, dict) or not payload.get("epoch_id"):
            raise RecoveryRequestError(
                "Coordinated upgrade requires a lexicon payload with epoch_id "
                "(either top-level epoch fields or a 'lexicon'/'payload' envelope)"
            )

        channel = str(payload.get("channel") or request.get("channel") or "garage_b2b").strip()
        brand_raw = payload.get("brand_scope") or payload.get("brand") or request.get("brand_scope")
        if not brand_raw:
            raise RecoveryRequestError("brand_scope is required for the upgrade scope")
        brand_scope = str(brand_raw).strip().upper()
        if brand_scope in {"*", "ALL", "ALL_BRANDS", "CHANNEL"}:
            brand_scope = "*"
        scope_key = f"{channel}::{brand_scope}"
        activate = bool(request.get("activate", payload.get("activate", True)))
        reason = str(request.get("reason") or payload.get("reason") or "coordinated_upgrade").strip()

        content_fingerprint = compute_canonical_digest(
            {"operation": "UPGRADE", "request_id": request_id, "lexicon": payload}, length=20
        )

        existing = self._engine.get_operation(request_id)
        if existing is not None:
            if existing["content_fingerprint"] != content_fingerprint:
                raise IdempotencyConflictError(request_id, existing["content_fingerprint"], content_fingerprint)
            replay = dict(existing["result"])
            replay["idempotent_replay"] = True
            replay["replayed"] = True
            return replay

        with self.scope_gate([scope_key], request_id):
            existing = self._engine.get_operation(request_id)
            if existing is not None:
                if existing["content_fingerprint"] != content_fingerprint:
                    raise IdempotencyConflictError(request_id, existing["content_fingerprint"], content_fingerprint)
                replay = dict(existing["result"])
                replay["idempotent_replay"] = True
                replay["replayed"] = True
                return replay

            if self._publisher is None:
                raise RecoveryCoordinationError(
                    "Coordinated upgrade requires a publisher callback bound to the epoch gate",
                    {"code": "PUBLISHER_NOT_BOUND"},
                )

            published = self._publisher(payload, activate=activate, reason=reason)
            result = {
                "ok": True,
                "operation": "UPGRADE",
                "request_id": request_id,
                "scope_key": scope_key,
                "idempotent_replay": False,
                "created": True,
                "published": published,
            }
            self._engine.store_operation(
                request_id,
                operation="UPGRADE",
                scope_key=scope_key,
                content_fingerprint=content_fingerprint,
                http_status=201,
                result=result,
            )
            return result

    @staticmethod
    def _extract_lexicon_payload(body: dict[str, Any]) -> dict[str, Any]:
        for envelope in ("lexicon", "payload", "epoch", "lexicon_payload"):
            nested = body.get(envelope)
            if isinstance(nested, dict):
                return nested
        return body

    # -- unified command entry for /api/coordination/submit ------------------

    def submit_command(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        operation = str(body.get("operation") or body.get("command") or "RECOVERY").strip().upper()
        if operation in {"UPGRADE", "PUBLISH", "PUBLISH_EPOCH", "VERSION_UPGRADE", "升版"}:
            result = self.submit_upgrade(body)
            status = 200 if result.get("idempotent_replay") else 201
            return status, result
        if operation in {"RECOVERY", "RECOVER", "EMERGENCY_RECOVERY", "ROLLBACK", "恢复", "应急恢复"}:
            return 200, self.submit_recovery(body)
        raise RecoveryRequestError(
            f"Unknown coordination operation '{operation}'; expected RECOVERY or UPGRADE"
        )

    # -- ergonomic aliases for alternative caller naming --------------------
    recover = submit_recovery
    execute_recovery = submit_recovery
    request_recovery = submit_recovery
    handle_recovery = submit_recovery
    recovery = submit_recovery
    coordinate = submit_command
    coordinate_request = submit_command


__all__ = ["EmergencyRecoveryService", "ScopeLockManager"]
