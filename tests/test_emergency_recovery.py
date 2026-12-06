"""Unit + HTTP tests for M8: multi-brand emergency recovery coordination.

Covers the five adjudicated rules from the task contract:
  1. Receipts always carry recovery_scope and version_basis.
  2. The system adjudicates the minimal coherent boundary (brand-only vs generic
     alias closure vs channel full cascade).
  3. Concurrent upgrade and recovery on the same scope admit only the first arrival.
  4. Cross-brand/cross-channel old epochs never replace the in-use dictionary.
  5. Same request number + same content replays the original receipt; same number
     with different content is rejected.
"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest

from auto_oe_rewriter.api import OeRewriterApp
from auto_oe_rewriter.core import LedgerConfig, OeLedgerDB
from auto_oe_rewriter.dict_epoch_gate import DictEpochGateService
from auto_oe_rewriter.emergency_recovery import (
    CrossScopeBoundaryError,
    EmergencyRecoveryService,
    GenericAliasGapError,
    IdempotencyConflictError,
    ScopeContentionError,
)
from auto_oe_rewriter.cli import run_recovery_scenario


CHANNEL = "garage_b2b"
AS_OF = "2026-12-01T00:00:00Z"


def epoch(
    epoch_id: str,
    brand: str,
    start: str,
    end: str | None,
    *,
    rollout: int = 100,
    generic_aliases=(),
    generic_refs=(),
    oe_code: str = "06J115403Q",
) -> dict:
    return {
        "epoch_id": epoch_id,
        "brand_scope": brand,
        "channel": CHANNEL,
        "effective_from": start,
        "effective_to": end,
        "rollout_percent": rollout,
        "description": f"test epoch {epoch_id}",
        "oe_nodes": [
            {"oe_code": oe_code, "tier": "OEM_CURRENT", "revision_date": "2026-01-01",
             "part_category": "OIL_FILTER"}
        ],
        "alias_edges": [],
        "fitment_rules": [],
        "generic_aliases": list(generic_aliases),
        "generic_alias_refs": list(generic_refs),
    }


GEN_OLD = [{"alias_key": "GEN-OIL", "alias_text": "机油滤芯", "canonical_oe": "06J115403Q", "version": 1}]
GEN_NEW = [{"alias_key": "GEN-OIL", "alias_text": "机油滤芯", "canonical_oe": "06J115403T", "version": 2}]
REF_OLD = [{"alias_key": "GEN-OIL", "canonical_oe": "06J115403Q"}]
REF_NEW = [{"alias_key": "GEN-OIL", "canonical_oe": "06J115403T"}]


class TestEmergencyRecoveryCoordination(unittest.TestCase):
    """Service-level rule tests against a file-backed SQLite WAL ledger."""

    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="test_recovery_m8_")
        self.db_path = Path(self._tmpdir.name) / "recovery.sqlite3"
        self.db = OeLedgerDB(LedgerConfig(db_path=str(self.db_path)))
        self.gate = DictEpochGateService(self.db)

        def _publisher(payload: dict, *, activate: bool = True, reason: str = "test_upgrade") -> dict:
            record = self.gate.publish_from_dict(payload, activate=activate, reason=reason)
            return {"epoch": record.to_summary_dict(), "cache_evicted_entries": 0}

        self.service = EmergencyRecoveryService(
            self.db,
            cache_evictor=lambda brand, channel=None: 0,
            publisher=_publisher,
        )

    def tearDown(self) -> None:
        self.db.close()
        self._tmpdir.cleanup()

    def _publish(self, payload: dict) -> dict:
        return self.gate.publish_from_dict(payload).to_summary_dict()

    def _seed_stable_world(self) -> None:
        """Generic layer coherent with VAG's predecessor; BMW/TOYOTA healthy."""
        self._publish(epoch("GEN-STABLE-V1", "*", "2026-01-01T00:00:00Z", "2027-03-01T00:00:00Z",
                            generic_aliases=GEN_OLD))
        self._publish(epoch("VAG-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-09-01T00:00:00Z",
                            generic_refs=REF_OLD))
        self._publish(epoch("VAG-BAD", "VAG", "2026-09-01T00:00:00Z", "2027-03-01T00:00:00Z",
                            generic_refs=[{"alias_key": "GEN-OIL", "canonical_oe": "06J115403X"}],
                            oe_code="06J115403X"))
        self._publish(epoch("BMW-CUR", "BMW", "2026-09-01T00:00:00Z", "2027-03-01T00:00:00Z"))
        self._publish(epoch("TOYOTA-CUR", "TOYOTA", "2026-01-01T00:00:00Z", "2027-03-01T00:00:00Z",
                            oe_code="90915YZZN1"))

    def _seed_closure_world(self) -> None:
        """Generic layer drifted; VAG basis old, BMW current binds new generic."""
        self._publish(epoch("GEN-DRIFT-V1", "*", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z",
                            generic_aliases=GEN_OLD))
        self._publish(epoch("GEN-DRIFT-V2", "*", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                            generic_aliases=GEN_NEW, oe_code="06J115403T"))
        self._publish(epoch("VAG-DRIFT-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z",
                            generic_refs=REF_OLD))
        self._publish(epoch("VAG-DRIFT-BAD", "VAG", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                            oe_code="06J115403X"))
        self._publish(epoch("BMW-DRIFT-BASE", "BMW", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z",
                            generic_refs=REF_OLD))
        self._publish(epoch("BMW-DRIFT-CUR", "BMW", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                            generic_refs=REF_NEW, oe_code="34116889570"))
        self._publish(epoch("TOYOTA-DRIFT-CUR", "TOYOTA", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                            oe_code="90915YZZN1"))

    def _recovery_request(self, request_id: str, brand: str = "VAG", **overrides) -> dict:
        body = {
            "request_id": request_id,
            "channel": CHANNEL,
            "brand_scope": brand,
            "as_of": AS_OF,
            "scope_policy": "adaptive",
            "reason": "unit_test_recovery",
        }
        body.update(overrides)
        return body

    # -- Rule 1: receipt scope + version basis ------------------------------

    def test_receipt_gives_recovery_scope_and_version_basis(self) -> None:
        self._seed_stable_world()
        receipt = self.service.submit_recovery(self._recovery_request("RCPT-1"))

        self.assertEqual(receipt["status"], "COMPLETED")
        self.assertEqual(receipt["decision"], "BRAND_ONLY_RECOVERY")
        scope = receipt["recovery_scope"]
        self.assertEqual(scope["channel"], CHANNEL)
        self.assertEqual(scope["requested_brand_scope"], "VAG")
        self.assertEqual(scope["brand_scopes"], ["VAG"])
        self.assertIn("brand_lexicon", scope["layers"])
        self.assertEqual([t["scope_key"] for t in scope["touched_scopes"]], [f"{CHANNEL}::VAG"])

        basis = receipt["version_basis"]
        self.assertEqual(len(basis), 1)
        item = basis[0]
        self.assertEqual(item["brand_scope"], "VAG")
        self.assertEqual(item["role"], "PRIMARY_FAULT")
        self.assertEqual(item["fault"]["epoch_id"], "VAG-BAD")
        self.assertEqual(item["restored"]["epoch_id"], "VAG-BASE")
        bad_fp = self.gate.list_epochs(brand_scope="VAG") and next(
            e["epoch_fingerprint"] for e in self.gate.list_epochs(brand_scope="VAG") if e["epoch_id"] == "VAG-BAD"
        )
        base_fp = next(
            e["epoch_fingerprint"] for e in self.gate.list_epochs(brand_scope="VAG") if e["epoch_id"] == "VAG-BASE"
        )
        self.assertEqual(item["fault"]["epoch_fingerprint"], bad_fp)
        self.assertEqual(item["restored"]["epoch_fingerprint"], base_fp)
        self.assertNotEqual(item["fault"]["epoch_fingerprint"], item["restored"]["epoch_fingerprint"])

        # Receipt is persisted and replayable from the receipt ledger.
        stored = self.service.list_receipts(request_id="RCPT-1")
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["receipt_id"], receipt["receipt_id"])
        operation = self.service.get_request("RCPT-1")
        self.assertEqual(operation["operation"], "RECOVERY")
        self.assertEqual(operation["http_status"], 200)

    # -- Rule 2: adjudication boundary --------------------------------------

    def test_coherent_generic_aliases_brand_only_avoids_cascading_healthy_brands(self) -> None:
        self._seed_stable_world()
        receipt = self.service.submit_recovery(self._recovery_request("BOUND-BRAND-1"))

        self.assertEqual(receipt["decision"], "BRAND_ONLY_RECOVERY")
        vag = self.gate.try_get_active_snapshot("VAG", channel=CHANNEL)
        bmw = self.gate.try_get_active_snapshot("BMW", channel=CHANNEL)
        toyota = self.gate.try_get_active_snapshot("TOYOTA", channel=CHANNEL)
        self.assertEqual(vag.epoch_id, "VAG-BASE")
        # Healthy brands keep their current in-use versions.
        self.assertEqual(bmw.epoch_id, "BMW-CUR")
        self.assertEqual(toyota.epoch_id, "TOYOTA-CUR")
        statuses = {e["epoch_id"]: e["status"] for e in self.gate.list_epochs()}
        self.assertEqual(statuses["VAG-BAD"], "ROLLED_BACK")
        self.assertEqual(statuses["VAG-BASE"], "ACTIVE")
        self.assertEqual(statuses["BMW-CUR"], "ACTIVE")
        self.assertEqual(statuses["TOYOTA-CUR"], "ACTIVE")
        # Audit stream carries the emergency ROLLBACK + RESTORE pair.
        actions = [t["action"] for t in self.gate.list_transitions(limit=50)]
        self.assertIn("ROLLBACK", actions)
        self.assertIn("RESTORE", actions)

    def test_generic_alias_drift_expands_minimal_closure(self) -> None:
        self._seed_closure_world()
        receipt = self.service.submit_recovery(self._recovery_request("BOUND-CLOSURE-1"))

        self.assertEqual(receipt["decision"], "CHANNEL_CLOSURE_RECOVERY")
        scope = receipt["recovery_scope"]
        self.assertEqual(scope["brand_scopes"], ["VAG", "BMW"])
        self.assertEqual(scope["layers"], ["brand_lexicon", "generic_alias"])
        role_map = {(b["brand_scope"], b["role"]): b for b in receipt["version_basis"]}
        self.assertIn(("VAG", "PRIMARY_FAULT"), role_map)
        self.assertIn(("*", "SHARED_GENERIC_LAYER"), role_map)
        self.assertIn(("BMW", "COUPLED_BRAND"), role_map)
        self.assertEqual(role_map[("*", "SHARED_GENERIC_LAYER")]["fault"]["epoch_id"], "GEN-DRIFT-V2")
        self.assertEqual(role_map[("*", "SHARED_GENERIC_LAYER")]["restored"]["epoch_id"], "GEN-DRIFT-V1")
        self.assertEqual(role_map[("BMW", "COUPLED_BRAND")]["restored"]["epoch_id"], "BMW-DRIFT-BASE")
        self.assertTrue(receipt["coherence"]["compatible_after_closure"])

        # State proof: closure members restored to their own bases; uncoupled Toyota spared.
        self.assertEqual(self.gate.try_get_active_snapshot("VAG", CHANNEL).epoch_id, "VAG-DRIFT-BASE")
        self.assertEqual(self.gate.try_get_active_snapshot("*", CHANNEL).epoch_id, "GEN-DRIFT-V1")
        self.assertEqual(self.gate.try_get_active_snapshot("BMW", CHANNEL).epoch_id, "BMW-DRIFT-BASE")
        self.assertEqual(self.gate.try_get_active_snapshot("TOYOTA", CHANNEL).epoch_id, "TOYOTA-DRIFT-CUR")
        statuses = {e["epoch_id"]: e["status"] for e in self.gate.list_epochs()}
        for rolled in ("VAG-DRIFT-BAD", "GEN-DRIFT-V2", "BMW-DRIFT-CUR"):
            self.assertEqual(statuses[rolled], "ROLLED_BACK", f"{rolled} should be rolled back")
        self.assertEqual(statuses["TOYOTA-DRIFT-CUR"], "ACTIVE")

    def test_generic_layer_expansion_without_coupled_brand(self) -> None:
        self._publish(epoch("GEN2-V1", "*", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z",
                            generic_aliases=GEN_OLD))
        self._publish(epoch("GEN2-V2", "*", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                            generic_aliases=GEN_NEW, oe_code="06J115403T"))
        self._publish(epoch("VAG2-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z",
                            generic_refs=REF_OLD))
        self._publish(epoch("VAG2-BAD", "VAG", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z"))
        # Independent brand with no generic references is outside the closure.
        self._publish(epoch("HONDA-CUR", "HONDA", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                            oe_code="15400RTA003"))

        receipt = self.service.submit_recovery(self._recovery_request("BOUND-GEN-1"))
        self.assertEqual(receipt["decision"], "GENERIC_LAYER_EXPANDED_RECOVERY")
        self.assertEqual(receipt["recovery_scope"]["brand_scopes"], ["VAG"])
        self.assertIn(f"{CHANNEL}::*", receipt["recovery_scope"]["scope_keys"])
        self.assertEqual(self.gate.try_get_active_snapshot("HONDA", CHANNEL).epoch_id, "HONDA-CUR")
        self.assertEqual(self.gate.try_get_active_snapshot("*", CHANNEL).epoch_id, "GEN2-V1")

    def test_channel_full_policy_restores_every_scope_to_its_own_version(self) -> None:
        for brand, base_id, cur_id in (
            ("VAG", "CF-VAG-BASE", "CF-VAG-CUR"),
            ("BMW", "CF-BMW-BASE", "CF-BMW-CUR"),
            ("*", "CF-GEN-BASE", "CF-GEN-CUR"),
        ):
            kwargs = {"generic_aliases": GEN_OLD} if brand == "*" else {}
            self._publish(epoch(base_id, brand, "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z", **kwargs))
            self._publish(epoch(cur_id, brand, "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z", **kwargs))

        receipt = self.service.submit_recovery(
            self._recovery_request("CF-1", brand="VAG", scope_policy="channel_full")
        )
        self.assertEqual(receipt["decision"], "CHANNEL_FULL_RECOVERY")
        touched = {(b["brand_scope"], b["restored"]["epoch_id"]) for b in receipt["version_basis"]}
        self.assertIn(("VAG", "CF-VAG-BASE"), touched)
        self.assertIn(("BMW", "CF-BMW-BASE"), touched)
        self.assertIn(("*", "CF-GEN-BASE"), touched)
        # Every basis is resolved inside its own scope (no cross-brand substitution).
        for basis in receipt["version_basis"]:
            self.assertEqual(basis["scope_key"], f"{CHANNEL}::{basis['brand_scope']}")
        statuses = {e["epoch_id"]: e["status"] for e in self.gate.list_epochs()}
        self.assertEqual(statuses["CF-VAG-CUR"], "ROLLED_BACK")
        self.assertEqual(statuses["CF-BMW-CUR"], "ROLLED_BACK")
        self.assertEqual(statuses["CF-GEN-CUR"], "ROLLED_BACK")
        self.assertEqual(statuses["CF-VAG-BASE"], "ACTIVE")
        self.assertEqual(statuses["CF-BMW-BASE"], "ACTIVE")
        self.assertEqual(statuses["CF-GEN-BASE"], "ACTIVE")

    def test_channel_wide_wildcard_triggers_channel_boundary(self) -> None:
        # Every scope needs its own predecessor for a channel-wide recovery.
        for brand, base_id, cur_id in (
            ("VAG", "W-VAG-BASE", "W-VAG-CUR"),
            ("BMW", "W-BMW-BASE", "W-BMW-CUR"),
            ("TOYOTA", "W-TOY-BASE", "W-TOY-CUR"),
            ("*", "W-GEN-BASE", "W-GEN-CUR"),
        ):
            self._publish(
                epoch(
                    base_id, brand, "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z",
                    generic_aliases=GEN_OLD if brand == "*" else (),
                    generic_refs=REF_OLD if brand != "*" else (),
                )
            )
            self._publish(
                epoch(
                    cur_id, brand, "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                    generic_aliases=GEN_NEW if brand == "*" else (),
                    generic_refs=REF_NEW if brand != "*" else (),
                )
            )
        receipt = self.service.submit_recovery(
            self._recovery_request("CF-WILD-1", brand="*", scope_policy="adaptive")
        )
        self.assertEqual(receipt["decision"], "CHANNEL_FULL_RECOVERY")
        brands = set(receipt["recovery_scope"]["brand_scopes"])
        self.assertEqual(brands, {"VAG", "BMW", "TOYOTA"})
        self.assertEqual(len(receipt["version_basis"]), 4)

    def test_explicit_brand_only_with_alias_gap_is_rejected_with_recommendation(self) -> None:
        self._seed_closure_world()
        with self.assertRaises(GenericAliasGapError) as ctx:
            self.service.submit_recovery(
                self._recovery_request("BOUND-ONLY-1", scope_policy="brand_only")
            )
        err = ctx.exception
        self.assertEqual(err.http_status, 409)
        self.assertTrue(err.details["gaps"])
        recommended = err.details["recommended_boundary"]
        self.assertIsNotNone(recommended)
        self.assertEqual(recommended["decision"], "CHANNEL_CLOSURE_RECOVERY")
        # No mutation happened: the drifted generic and faulty VAG remain live.
        self.assertEqual(self.gate.try_get_active_snapshot("*", CHANNEL).epoch_id, "GEN-DRIFT-V2")
        self.assertEqual(self.gate.try_get_active_snapshot("VAG", CHANNEL).epoch_id, "VAG-DRIFT-BAD")

    def test_preview_does_not_mutate(self) -> None:
        self._seed_closure_world()
        plan = self.service.preview_recovery(self._recovery_request("PREVIEW-1"))
        self.assertTrue(plan["dry_run"])
        self.assertEqual(plan["decision"], "CHANNEL_CLOSURE_RECOVERY")
        self.assertEqual(self.gate.try_get_active_snapshot("VAG", CHANNEL).epoch_id, "VAG-DRIFT-BAD")

    # -- Rule 4: cross-brand boundary --------------------------------------

    def test_cross_brand_restore_epoch_rejected_and_nothing_moves(self) -> None:
        self._seed_stable_world()
        with self.assertRaises(CrossScopeBoundaryError) as ctx:
            self.service.submit_recovery(
                self._recovery_request(
                    "CROSS-1",
                    brand="VAG",
                    restore_epoch_id="BMW-CUR",  # a BMW-scope old/current version
                )
            )
        self.assertEqual(ctx.exception.http_status, 409)
        self.assertEqual(ctx.exception.code, "CROSS_BRAND_VERSION_BOUNDARY")
        self.assertEqual(ctx.exception.details["epoch_owner_scope"], f"{CHANNEL}::BMW")
        # Both sides unchanged.
        self.assertEqual(self.gate.try_get_active_snapshot("VAG", CHANNEL).epoch_id, "VAG-BAD")
        self.assertEqual(self.gate.try_get_active_snapshot("BMW", CHANNEL).epoch_id, "BMW-CUR")
        self.assertIsNone(self.service.get_request("CROSS-1"))

    def test_cross_brand_fault_epoch_rejected(self) -> None:
        self._seed_stable_world()
        with self.assertRaises(CrossScopeBoundaryError):
            self.service.submit_recovery(
                self._recovery_request("CROSS-2", brand="VAG", fault_epoch_id="BMW-CUR")
            )

    # -- Rule 5: idempotency ------------------------------------------------

    def test_same_id_same_content_replays_original_receipt(self) -> None:
        self._seed_stable_world()
        body = self._recovery_request("IDEM-1")
        first = self.service.submit_recovery(body)
        transitions_after_first = len(self.gate.list_transitions(limit=200))

        second = self.service.submit_recovery(dict(body))
        self.assertEqual(second["receipt_id"], first["receipt_id"])
        self.assertEqual(second["request_id"], "IDEM-1")
        self.assertTrue(second["idempotent_replay"])
        # No duplicate state transitions or receipt rows.
        self.assertEqual(len(self.gate.list_transitions(limit=200)), transitions_after_first)
        self.assertEqual(len(self.service.list_receipts(request_id="IDEM-1")), 1)
        operation = self.service.get_request("IDEM-1")
        self.assertEqual(operation["content_fingerprint"], first["content_fingerprint"])

    def test_same_id_different_content_rejected(self) -> None:
        self._seed_stable_world()
        body = self._recovery_request("IDEM-2")
        first = self.service.submit_recovery(body)

        with self.assertRaises(IdempotencyConflictError) as ctx:
            self.service.submit_recovery({**body, "reason": "different content for same number"})
        self.assertEqual(ctx.exception.http_status, 409)
        self.assertEqual(ctx.exception.code, "IDEMPOTENCY_CONTENT_MISMATCH")
        # Original result is untouched.
        stored = self.service.get_request("IDEM-2")
        self.assertEqual(stored["result"]["receipt_id"], first["receipt_id"])
        self.assertEqual(stored["result"]["reason"], "unit_test_recovery")

    # -- Rule 3: concurrency first-arrival wins ----------------------------

    def test_concurrent_upgrade_vs_recovery_same_scope_first_arrival_wins(self) -> None:
        self._publish(epoch("VAG-CONC-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z"))
        self._publish(epoch("VAG-CONC-BAD", "VAG", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z"))

        started = threading.Event()
        release = threading.Event()

        def slow_apply(_plan) -> None:
            started.set()
            release.wait(5.0)

        self.service.engine.before_apply = slow_apply

        recovery_box: dict = {}

        def run_recovery() -> None:
            try:
                recovery_box["receipt"] = self.service.submit_recovery(
                    self._recovery_request("CONC-REC", brand="VAG")
                )
            except Exception as exc:  # noqa: BLE001
                recovery_box["error"] = exc

        thread = threading.Thread(target=run_recovery, name="conc-recovery")
        thread.start()
        self.assertTrue(started.wait(5.0), "recovery apply hook was not entered")

        upgrade_payload = epoch(
            "VAG-CONC-UPGRADE", "VAG", "2027-01-01T00:00:00Z", "2027-07-01T00:00:00Z",
            oe_code="06J115403T",
        )
        with self.assertRaises(ScopeContentionError) as ctx:
            self.service.submit_upgrade({"request_id": "CONC-UP", **upgrade_payload})
        self.assertEqual(ctx.exception.http_status, 409)
        self.assertEqual(ctx.exception.scope_key, f"{CHANNEL}::VAG")
        self.assertEqual(ctx.exception.winner_request_id, "CONC-REC")

        release.set()
        thread.join(5.0)
        self.assertFalse(thread.is_alive())
        self.assertNotIn("error", recovery_box)
        self.assertEqual(recovery_box["receipt"]["decision"], "BRAND_ONLY_RECOVERY")
        self.service.engine.before_apply = None

        # The losing upgrade never landed; the first recovery's effect stands.
        epoch_ids = {e["epoch_id"] for e in self.gate.list_epochs(brand_scope="VAG")}
        self.assertNotIn("VAG-CONC-UPGRADE", epoch_ids)
        self.assertEqual(self.gate.try_get_active_snapshot("VAG", CHANNEL).epoch_id, "VAG-CONC-BASE")

    def test_scope_lock_rejects_second_same_scope_recovery(self) -> None:
        self._seed_stable_world()
        tokens = self.service.locks.acquire_many([f"{CHANNEL}::VAG"], "HOLDER-1")
        try:
            with self.assertRaises(ScopeContentionError):
                self.service.submit_recovery(self._recovery_request("LOCK-LOSER"))
        finally:
            self.service.locks.release_many(tokens)

    # -- Persistence --------------------------------------------------------

    def test_coordination_store_survives_reopen(self) -> None:
        self._seed_stable_world()
        receipt = self.service.submit_recovery(self._recovery_request("PERSIST-1"))
        self.db.close()

        reopened_db = OeLedgerDB(LedgerConfig(db_path=str(self.db_path)))
        try:
            reopened_service = EmergencyRecoveryService(reopened_db)
            operation = reopened_service.get_request("PERSIST-1")
            self.assertIsNotNone(operation)
            self.assertEqual(operation["result"]["receipt_id"], receipt["receipt_id"])
            receipts = reopened_service.list_receipts(request_id="PERSIST-1")
            self.assertEqual(receipts[0]["recovery_scope"]["brand_scopes"], ["VAG"])
        finally:
            reopened_db.close()
            # Prevent tearDown from closing the already-closed self.db twice.
            self.db = reopened_db  # type: ignore[assignment]


class TestEmergencyRecoveryHttp(unittest.TestCase):
    """HTTP dispatch contract for the M8 entry points."""

    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="test_recovery_http_")
        self.app = OeRewriterApp(db_path=Path(self._tmpdir.name) / "api_recovery.sqlite3")

    def tearDown(self) -> None:
        self.app.close()
        self._tmpdir.cleanup()

    def _publish(self, payload: dict) -> None:
        status, body = self.app.dispatch("POST", "/api/epochs/publish", payload)
        self.assertEqual(status, 201, body)

    def test_http_recovery_receipt_idempotency_mismatch_and_boundary(self) -> None:
        self._publish(epoch("HTTP-GEN", "*", "2026-01-01T00:00:00Z", "2027-03-01T00:00:00Z",
                            generic_aliases=GEN_OLD))
        self._publish(epoch("HTTP-VAG-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-09-01T00:00:00Z",
                            generic_refs=REF_OLD))
        self._publish(epoch("HTTP-VAG-BAD", "VAG", "2026-09-01T00:00:00Z", "2027-03-01T00:00:00Z"))
        self._publish(epoch("HTTP-BMW-CUR", "BMW", "2026-09-01T00:00:00Z", "2027-03-01T00:00:00Z"))

        status, routes_body = self.app.dispatch("GET", "/routes")
        self.assertEqual(status, 200)
        paths = {r["path"] for r in routes_body["routes"]}
        self.assertIn("/api/emergency-recovery", paths)
        self.assertIn("/api/coordination/submit", paths)

        # Preview on the pristine seeded world (read-only adjudication).
        status5, body5 = self.app.dispatch(
            "POST", "/api/recovery/preview",
            {"request_id": "HTTP-PREVIEW-1", "brand_scope": "VAG", "as_of": AS_OF},
        )
        self.assertEqual(status5, 200, body5)
        self.assertTrue(body5["dry_run"])
        self.assertEqual(body5["decision"], "BRAND_ONLY_RECOVERY")

        request = {
            "request_id": "HTTP-REC-1",
            "channel": CHANNEL,
            "brand_scope": "VAG",
            "as_of": AS_OF,
            "scope_policy": "adaptive",
        }
        status, body = self.app.dispatch("POST", "/api/emergency-recovery", request)
        self.assertEqual(status, 200, body)
        self.assertTrue(body["ok"])
        self.assertIn("recovery_scope", body)
        self.assertIn("version_basis", body)
        self.assertEqual(body["decision"], "BRAND_ONLY_RECOVERY")
        original_receipt_id = body["receipt_id"]

        # Alias path works and replay returns the original receipt.
        status2, body2 = self.app.dispatch("POST", "/api/recovery", dict(request))
        self.assertEqual(status2, 200, body2)
        self.assertEqual(body2["receipt_id"], original_receipt_id)
        self.assertTrue(body2["idempotent_replay"])

        # Same number, different content -> 409.
        status3, body3 = self.app.dispatch(
            "POST", "/api/emergency-recovery", {**request, "reason": "tampered"}
        )
        self.assertEqual(status3, 409)
        self.assertEqual(body3["code"], "IDEMPOTENCY_CONTENT_MISMATCH")

        # Cross-brand target -> 409 boundary.
        status4, body4 = self.app.dispatch(
            "POST",
            "/api/epochs/recover",
            {"request_id": "HTTP-CROSS-1", "brand_scope": "VAG",
             "restore_epoch_id": "HTTP-BMW-CUR", "as_of": AS_OF},
        )
        self.assertEqual(status4, 409)
        self.assertEqual(body4["code"], "CROSS_BRAND_VERSION_BOUNDARY")

        # Receipt ledger query.
        status6, body6 = self.app.dispatch("GET", "/api/recovery/receipts?request_id=HTTP-REC-1")
        self.assertEqual(status6, 200)
        self.assertEqual(len(body6["receipts"]), 1)
        self.assertTrue(body6["requests"])

    def test_http_coordinated_upgrade_and_unified_submit(self) -> None:
        self._publish(epoch("HTTP-UP-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z"))
        upgrade = epoch("HTTP-UP-NEW", "VAG", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z",
                        oe_code="06J115403T")
        status, body = self.app.dispatch(
            "POST", "/api/coordination/upgrade", {"request_id": "HTTP-UP-1", **upgrade}
        )
        self.assertEqual(status, 201, body)
        self.assertTrue(body["ok"])
        self.assertFalse(body["idempotent_replay"])
        # Retry same number+content -> 200 replay.
        status_r, body_r = self.app.dispatch(
            "POST", "/api/coordination/upgrade", {"request_id": "HTTP-UP-1", **upgrade}
        )
        self.assertEqual(status_r, 200, body_r)
        self.assertTrue(body_r["idempotent_replay"])
        # Same number different content -> 409.
        tampered = dict(upgrade)
        tampered["rollout_percent"] = 50
        status_t, body_t = self.app.dispatch(
            "POST", "/api/coordination/upgrade", {"request_id": "HTTP-UP-1", **tampered}
        )
        self.assertEqual(status_t, 409)
        self.assertEqual(body_t["code"], "IDEMPOTENCY_CONTENT_MISMATCH")

        # Unified submit with an explicit RECOVERY command reuses the VAG upgrade
        # pair already published above (HTTP-UP-NEW is the current faulty epoch).
        status_u, body_u = self.app.dispatch(
            "POST",
            "/api/coordination/submit",
            {"operation": "RECOVERY", "request_id": "HTTP-SUB-REC", "brand_scope": "VAG"},
        )
        self.assertEqual(status_u, 200, body_u)
        self.assertIn("recovery_scope", body_u)
        self.assertEqual(body_u["version_basis"][0]["fault"]["epoch_id"], "HTTP-UP-NEW")
        self.assertEqual(body_u["version_basis"][0]["restored"]["epoch_id"], "HTTP-UP-BASE")

    def test_http_concurrent_publish_and_recovery_same_scope_first_wins(self) -> None:
        self._publish(epoch("HTTP-CONC-BASE", "VAG", "2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z"))
        self._publish(epoch("HTTP-CONC-BAD", "VAG", "2026-07-01T00:00:00Z", "2027-01-01T00:00:00Z"))

        started = threading.Event()
        release = threading.Event()
        self.app.runtime.recovery.engine.before_apply = lambda _plan: (started.set(), release.wait(5.0))

        box: dict = {}

        def recovery_call() -> None:
            box["status"], box["body"] = self.app.dispatch(
                "POST",
                "/api/emergency-recovery",
                {"request_id": "HTTP-CONC-REC", "brand_scope": "VAG"},
            )

        thread = threading.Thread(target=recovery_call)
        thread.start()
        self.assertTrue(started.wait(5.0))

        # Classic publish route shares the same scope gate.
        status_pub, body_pub = self.app.dispatch(
            "POST",
            "/api/epochs/publish",
            epoch("HTTP-CONC-PUB", "VAG", "2027-01-01T00:00:00Z", "2027-07-01T00:00:00Z"),
        )
        self.assertEqual(status_pub, 409, body_pub)
        self.assertEqual(body_pub["code"], "SCOPE_OPERATION_CONFLICT")

        release.set()
        thread.join(5.0)
        self.assertEqual(box["status"], 200, box.get("body"))
        self.assertEqual(box["body"]["receipt"]["decision"] if "receipt" in box["body"] else
                         box["body"]["decision"], "BRAND_ONLY_RECOVERY")
        self.app.runtime.recovery.engine.before_apply = None


class TestRecoveryDrillScenario(unittest.TestCase):
    """The shipped CLI drill bundle must exercise and pass every rule."""

    def test_recovery_drill_all_checks_pass(self) -> None:
        result = run_recovery_scenario()
        self.assertEqual(result["mode"], "recovery-drill")
        failed = [c for c in result["checks"] if not c["passed"]]
        self.assertEqual(failed, [], json.dumps(failed, ensure_ascii=False, indent=2))
        self.assertGreaterEqual(len(result["checks"]), 13)
        self.assertTrue(result["concurrency"]["upgrade"].get("code") == "SCOPE_OPERATION_CONFLICT")


if __name__ == "__main__":
    unittest.main()
