"""CLI entrypoint and end-to-end runtime orchestrator for auto_oe_rewriter."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
from typing import Any, Sequence

from auto_oe_rewriter.core import LedgerConfig, OeLedgerDB, load_policy_config
from auto_oe_rewriter.dict_epoch_gate import (
    ActiveLexiconSnapshot,
    DictEpochGateService,
    EpochOverlapError,
    EpochValidationError,
)
from auto_oe_rewriter.emergency_recovery import (
    EmergencyRecoveryService,
    RecoveryCoordinationError,
)
from auto_oe_rewriter.fitment_qualifier import FitmentQualifierService
from auto_oe_rewriter.oe_alias_graph import OeAliasGraphService
from auto_oe_rewriter.part_beam_planner import PartBeamPlannerService
from auto_oe_rewriter.recall_query_compiler import RecallQueryCompilerService
from auto_oe_rewriter.rewrite_version_journal import RewriteVersionJournalService
from auto_oe_rewriter.vin_query_lexer import VinQueryLexerService


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"


class OeRewriterRuntime:
    """End-to-end facade chaining M1..M7 with cross-module epoch fingerprint propagation."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        policy_path: str | Path | None = None,
    ) -> None:
        self.policy = load_policy_config(policy_path)
        self.db = OeLedgerDB(LedgerConfig(db_path=str(db_path)))
        self.lexer = VinQueryLexerService.from_policy(self.policy)
        self.epoch_gate = DictEpochGateService(self.db)
        self.qualifier = FitmentQualifierService.from_policy(self.policy)
        self.planner = PartBeamPlannerService.from_policy(self.policy)
        self.compiler = RecallQueryCompilerService.from_policy(self.policy)
        self.journal = RewriteVersionJournalService(self.db)
        self._graph_cache: dict[str, OeAliasGraphService] = {}
        self.recovery = EmergencyRecoveryService(
            self.db,
            cache_evictor=lambda brand_scope, channel=None: self.compiler.invalidate_scope(
                brand_scope, channel=channel
            ),
            publisher=lambda payload, *, activate=True, reason="coordinated_upgrade": (
                self.publish_lexicon(payload, activate=activate, reason=reason)
            ),
        )

    def _scope_key_from_payload(self, payload: dict[str, Any]) -> str:
        channel = str(payload.get("channel") or "garage_b2b").strip()
        brand = str(payload.get("brand_scope") or payload.get("brand") or "").strip().upper() or "*"
        if brand in {"ALL", "ALL_BRANDS", "CHANNEL", "CHANNEL_ALL", "全系"}:
            brand = "*"
        return f"{channel}::{brand}"

    def publish_lexicon_gated(
        self,
        payload: dict[str, Any],
        *,
        activate: bool = True,
        reason: str = "cli_publish",
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Publish through the M8 first-arrival scope gate shared with recovery."""
        scope_key = self._scope_key_from_payload(payload)
        gate_request_id = request_id or str(payload.get("request_id") or f"PUB-{scope_key}-{os.getpid()}")
        with self.recovery.scope_gate([scope_key], gate_request_id):
            return self.publish_lexicon(payload, activate=activate, reason=reason)
    def _alias_graph_for_snapshot(self, snapshot: ActiveLexiconSnapshot) -> OeAliasGraphService:
        graph = self._graph_cache.get(snapshot.epoch_fingerprint)
        if graph is None:
            graph = OeAliasGraphService(snapshot)
            self._graph_cache[snapshot.epoch_fingerprint] = graph
        graph.verify_epoch_fingerprint(snapshot.epoch_fingerprint)
        return graph

    def publish_lexicon(
        self,
        payload: dict[str, Any],
        *,
        activate: bool = True,
        reason: str = "cli_publish",
    ) -> dict[str, Any]:
        record = self.epoch_gate.publish_from_dict(payload, activate=activate, reason=reason)
        evicted = self.compiler.invalidate_scope(record.brand_scope, channel=record.channel)
        return {
            "epoch": record.to_summary_dict(),
            "cache_evicted_entries": evicted,
        }

    def publish_lexicon_file(
        self,
        json_path: str | Path,
        *,
        activate: bool = True,
        reason: str = "file_publish",
    ) -> dict[str, Any]:
        record = self.epoch_gate.publish_from_file(json_path, activate=activate, reason=reason)
        evicted = self.compiler.invalidate_scope(record.brand_scope, channel=record.channel)
        return {
            "epoch": record.to_summary_dict(),
            "cache_evicted_entries": evicted,
        }

    def rollback_lexicon(
        self,
        epoch_id: str,
        *,
        restore_epoch_id: str | None = None,
        reason: str = "canary_rollback",
    ) -> dict[str, Any]:
        outcome = self.epoch_gate.rollback_epoch(
            epoch_id,
            restore_epoch_id=restore_epoch_id,
            reason=reason,
        )
        rolled = outcome["rolled_back"]
        evicted = self.compiler.invalidate_fingerprint(rolled["epoch_fingerprint"])
        outcome["cache_evicted_entries"] = evicted
        return outcome

    def submit_recovery(self, request: dict[str, Any]) -> dict[str, Any]:
        """M8 emergency recovery entry: adjudicate boundary and return the receipt."""
        return self.recovery.submit_recovery(request)

    def preview_recovery(self, request: dict[str, Any]) -> dict[str, Any]:
        """Read-only recovery boundary adjudication."""
        return self.recovery.preview_recovery(request)

    def submit_coordination(self, request: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """Unified coordinated entry for RECOVERY / UPGRADE commands."""
        return self.recovery.submit_command(request)

    def rewrite_query(
        self,
        *,
        query_id: str,
        raw_query: str,
        brand_scope: str = "VAG",
        channel: str = "garage_b2b",
        as_of: str | None = None,
        relevant_oe_codes: Sequence[str] = (),
        extra_raw_logits: Sequence[float] | None = None,
    ) -> dict[str, Any]:
        """Run M1 -> M3 -> M2 -> M4 -> M5 -> M6 -> M7 pipeline and persist receipt."""
        parsed = self.lexer.parse(raw_query)
        snapshot = self.epoch_gate.get_active_snapshot(brand_scope, channel=channel, as_of=as_of)
        alias_graph = self._alias_graph_for_snapshot(snapshot)
        alias_results = alias_graph.resolve_many(
            parsed.oe_codes,
            expected_epoch_fingerprint=snapshot.epoch_fingerprint,
        )
        decision = self.qualifier.evaluate(
            parsed=parsed,
            snapshot=snapshot,
            alias_results=alias_results,
        )
        plan = self.planner.plan_rewrites(
            parsed=parsed,
            alias_results=alias_results,
            decision=decision,
        )
        compiled = self.compiler.compile_tree(
            query_id=query_id,
            normalized_query=parsed.normalized_query,
            snapshot=snapshot,
            decision=decision,
            plan=plan,
            relevant_oe_codes=relevant_oe_codes,
            extra_raw_logits=extra_raw_logits,
        )
        receipt = self.journal.record(raw_query=raw_query, compiled=compiled)
        return {
            "receipt_id": receipt.receipt_id,
            "epoch": snapshot.to_header_dict(),
            "parsed": parsed.to_dict(),
            "alias_resolutions": [res.to_dict() for res in alias_results],
            "qualification": decision.to_dict(),
            "beam_plan": plan.to_dict(),
            "compiled_tree": compiled.to_dict(),
        }

    def close(self) -> None:
        self.db.close()


def _load_sample_json(filename: str) -> dict[str, Any]:
    path = SAMPLE_DATA_DIR / filename
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def run_demo_scenario(db_path: str | None = None) -> dict[str, Any]:
    """Execute end-to-end baseline, canary abutment, overlap rejection, cache invalidation, and reconciliation."""
    cleanup_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        cleanup_dir = tempfile.TemporaryDirectory(prefix="oe_demo_")
        resolved_db = str(Path(cleanup_dir.name) / "demo.sqlite3")
    else:
        resolved_db = db_path

    runtime = OeRewriterRuntime(db_path=resolved_db)
    try:
        v1_pub = runtime.publish_lexicon_file(SAMPLE_DATA_DIR / "oe_lexicon_v1_baseline.json", reason="demo_baseline")
        v2_pub = runtime.publish_lexicon_file(SAMPLE_DATA_DIR / "oe_lexicon_v2_canary.json", reason="demo_canary")

        conflict_blocked: dict[str, Any] = {"blocked": False}
        try:
            runtime.publish_lexicon_file(SAMPLE_DATA_DIR / "oe_lexicon_overlap_conflict.json", reason="demo_conflict")
        except EpochOverlapError as exc:
            conflict_blocked = {"blocked": True, **exc.to_dict()}

        normal_ds = _load_sample_json("garage_queries_normal.json")
        v1_results: list[dict[str, Any]] = []
        v2_results: list[dict[str, Any]] = []
        for item in normal_ds["queries"]:
            if item["brand_scope"] != "VAG":
                continue
            first = runtime.rewrite_query(
                query_id=item["query_id"],
                raw_query=item["raw_query"],
                brand_scope="VAG",
                as_of="2026-04-15T00:00:00Z",
                relevant_oe_codes=item.get("expected_relevant_oe", ()),
            )
            # Repeat once to verify cache hit on identical epoch fingerprint.
            cached = runtime.rewrite_query(
                query_id=item["query_id"],
                raw_query=item["raw_query"],
                brand_scope="VAG",
                as_of="2026-04-15T00:00:00Z",
                relevant_oe_codes=item.get("expected_relevant_oe", ()),
            )
            v1_results.append(
                {
                    "query_id": item["query_id"],
                    "epoch_id": first["epoch"]["epoch_id"],
                    "canonical_oe_list": first["compiled_tree"]["canonical_oe_list"],
                    "first_cache_hit": first["compiled_tree"]["cache"]["cache_hit"],
                    "repeat_cache_hit": cached["compiled_tree"]["cache"]["cache_hit"],
                    "metrics": first["compiled_tree"]["metrics"],
                }
            )

        for item in normal_ds["queries"]:
            if item["brand_scope"] != "VAG":
                continue
            canary_res = runtime.rewrite_query(
                query_id=item["query_id"],
                raw_query=item["raw_query"],
                brand_scope="VAG",
                as_of="2026-08-15T00:00:00Z",
                relevant_oe_codes=item.get("expected_relevant_oe", ()),
            )
            v2_results.append(
                {
                    "query_id": item["query_id"],
                    "epoch_id": canary_res["epoch"]["epoch_id"],
                    "canonical_oe_list": canary_res["compiled_tree"]["canonical_oe_list"],
                    "cache_hit_after_epoch_switch": canary_res["compiled_tree"]["cache"]["cache_hit"],
                    "stale_evictions": canary_res["compiled_tree"]["cache"]["stale_evictions"],
                }
            )

        reconcile = runtime.journal.reconcile("EPOCH-VAG-2026Q1", "EPOCH-VAG-2026Q3-CANARY")
        return {
            "mode": "demo",
            "baseline_publish": v1_pub,
            "canary_publish": v2_pub,
            "overlap_conflict_guard": conflict_blocked,
            "baseline_rewrites": v1_results,
            "canary_rewrites": v2_results,
            "reconciliation": reconcile.to_dict(),
            "cache_stats": runtime.compiler.cache_stats(),
            "ledger": runtime.journal.ledger_overview(),
        }
    finally:
        runtime.close()
        if cleanup_dir is not None:
            cleanup_dir.cleanup()


def run_degraded_scenario(db_path: str | None = None) -> dict[str, Any]:
    """Execute degraded queries testing offset preservation, OOD abstention, empty hits, and extreme logits."""
    cleanup_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        cleanup_dir = tempfile.TemporaryDirectory(prefix="oe_degraded_")
        resolved_db = str(Path(cleanup_dir.name) / "degraded.sqlite3")
    else:
        resolved_db = db_path

    runtime = OeRewriterRuntime(db_path=resolved_db)
    try:
        runtime.publish_lexicon_file(SAMPLE_DATA_DIR / "oe_lexicon_v1_baseline.json", reason="degraded_baseline")
        degraded_ds = _load_sample_json("garage_queries_degraded.json")
        outcomes: list[dict[str, Any]] = []
        for item in degraded_ds["queries"]:
            res = runtime.rewrite_query(
                query_id=item["query_id"],
                raw_query=item["raw_query"],
                brand_scope=item.get("brand_scope", "VAG"),
                as_of="2026-04-15T00:00:00Z",
                relevant_oe_codes=item.get("expected_relevant_oe", ()),
                extra_raw_logits=item.get("extreme_raw_logits"),
            )
            outcomes.append(
                {
                    "query_id": item["query_id"],
                    "fault_tag": item.get("fault_tag", ""),
                    "offsets_verified": res["parsed"]["offsets_verified"],
                    "dropped_noise_chars": res["parsed"]["dropped_noise_chars"],
                    "decision_status": res["qualification"]["status"],
                    "ood_score": res["qualification"]["ood_score"],
                    "calibrated_confidence": res["qualification"]["calibrated_confidence"],
                    "abstain_reason": res["qualification"]["abstain_reason"],
                    "canonical_oe_list": res["compiled_tree"]["canonical_oe_list"],
                    "extreme_logits_clamped": res["compiled_tree"]["extreme_logits_clamped"],
                    "metrics": res["compiled_tree"]["metrics"],
                }
            )
        return {
            "mode": "degraded",
            "case_count": len(outcomes),
            "cases": outcomes,
            "ledger": runtime.journal.ledger_overview(),
        }
    finally:
        runtime.close()
        if cleanup_dir is not None:
            cleanup_dir.cleanup()


RECOVERY_CATALOG_BUNDLE = SAMPLE_DATA_DIR / "recovery" / "multi_brand_recovery_catalogs.json"


def _load_recovery_bundle() -> dict[str, Any]:
    with RECOVERY_CATALOG_BUNDLE.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _publish_world(runtime: OeRewriterRuntime, world: dict[str, Any]) -> None:
    for epoch in world["epochs"]:
        runtime.publish_lexicon(epoch, reason=f"recovery_drill_seed:{world.get('description', '')[:20]}")


def run_recovery_scenario(db_path: str | None = None) -> dict[str, Any]:
    """Exercise M8 boundary adjudication, idempotency, cross-brand guard, and first-arrival gate."""
    cleanup_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        cleanup_dir = tempfile.TemporaryDirectory(prefix="oe_recovery_drill_")
        resolved_db = str(Path(cleanup_dir.name) / "recovery.sqlite3")
    else:
        resolved_db = db_path

    bundle = _load_recovery_bundle()
    worlds = bundle["worlds"]
    checks: list[dict[str, Any]] = []

    def record(name: str, passed: bool, detail: Any = None) -> None:
        checks.append({"check": name, "passed": bool(passed), "detail": detail})

    # ---- World A: generic aliases coherent -> brand-only boundary --------
    rt_a = OeRewriterRuntime(db_path=str(Path(resolved_db).with_name("world_a.sqlite3")))
    stable = worlds["stable_brand_only"]
    try:
        _publish_world(rt_a, stable)
        req_a = dict(stable["recovery_request"])
        receipt_a = rt_a.submit_recovery(req_a)
        record(
            "stable_adjudicates_brand_only",
            receipt_a["decision"] == stable["expected_decision"]
            and receipt_a["recovery_scope"]["brand_scopes"] == stable["expected_touched_brands"],
            {"decision": receipt_a["decision"], "scope": receipt_a["recovery_scope"]},
        )
        record(
            "receipt_carries_scope_and_version_basis",
            bool(receipt_a.get("recovery_scope")) and len(receipt_a.get("version_basis") or []) >= 1
            and all(item["restored"]["epoch_fingerprint"] for item in receipt_a["version_basis"]),
            {"version_basis": receipt_a["version_basis"]},
        )
        # Healthy brands must remain on their current epochs (resolve current live
        # rows without as_of, matching the operational "in-use dictionary" view).
        bmw_now = rt_a.epoch_gate.try_get_active_snapshot("BMW", channel="garage_b2b")
        toyota_now = rt_a.epoch_gate.try_get_active_snapshot("TOYOTA", channel="garage_b2b")
        record(
            "healthy_brands_not_cascaded",
            bmw_now is not None and bmw_now.epoch_id == "EPOCH-BMW-STABLE-CUR"
            and toyota_now is not None and toyota_now.epoch_id == "EPOCH-TOYOTA-STABLE-CUR",
            {"bmw": bmw_now.epoch_id if bmw_now else None, "toyota": toyota_now.epoch_id if toyota_now else None},
        )
        vag_now = rt_a.epoch_gate.try_get_active_snapshot("VAG", channel="garage_b2b")
        record(
            "faulty_brand_restored_to_basis",
            vag_now is not None and vag_now.epoch_id == "EPOCH-VAG-STABLE-BASE",
            {"vag_active": vag_now.epoch_id if vag_now else None},
        )

        # Idempotent retry: same 编号 + same content -> original receipt.
        replay_a = rt_a.submit_recovery(dict(req_a))
        record(
            "same_id_same_content_replays_original",
            replay_a["receipt_id"] == receipt_a["receipt_id"]
            and replay_a["request_id"] == req_a["request_id"]
            and replay_a.get("idempotent_replay") is True,
            {"original_receipt_id": receipt_a["receipt_id"], "replay_receipt_id": replay_a["receipt_id"]},
        )

        # Same 编号 + different content -> rejected.
        mismatch_error: dict[str, Any] | None = None
        try:
            rt_a.submit_recovery({**req_a, "reason": "changed-content-after-use"})
        except Exception as exc:  # noqa: BLE001 - drill captures the coordination error
            mismatch_error = exc.to_dict() if hasattr(exc, "to_dict") else {"error": str(exc)}
        record(
            "same_id_different_content_rejected",
            bool(mismatch_error and mismatch_error.get("code") == "IDEMPOTENCY_CONTENT_MISMATCH"),
            mismatch_error,
        )

        # Cross-brand old version must not cross the scope boundary. Run on a
        # pristine runtime so the attempt is adjudicated against the seeded catalog.
        receipt_a_full = receipt_a
    finally:
        rt_a.close()

    rt_x = OeRewriterRuntime(db_path=str(Path(resolved_db).with_name("world_cross.sqlite3")))
    cross_error: dict[str, Any] | None = None
    try:
        _publish_world(rt_x, stable)
        try:
            rt_x.submit_recovery(
                {
                    "request_id": "DRILL-CROSS-BOUNDARY-R1",
                    "channel": "garage_b2b",
                    "brand_scope": "VAG",
                    "restore_epoch_id": "EPOCH-BMW-STABLE-BASE",
                    "as_of": bundle["as_of"],
                    "reason": "cross_brand_attempt",
                }
            )
        except Exception as exc:  # noqa: BLE001
            cross_error = exc.to_dict() if hasattr(exc, "to_dict") else {"error": str(exc)}
        bmw_after_cross = rt_x.epoch_gate.try_get_active_snapshot("BMW", channel="garage_b2b")
        vag_after_cross = rt_x.epoch_gate.try_get_active_snapshot("VAG", channel="garage_b2b")
        record(
            "cross_brand_old_version_rejected",
            bool(cross_error and cross_error.get("code") == "CROSS_BRAND_VERSION_BOUNDARY")
            and bmw_after_cross is not None and bmw_after_cross.epoch_id == "EPOCH-BMW-STABLE-CUR"
            and vag_after_cross is not None and vag_after_cross.epoch_id == "EPOCH-VAG-STABLE-BAD",
            {"error": cross_error,
             "bmw_after": bmw_after_cross.epoch_id if bmw_after_cross else None,
             "vag_after": vag_after_cross.epoch_id if vag_after_cross else None},
        )
    finally:
        rt_x.close()

    # ---- World B: generic-alias drift -> minimal dependency closure --------
    rt_b = OeRewriterRuntime(db_path=str(Path(resolved_db).with_name("world_b.sqlite3")))
    closure = worlds["generic_alias_closure"]
    try:
        _publish_world(rt_b, closure)
        req_b = dict(closure["recovery_request"])
        plan_preview = rt_b.preview_recovery(req_b)
        receipt_b = rt_b.submit_recovery(req_b)
        touched = receipt_b["recovery_scope"]["brand_scopes"]
        record(
            "closure_adjudicates_channel_closure",
            receipt_b["decision"] == closure["expected_decision"]
            and touched == closure["expected_touched_brands"]
            and set(receipt_b["recovery_scope"]["layers"]) == set(closure["expected_layers"]),
            {"decision": receipt_b["decision"], "scope": receipt_b["recovery_scope"]},
        )
        basis_scopes = {(item["brand_scope"], item["role"]) for item in receipt_b["version_basis"]}
        record(
            "closure_version_basis_covers_vag_generic_bmw",
            ("VAG", "PRIMARY_FAULT") in basis_scopes
            and ("*", "SHARED_GENERIC_LAYER") in basis_scopes
            and ("BMW", "COUPLED_BRAND") in basis_scopes,
            {"version_basis": receipt_b["version_basis"]},
        )
        toyota_b = rt_b.epoch_gate.try_get_active_snapshot("TOYOTA", channel="garage_b2b")
        record(
            "uncoupled_toyota_spared",
            toyota_b is not None and toyota_b.epoch_id == "EPOCH-TOYOTA-DRIFT-CUR",
            {"toyota": toyota_b.epoch_id if toyota_b else None},
        )
        vag_b = rt_b.epoch_gate.try_get_active_snapshot("VAG", channel="garage_b2b")
        gen_b = rt_b.epoch_gate.try_get_active_snapshot("*", channel="garage_b2b")
        bmw_b = rt_b.epoch_gate.try_get_active_snapshot("BMW", channel="garage_b2b")
        record(
            "closure_restores_each_scope_own_basis",
            vag_b is not None and vag_b.epoch_id == "EPOCH-VAG-DRIFT-BASE"
            and gen_b is not None and gen_b.epoch_id == "EPOCH-CH-GENERIC-DRIFT-V1"
            and bmw_b is not None and bmw_b.epoch_id == "EPOCH-BMW-DRIFT-BASE",
            {"vag": vag_b.epoch_id if vag_b else None,
             "generic": gen_b.epoch_id if gen_b else None,
             "bmw": bmw_b.epoch_id if bmw_b else None},
        )

        receipt_b_full = receipt_b
        preview_b = plan_preview
    finally:
        rt_b.close()

    # Explicit brand_only under drift on a pristine world must be rejected with a
    # recommended coherence closure (the system refuses to leave the alias gap).
    rt_bo = OeRewriterRuntime(db_path=str(Path(resolved_db).with_name("world_brand_only.sqlite3")))
    brand_only_error: dict[str, Any] | None = None
    try:
        _publish_world(rt_bo, closure)
        try:
            rt_bo.submit_recovery({**closure["recovery_request"], "request_id": "DRILL-BRAND-ONLY-R1",
                                   "scope_policy": "brand_only"})
        except Exception as exc:  # noqa: BLE001
            brand_only_error = exc.to_dict() if hasattr(exc, "to_dict") else {"error": str(exc)}
        record(
            "explicit_brand_only_with_alias_gap_rejected",
            bool(brand_only_error and brand_only_error.get("code") == "GENERIC_ALIAS_GAP"
                 and brand_only_error.get("recommended_boundary")),
            brand_only_error,
        )
    finally:
        rt_bo.close()

    # ---- World C: concurrent upgrade vs recovery same scope -> first wins --
    conc_db = str(Path(resolved_db).with_name("world_c.sqlite3"))
    rt_c = OeRewriterRuntime(db_path=conc_db)
    conc_out: dict[str, Any] = {}
    try:
        _publish_world(rt_c, stable)
        started = threading.Event()
        release_hook = threading.Event()

        def slow_apply(plan: Any) -> None:
            started.set()
            release_hook.wait(5.0)

        rt_c.recovery.engine.before_apply = slow_apply

        recovery_result: dict[str, Any] = {}
        recovery_error: dict[str, Any] | None = None

        def run_recovery() -> None:
            nonlocal recovery_result, recovery_error
            try:
                recovery_result["receipt"] = rt_c.submit_recovery(
                    {**stable["recovery_request"], "request_id": "DRILL-CONC-REC"}
                )
            except Exception as exc:  # noqa: BLE001
                recovery_error = exc.to_dict() if hasattr(exc, "to_dict") else {"error": str(exc)}

        recovery_thread = threading.Thread(target=run_recovery, name="drill-recovery")
        recovery_thread.start()
        if not started.wait(5.0):
            raise RuntimeError("Recovery apply hook was never entered")

        upgrade_error: dict[str, Any] | None = None
        upgrade_result: dict[str, Any] | None = None
        upgrade_payload = {
            "epoch_id": "EPOCH-VAG-CONC-UPGRADE",
            "brand_scope": "VAG",
            "channel": "garage_b2b",
            "effective_from": "2027-03-01T00:00:00Z",
            "effective_to": "2027-09-01T00:00:00Z",
            "rollout_percent": 100,
            "description": "并发升版 contender（应被先到恢复拦截）",
            "oe_nodes": [{"oe_code": "06J115403T", "tier": "OEM_CURRENT", "revision_date": "2026-12-01",
                          "part_category": "OIL_FILTER"}],
            "alias_edges": [],
            "fitment_rules": [],
            "generic_aliases": [],
            "generic_alias_refs": [{"alias_key": "GEN-OIL-FILTER", "canonical_oe": "06J115403Q"}],
        }
        try:
            upgrade_result = rt_c.recovery.submit_upgrade(
                {"request_id": "DRILL-CONC-UP", "operation": "UPGRADE", **upgrade_payload}
            )
        except Exception as exc:  # noqa: BLE001
            upgrade_error = exc.to_dict() if hasattr(exc, "to_dict") else {"error": str(exc)}

        release_hook.set()
        recovery_thread.join(5.0)
        rt_c.recovery.engine.before_apply = None

        vag_c = rt_c.epoch_gate.try_get_active_snapshot("VAG", channel="garage_b2b")
        conc_out = {
            "recovery": recovery_result.get("receipt") or recovery_error,
            "upgrade": upgrade_result or upgrade_error,
            "vag_active_after": vag_c.epoch_id if vag_c else None,
            "upgrade_epoch_present": rt_c.epoch_gate.list_epochs(brand_scope="VAG") and any(
                e["epoch_id"] == "EPOCH-VAG-CONC-UPGRADE" for e in rt_c.epoch_gate.list_epochs(brand_scope="VAG")
            ),
        }
        record(
            "concurrent_upgrade_loses_to_first_arriving_recovery",
            bool(upgrade_error and upgrade_error.get("code") == "SCOPE_OPERATION_CONFLICT")
            and bool(recovery_result.get("receipt"))
            and vag_c is not None and vag_c.epoch_id == "EPOCH-VAG-STABLE-BASE"
            and not conc_out["upgrade_epoch_present"],
            conc_out,
        )
    finally:
        rt_c.close()
        if cleanup_dir is not None:
            cleanup_dir.cleanup()

    return {
        "mode": "recovery-drill",
        "bundle": str(RECOVERY_CATALOG_BUNDLE.name),
        "checks": checks,
        "all_passed": all(item["passed"] for item in checks),
        "stable_world_receipt": receipt_a_full,
        "closure_world_preview": preview_b,
        "closure_world_receipt": receipt_b_full,
        "concurrency": conc_out,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="auto_oe_rewriter",
        description="Automotive OE part-number synonym rewriter and lexicon canary governance CLI",
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("OE_REWRITER_DB", "./data/oe_rewriter.sqlite3"),
        help="Path to SQLite WAL ledger file",
    )
    parser.add_argument(
        "--policy",
        default=None,
        help="Optional path to oe_rewrite_policy.json",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run baseline + canary + overlap guard + reconciliation demo")
    sub.add_parser("degraded", help="Run dirty/OOD/empty-hit/extreme-logit fault scenarios")
    sub.add_parser(
        "recovery-drill",
        help="Run multi-brand emergency recovery boundary/idempotency/concurrency drill",
    )

    p_rec = sub.add_parser("recovery", help="Submit one multi-brand emergency recovery request")
    p_rec.add_argument("--body-file", default=None, help="JSON recovery request file (other flags override)")
    p_rec.add_argument("--request-id", default=None, help="Client request number (idempotency key)")
    p_rec.add_argument("--brand-scope", default=None, help="Faulty brand scope (use '*' for channel-wide)")
    p_rec.add_argument("--channel", default="garage_b2b", help="Catalog channel")
    p_rec.add_argument("--policy", choices=["adaptive", "brand_only", "channel_full"], default="adaptive")
    p_rec.add_argument("--fault-epoch", default=None, help="Explicit faulty epoch id")
    p_rec.add_argument("--restore-epoch", default=None, help="Explicit same-scope restore epoch id")
    p_rec.add_argument("--as-of", default=None, help="Optional UTC ISO-8601 evaluation timestamp")
    p_rec.add_argument("--reason", default="cli_emergency_recovery", help="Recovery reason")
    p_rec.add_argument("--dry-run", action="store_true", help="Adjudicate boundary without mutating state")

    p_pub = sub.add_parser("publish", help="Publish a lexicon epoch JSON file into SQLite WAL")
    p_pub.add_argument("--file", required=True, help="Path to lexicon JSON payload")
    p_pub.add_argument("--staged", action="store_true", help="Stage without activating")

    p_rw = sub.add_parser("rewrite", help="Rewrite one garage query against the active epoch")
    p_rw.add_argument("--query", required=True, help="Raw repair-shop search query")
    p_rw.add_argument("--query-id", default="CLI-Q-001", help="Query identifier")
    p_rw.add_argument("--brand-scope", default="VAG", help="Brand scope (e.g. VAG)")
    p_rw.add_argument("--as-of", default=None, help="Optional UTC ISO-8601 evaluation timestamp")

    p_ins = sub.add_parser("inspect", help="Inspect epochs, transitions, and journal health")
    p_ins.add_argument("--brand-scope", default=None, help="Filter by brand scope")
    p_ins.add_argument("--export-json", default=None, help="Optional path to write atomic audit JSON")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        payload = run_demo_scenario()
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if args.command == "degraded":
        payload = run_degraded_scenario()
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if args.command == "recovery-drill":
        payload = run_recovery_scenario()
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if payload.get("all_passed") else 3

    runtime = OeRewriterRuntime(db_path=args.db, policy_path=args.policy)
    try:
        if args.command == "recovery":
            if args.body_file:
                with Path(args.body_file).open("r", encoding="utf-8") as handle:
                    request_body = json.load(handle)
            else:
                request_body = {}
            for key, value in (
                ("request_id", args.request_id),
                ("brand_scope", args.brand_scope),
                ("channel", args.channel),
                ("scope_policy", args.policy),
                ("fault_epoch_id", args.fault_epoch),
                ("restore_epoch_id", args.restore_epoch),
                ("as_of", args.as_of),
                ("reason", args.reason),
            ):
                if value is not None:
                    request_body[key] = value
            try:
                if args.dry_run:
                    res = runtime.preview_recovery(request_body)
                else:
                    res = runtime.submit_recovery(request_body)
                print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
                return 0
            except RecoveryCoordinationError as exc:
                print(json.dumps(exc.to_dict(), ensure_ascii=False, indent=2))
                return 2

        if args.command == "publish":
            try:
                with Path(args.file).open("r", encoding="utf-8") as handle:
                    publish_payload = json.load(handle)
                res = runtime.publish_lexicon_gated(
                    publish_payload,
                    activate=not args.staged,
                    reason="cli_publish",
                    request_id=(str(publish_payload.get("request_id")).strip()
                                if publish_payload.get("request_id") else None),
                )
                print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
                return 0
            except RecoveryCoordinationError as exc:
                print(json.dumps(exc.to_dict(), ensure_ascii=False, indent=2))
                return 2
            except (EpochOverlapError, EpochValidationError) as exc:
                err_body = exc.to_dict() if isinstance(exc, EpochOverlapError) else {"error": str(exc)}
                print(json.dumps({"ok": False, **err_body}, ensure_ascii=False, indent=2))
                return 2

        if args.command == "rewrite":
            try:
                res = runtime.rewrite_query(
                    query_id=args.query_id,
                    raw_query=args.query,
                    brand_scope=args.brand_scope,
                    as_of=args.as_of,
                )
                print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
                return 0
            except EpochValidationError as exc:
                print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2))
                return 2

        if args.command == "inspect":
            export_meta = None
            if args.export_json:
                export_meta = runtime.journal.export_json(args.export_json).to_dict()
            res = {
                "ok": True,
                "epochs": runtime.epoch_gate.list_epochs(brand_scope=args.brand_scope),
                "transitions": runtime.epoch_gate.list_transitions(limit=30),
                "cache_stats": runtime.compiler.cache_stats(),
                "ledger": runtime.journal.ledger_overview(),
                "export": export_meta,
            }
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0
    finally:
        runtime.close()
    return 1


if __name__ == "__main__":
    sys.exit(main())
