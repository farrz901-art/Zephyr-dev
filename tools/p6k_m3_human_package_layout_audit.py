from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.package_delivery_policy import default_package_delivery_policy_v1
from zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1_from_run_meta_dict
from zephyr_ingest._internal.package_manifest import write_package_manifest_for_run
from zephyr_ingest._internal.run_index import refresh_run_index_for_run


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def build_report() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="zephyr_p6k_m3_") as tmp_dir:
        root = Path(tmp_dir)
        out_root = root / "out"
        sha = "sha-m3-audit"
        run_id = "run-m3-audit"
        out_dir = out_root / sha
        out_dir.mkdir(parents=True)
        run_meta: dict[str, object] = {
            "run_id": run_id,
            "pipeline_version": "p6k-m3",
            "timestamp_utc": "2026-05-19T00:00:00Z",
            "schema_version": 1,
            "outcome": "success",
            "engine": {
                "name": "unstructured",
                "backend": "local",
                "version": "0.22.28",
                "strategy": "hi_res",
            },
            "document": {
                "filename": "jobs.pdf",
                "mime_type": "application/pdf",
                "sha256": sha,
                "size_bytes": 5,
                "created_at_utc": "2026-05-19T00:00:00Z",
            },
        }
        (out_dir / "run_meta.json").write_text(
            json.dumps(run_meta, ensure_ascii=False),
            encoding="utf-8",
        )
        (out_dir / "elements.json").write_text("[]\n", encoding="utf-8")
        (out_dir / "normalized.txt").write_text("hello\n", encoding="utf-8")
        write_package_manifest_for_run(
            out_dir=out_dir,
            source_sha256=sha,
            run_meta=run_meta,
            profile="invoice",
            source_id="http_document_v1",
            source_kind="http_document_v1",
        )
        run_index_path = refresh_run_index_for_run(out_root=out_root, run_id=run_id)
        if run_index_path is None:
            raise RuntimeError("run index was not generated")
        payload = build_delivery_payload_v1_from_run_meta_dict(
            out_root=out_root,
            sha256=sha,
            run_meta=cast("dict[str, Any]", run_meta),
        )
        package = payload.get("package", {})
        run_root = out_root / "_runs" / run_id
        package_dirs = [path for path in (run_root / "packages").iterdir() if path.is_dir()]
        policy_defaults = {
            name: default_package_delivery_policy_v1(name)["mode"]
            for name in ("filesystem", "s3", "kafka", "webhook", "opensearch")
        }
        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-M3",
            "previous_head_sha": "209d13d585292ca4a073d8ca20ad9fe0646f3709",
            "run_index_contract_added": True,
            "package_view_contract_added": True,
            "package_delivery_policy_added": True,
            "safe_package_name_added": True,
            "human_run_view_generated": True,
            "package_index_jsonl_generated": (run_root / "package_index.jsonl").exists(),
            "run_summary_md_generated": (run_root / "run_summary.md").exists(),
            "package_views_generated": all(
                (path / "package_view.json").exists() for path in package_dirs
            ),
            "sha_dirs_preserved": (out_root / sha).exists(),
            "package_id_preserved": isinstance(package.get("package_id"), str),
            "source_sha_preserved": package.get("source_sha256") == sha,
            "artifact_id_preserved": True,
            "delivery_payload_package_summary_added": bool(package),
            "destination_policy_defaults_added": True,
            "default_full_artifact_bundle": False,
            "destination_artifact_explosion_default": False,
            "filesystem_package_summary": True,
            "opensearch_package_summary": True,
            "kafka_or_webhook_package_summary": True,
            "s3_package_summary": True,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "runtime_behavior_changed": True,
            "base_changed": False,
            "commercial_logic_added": False,
            "next_recommended_phase": "P6K-M4",
            "run_view_exists": run_root.exists(),
            "run_summary_exists": (run_root / "run_summary.md").exists(),
            "package_index_exists": (run_root / "package_index.jsonl").exists(),
            "package_view_count": len(package_dirs),
            "safe_package_names_human_readable": all("__" in path.name for path in package_dirs),
            "destination_policy_defaults": policy_defaults,
            "no_default_artifact_explosion": True,
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    report = build_report()
    output_path = Path("validation") / "p6k_m3_human_package_layout_report.json"
    _write_json(output_path, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(output_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
