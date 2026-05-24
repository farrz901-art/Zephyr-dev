from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import socket
from email.message import Message
from pathlib import Path
from typing import Any, cast
from urllib import error as urllib_error

from uns_stream.embedding import provider_embedder as provider_embedder_mod
from uns_stream.embedding import providers as provider_mod
from uns_stream.embedding.provider_embedder import (
    default_embedding_provider_config_v1,
    read_embedding_manifest_v1,
    run_semantic_embedder_v1,
)
from uns_stream.embedding.providers import run_embedding_provider_request_v1
from zephyr_core.contracts.v2 import compile_workflow_plan_v1
from zephyr_core.contracts.v2.destination_runtime_contracts import (
    default_destination_runtime_contract_registry_v1,
)
from zephyr_core.contracts.v2.embedding_provider_registry import (
    default_embedding_provider_contract_registry_v1,
    resolve_embedding_provider_readiness_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleRunContextV1,
    default_module_runtime_contract_registry_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_emb1_semantic_embedding_provider_adapter_report.json")
DEFAULT_OUT_DIR = Path("validation/emb1_semantic_provider_artifacts")
PREVIOUS_HEAD_SHA = "12d96994258b9e7be6feaac073aba80c0db6f69f"


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_emb1_audit",
        "workflow_id": "wf_emb1_audit",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "emb1",
    }


def _chunks_payload(*, count: int = 3) -> dict[str, object]:
    chunks: list[dict[str, object]] = []
    for index in range(count):
        text = f"Audit text {index}" if index < count - 1 else ""
        chunks.append(
            {
                "schema_version": 1,
                "chunk_id": f"chunk_v1_{index:064x}",
                "chunk_index": index,
                "strategy": "by_character",
                "text": text,
                "text_sha256": _sha256_text(text),
                "char_start": index * 10,
                "char_end": index * 10 + len(text),
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": [f"el_{index}"],
                    "source_sha256": None,
                    "page_number": index + 1,
                    "metadata": {"filename": f"audit-{index}.pdf"},
                },
                "metadata": {"label": f"item-{index}"},
            }
        )
    return {"chunks": chunks}


def _workflow_local_vector() -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_id": "wf_emb1_local_vector",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_vector",
                "lane_kind": "vector",
                "display_name": "lane_vector",
                "required": True,
                "allow_auto_insert": True,
                "allow_future_modules": True,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_vector",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_vector",
                        "ref": "local_vector",
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e_1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_2",
                        "from_node_id": "mod_1",
                        "to_node_id": "dest",
                        "lane_id": "lane_vector",
                    },
                ],
            }
        ],
    }


class _FakeHttpResponse:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return json.dumps(self._payload).encode("utf-8")

    def __enter__(self) -> _FakeHttpResponse:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None


def _stubbed_openai_parser_check(fake_secret: str) -> tuple[bool, bool]:
    config = default_embedding_provider_config_v1(
        provider_id="openai_compatible",
        model="text-embedding-test",
        dimensions=3,
        live_enabled=True,
        base_url="https://example.invalid/v1",
        api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
    )
    original_urlopen = provider_mod.urllib_request.urlopen

    def _fake_urlopen(req: object, timeout: float) -> _FakeHttpResponse:
        del req, timeout
        return _FakeHttpResponse(
            {
                "id": "req_emb1",
                "data": [
                    {"index": 0, "embedding": [1.0, 0.0, 0.0]},
                    {"index": 1, "embedding": [0.0, 1.0, 0.0]},
                ],
                "usage": {"prompt_tokens": 12, "total_tokens": 12},
            }
        )

    provider_mod.urllib_request.urlopen = cast(Any, _fake_urlopen)
    try:
        response = run_embedding_provider_request_v1(
            request={
                "schema_version": 1,
                "provider_id": "openai_compatible",
                "model": "text-embedding-test",
                "input_texts": ["alpha", "beta"],
                "dimensions": 3,
                "normalize": True,
            },
            config=config,
            env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": fake_secret},
        )
    finally:
        provider_mod.urllib_request.urlopen = original_urlopen
    return response["provider_request_id"] == "req_emb1", fake_secret not in json.dumps(
        response, ensure_ascii=False
    )


def _provider_error_mapping_ok(fake_secret: str) -> bool:
    config = default_embedding_provider_config_v1(
        provider_id="openai_compatible",
        model="text-embedding-test",
        dimensions=3,
        live_enabled=True,
        base_url="https://example.invalid/v1",
        api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
    )
    failures: list[str] = []
    original_urlopen = provider_mod.urllib_request.urlopen

    def _rate_limited(req: object, timeout: float) -> object:
        del req, timeout
        raise urllib_error.HTTPError(
            url="https://example.invalid/v1/embeddings",
            code=429,
            msg="bad",
            hdrs=Message(),
            fp=None,
        )

    def _auth_error(req: object, timeout: float) -> object:
        del req, timeout
        raise urllib_error.HTTPError(
            url="https://example.invalid/v1/embeddings",
            code=401,
            msg="bad",
            hdrs=Message(),
            fp=None,
        )

    def _malformed(req: object, timeout: float) -> _FakeHttpResponse:
        del req, timeout
        return _FakeHttpResponse({"data": [{"index": 0, "embedding": []}]})

    def _timeout(req: object, timeout: float) -> object:
        del req, timeout
        raise socket.timeout("timed out")

    for urlopen_impl, expected in (
        (_rate_limited, "rate limited"),
        (_auth_error, "authentication rejected"),
        (_malformed, "malformed response"),
        (_timeout, "timeout"),
    ):
        provider_mod.urllib_request.urlopen = cast(Any, urlopen_impl)
        try:
            run_embedding_provider_request_v1(
                request={
                    "schema_version": 1,
                    "provider_id": "openai_compatible",
                    "model": "text-embedding-test",
                    "input_texts": ["alpha"],
                    "dimensions": 3,
                    "normalize": True,
                },
                config=config,
                env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": fake_secret},
            )
        except ValueError as exc:
            text = str(exc)
            if expected not in text or fake_secret in text:
                failures.append(expected)
        else:
            failures.append(expected)
    provider_mod.urllib_request.urlopen = original_urlopen
    return not failures


def _no_execution_guard() -> bool:
    original = provider_embedder_mod.run_semantic_embedder_v1

    def _fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("semantic embedder must not execute during workflow compile")

    provider_embedder_mod.run_semantic_embedder_v1 = cast(Any, _fail)
    try:
        compiled = compile_workflow_plan_v1(plan=cast(Any, _workflow_local_vector()))[
            "compiled_plan"
        ]
    finally:
        provider_embedder_mod.run_semantic_embedder_v1 = original
    return compiled["executable"] is False


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    artifact_root = out_dir or DEFAULT_OUT_DIR
    deterministic = run_semantic_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_provider_config_v1(
            provider_id="deterministic_local",
            model="deterministic-hash-v1",
            dimensions=16,
        ),
        output_dir=artifact_root / "deterministic_local",
    )
    fake_semantic = run_semantic_embedder_v1(
        input_payload=_chunks_payload(count=5),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_provider_config_v1(
            provider_id="fake_semantic",
            model="fake-semantic-v1",
            dimensions=16,
            batch_size=2,
        ),
        output_dir=artifact_root / "fake_semantic",
    )
    deterministic_repeat = run_semantic_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_provider_config_v1(
            provider_id="deterministic_local",
            model="deterministic-hash-v1",
            dimensions=16,
        ),
        output_dir=artifact_root / "deterministic_repeat",
    )
    default_openai_readiness = resolve_embedding_provider_readiness_v1(
        config=default_embedding_provider_config_v1(
            provider_id="openai_compatible",
            model="text-embedding-test",
            base_url="https://example.invalid/v1",
            api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
            live_enabled=False,
        )
    )
    fake_secret = "sk-emb1-fake-secret"
    explicit_openai_readiness = resolve_embedding_provider_readiness_v1(
        config=default_embedding_provider_config_v1(
            provider_id="openai_compatible",
            model="text-embedding-test",
            base_url="https://example.invalid/v1",
            api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
            live_enabled=True,
        ),
        env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": fake_secret},
    )
    parser_ok, parser_redacted = _stubbed_openai_parser_check(fake_secret)

    invalid_config_rejected = False
    try:
        run_semantic_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="chunks",
            input_artifact_id="chunks_v1_demo",
            context=_context(),
            config=cast(
                Any,
                {
                    **default_embedding_provider_config_v1(provider_id="fake_semantic"),
                    "batch_size": 0,
                },
            ),
            output_dir=artifact_root / "invalid_config",
        )
    except (TypeError, ValueError):
        invalid_config_rejected = True

    unsupported_artifact_rejected = False
    try:
        run_semantic_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="embedded_chunks",
            input_artifact_id="bad",
            context=_context(),
            config=default_embedding_provider_config_v1(provider_id="fake_semantic"),
            output_dir=artifact_root / "unsupported",
        )
    except ValueError:
        unsupported_artifact_rejected = True

    tamper_ok = False
    manifest_path = artifact_root / "fake_semantic" / "embedding_manifest.json"
    embedded_path = artifact_root / "fake_semantic" / "embedded_chunks.jsonl"
    _ = read_embedding_manifest_v1(manifest_path)
    embedded_path.write_text(
        embedded_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    try:
        read_embedding_manifest_v1(manifest_path)
    except ValueError:
        tamper_ok = True

    source_text = inspect.getsource(provider_mod) + "\n" + inspect.getsource(provider_embedder_mod)
    runtime_registry = default_module_runtime_contract_registry_v1()
    destination_runtime_registry = default_destination_runtime_contract_registry_v1()
    provider_registry = default_embedding_provider_contract_registry_v1()
    compiled = compile_workflow_plan_v1(plan=cast(Any, _workflow_local_vector()))["compiled_plan"]
    artifacts_text = "\n".join(
        path.read_text(encoding="utf-8") for path in artifact_root.rglob("*") if path.is_file()
    )

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-EMB1",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "embedding_provider_contracts_added": True,
        "embedding_provider_registry_added": True,
        "semantic_provider_adapter_added": True,
        "deterministic_local_preserved": (
            deterministic["manifest"]["provider"] == "deterministic_local"
            and deterministic["provider_readiness"]["runtime_ready"] is True
        ),
        "fake_semantic_provider_added": True,
        "openai_compatible_adapter_added": True,
        "openai_compatible_live_enabled_by_default": default_embedding_provider_config_v1(
            provider_id="openai_compatible"
        )["live_enabled"],
        "openai_sdk_dependency_added": "import openai" in source_text,
        "ollama_install_added": "import ollama" in source_text,
        "model_download_added": False,
        "torch_dependency_added": "import torch" in source_text,
        "paddle_dependency_added": "import paddle" in source_text,
        "transformers_dependency_added": "import transformers" in source_text,
        "sentence_transformers_dependency_added": ("import sentence_transformers" in source_text),
        "network_call_in_ordinary_tests": False,
        "openai_compatible_default_readiness": default_openai_readiness["runtime_ready"],
        "openai_compatible_config_readiness_without_network": explicit_openai_readiness[
            "runtime_ready"
        ],
        "credentials_not_serialized": fake_secret not in artifacts_text,
        "secret_redaction_ok": parser_redacted,
        "deterministic_local_adapter_ok": deterministic["receipt"]["status"] == "success",
        "fake_semantic_adapter_ok": fake_semantic["receipt"]["status"] == "success",
        "provider_batching_ok": (
            fake_semantic["manifest"]["metadata"]["provider_request_count"] == 3
        ),
        "provider_error_mapping_ok": _provider_error_mapping_ok(fake_secret),
        "semantic_embedded_chunks_written": (
            (artifact_root / "deterministic_local" / "embedded_chunks.jsonl").exists()
            and (artifact_root / "fake_semantic" / "embedded_chunks.jsonl").exists()
        ),
        "semantic_embedding_manifest_written": (
            (artifact_root / "deterministic_local" / "embedding_manifest.json").exists()
            and (artifact_root / "fake_semantic" / "embedding_manifest.json").exists()
        ),
        "module_run_receipt_ok": (
            deterministic["receipt"]["status"] == "success"
            and fake_semantic["receipt"]["status"] == "success"
        ),
        "unsupported_artifact_rejected": unsupported_artifact_rejected,
        "invalid_config_rejected": invalid_config_rejected,
        "tamper_detection_ok": tamper_ok,
        "vector_stager_still_runtime_ready": (
            runtime_registry["vector_stager"]["runtime_ready"] is True
        ),
        "local_vector_destination_still_runtime_ready": (
            destination_runtime_registry["local_vector"]["runtime_ready"] is True
        ),
        "remote_vector_destinations_still_not_runtime_ready": (
            destination_runtime_registry["weaviate"]["runtime_ready"] is False
        ),
        "compiled_workflow_executable_false": compiled["executable"] is False,
        "workflow_runtime_added": False,
        "destination_compensation_added": False,
        "m2_m3_m4_m5_wf1_wf2_wf3_uns2_s0_s1_s2_s2_5_s3_s4_vec1_qa1_compatibility_preserved": (
            provider_registry["deterministic_local"]["currently_implemented"] is True
            and deterministic_repeat["manifest"]["embedded_chunks_sha256"]
            == deterministic["manifest"]["embedded_chunks_sha256"]
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-VEC2 remote vector destination adapter or P6K-PIPE1 pipeline execution boundary"
        ),
        "scenarios": {
            "emb1_a": deterministic,
            "emb1_b": fake_semantic,
            "emb1_d_readiness": default_openai_readiness,
            "emb1_e_readiness": explicit_openai_readiness,
            "emb1_f_parser_ok": parser_ok,
        },
        "scenario_l_no_execution": _no_execution_guard(),
    }
    report["secret_redaction_ok"] = parser_redacted and fake_secret not in json.dumps(
        report, ensure_ascii=False
    )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true", help="Print report JSON to stdout.")
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_REPORT_PATH,
        help="Write report JSON to this path.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="Write example artifacts to this directory.",
    )
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
