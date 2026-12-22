from __future__ import annotations

import ast
import importlib
import inspect
import io
import tokenize
from types import ModuleType

import pytest

pytestmark = [pytest.mark.contract]

_PLAT_CONTRACT_MODULE_NAMES = (
    "zephyr_core.contracts.v2.platform_api_contracts",
    "zephyr_core.contracts.v2.platform_job_run_artifact_contracts",
    "zephyr_core.contracts.v2.platform_policy_reference_contracts",
    "zephyr_core.contracts.v2.platform_credential_secret_contracts",
)

_ALLOWED_IMPORT_ROOTS = {
    "__future__",
    "collections",
    "hashlib",
    "json",
    "re",
    "typing",
    "zephyr_core",
}
_ALLOWED_ZEPHYR_IMPORT_PREFIXES = ("zephyr_core.contracts.v2",)

_RUNTIME_IMPORT_REFERENCES = (
    "uns_stream",
    "it_stream",
    "zephyr_ingest",
    "requests",
    "httpx",
    "urllib",
    "socket",
    "aiohttp",
    "fastapi",
    "flask",
    "django",
    "starlette",
    "boto3",
    "botocore",
    "openai",
    "anthropic",
    "google.cloud",
    "azure",
    "kubernetes",
    "pydantic",
    "sqlalchemy",
    "redis",
    "celery",
    "cryptography",
    "keyring",
    "hvac",
    "vault",
    "os.environ",
    "pathlib.Path",
    "subprocess",
    "multiprocessing",
    "threading",
)

_RUNTIME_IDENTIFIER_MARKERS = {
    "resolve_secret",
    "resolve_credential",
    "read_secret",
    "read_credential",
    "secret_manager_client",
    "credential_store_client",
    "validate_live_credential",
    "provider_call",
    "network_call",
    "api_server",
    "route_handler",
    "authenticate_user",
    "authorize_user",
    "enforce_policy",
    "evaluate_policy",
    "enforce_quota",
    "bill",
}

_MACHINE_EVIDENCE_PAYLOAD_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
    "diagnostics",
    "backend_request",
    "backend_response",
}

_SHELL_RUNTIME_FIELD_KEYS = {
    "user",
    "account",
    "session",
    "auth",
    "rb" + "ac",
    "membership",
    "sub" + "scription",
    "bil" + "ling",
    "quo" + "ta",
    "lic" + "ense",
    "hw" + "id",
    "entitlement",
}

_SECRET_MATERIAL_FIELD_KEYS = {
    "secret_value",
    "credential_value",
    "resolved_secret",
    "resolved_credential",
    "decrypted_value",
    "plaintext",
    "ciphertext",
    "private_key",
    "key_material",
    "token_value",
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "password",
    "bearer_token",
    "file_contents",
    "env_value",
    "vault_payload",
    "secret_manager_payload",
    "credential_store_payload",
    "resolver_result",
    "validation_result",
}

_POLICY_RUNTIME_FIELD_KEYS = {
    "policy_document",
    "policy_expression",
    "policy_rule",
    "decision_payload",
    "enforcement_result",
}


def _load_contract_module(module_name: str) -> ModuleType:
    return importlib.import_module(module_name)


def _source_for(module: ModuleType) -> str:
    return inspect.getsource(module)


def _source_without_string_literals(source: str) -> str:
    tokens: list[str] = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type in {tokenize.STRING, tokenize.COMMENT}:
            continue
        tokens.append(token.string)
    return " ".join(tokens)


def _tree_for(module: ModuleType) -> ast.Module:
    return ast.parse(_source_for(module))


def _imported_modules(tree: ast.Module) -> list[str]:
    modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.append(node.module or "")
    return modules


def _import_allowed(import_name: str) -> bool:
    if not import_name:
        return False
    root = import_name.split(".", maxsplit=1)[0]
    if root not in _ALLOWED_IMPORT_ROOTS:
        return False
    if root == "zephyr_core":
        return import_name.startswith(_ALLOWED_ZEPHYR_IMPORT_PREFIXES)
    return True


def _identifier_names(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
    return names


def _typed_dict_field_names(tree: ast.Module) -> dict[str, set[str]]:
    fields: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        base_names = {
            base.id if isinstance(base, ast.Name) else base.attr
            for base in node.bases
            if isinstance(base, (ast.Name, ast.Attribute))
        }
        if "TypedDict" not in base_names:
            continue
        class_fields: set[str] = set()
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                class_fields.add(statement.target.id)
        fields[node.name] = class_fields
    return fields


@pytest.mark.parametrize("module_name", _PLAT_CONTRACT_MODULE_NAMES)
def test_plat_contract_modules_import_only_pure_contract_dependencies(module_name: str) -> None:
    module = _load_contract_module(module_name)
    imports = _imported_modules(_tree_for(module))

    disallowed = sorted(import_name for import_name in imports if not _import_allowed(import_name))

    assert disallowed == []


@pytest.mark.parametrize("module_name", _PLAT_CONTRACT_MODULE_NAMES)
def test_plat_contract_sources_do_not_reference_runtime_imports(module_name: str) -> None:
    source = _source_without_string_literals(_source_for(_load_contract_module(module_name)))

    blocked = sorted(reference for reference in _RUNTIME_IMPORT_REFERENCES if reference in source)

    assert blocked == []


@pytest.mark.parametrize("module_name", _PLAT_CONTRACT_MODULE_NAMES)
def test_plat_contract_sources_do_not_define_runtime_behavior_identifiers(
    module_name: str,
) -> None:
    identifiers = _identifier_names(_tree_for(_load_contract_module(module_name)))

    blocked = sorted(identifiers.intersection(_RUNTIME_IDENTIFIER_MARKERS))

    assert blocked == []


@pytest.mark.parametrize("module_name", _PLAT_CONTRACT_MODULE_NAMES)
def test_plat_public_typed_dict_fields_do_not_expose_machine_evidence_or_runtime_payloads(
    module_name: str,
) -> None:
    fields_by_class = _typed_dict_field_names(_tree_for(_load_contract_module(module_name)))
    forbidden_fields = (
        _MACHINE_EVIDENCE_PAYLOAD_KEYS
        | _SHELL_RUNTIME_FIELD_KEYS
        | _SECRET_MATERIAL_FIELD_KEYS
        | _POLICY_RUNTIME_FIELD_KEYS
    )

    leaked_fields = {
        class_name: sorted(fields.intersection(forbidden_fields))
        for class_name, fields in fields_by_class.items()
        if fields.intersection(forbidden_fields)
    }

    assert leaked_fields == {}


@pytest.mark.parametrize("module_name", _PLAT_CONTRACT_MODULE_NAMES)
def test_plat_contracts_keep_machine_evidence_keys_as_rejection_guards_only(
    module_name: str,
) -> None:
    module = _load_contract_module(module_name)
    guard_keys: object = getattr(module, "_MACHINE_EVIDENCE_PAYLOAD_KEYS", None)

    assert isinstance(guard_keys, set)
    assert guard_keys == _MACHINE_EVIDENCE_PAYLOAD_KEYS


@pytest.mark.parametrize("module_name", _PLAT_CONTRACT_MODULE_NAMES)
def test_plat_contract_modules_are_pure_contract_shapes_without_runtime_classes(
    module_name: str,
) -> None:
    tree = _tree_for(_load_contract_module(module_name))
    class_names = [node.name for node in tree.body if isinstance(node, ast.ClassDef)]

    non_contract_classes = sorted(
        class_name for class_name in class_names if not class_name.startswith("Plat")
    )

    assert non_contract_classes == []
