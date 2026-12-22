from __future__ import annotations

import ast
import hashlib
import re
import stat
import subprocess
from dataclasses import dataclass, replace
from pathlib import Path, PureWindowsPath
from typing import Final, Literal

LegacyNamespace = Literal["p6k", "p45"]
KernelPCurrentRoute = Literal["Kernel-P-Phase6"]
LegacyAssetStatus = Literal[
    "reusable_after_revalidation",
    "historical_only",
    "superseded",
    "delete_candidate",
    "blocking_debt",
]
LegacyReferenceStatus = Literal[
    "route_governance",
    "historical_dependency",
    "compatibility_dependency",
    "blocking_debt",
]
StructuredLegacyReferenceDisposition = Literal[
    "route_governance",
    "historical_dependency",
    "compatibility_dependency",
]
HistoricalTestStatus = Literal[
    "historical_with_current_replacement",
    "historical_diagnostic_only",
]
HistoricalTestNodeStatus = Literal[
    "historical_diagnostic_only",
    "promoted_current_guard",
]

EXPECTED_LEGACY_PATH_COUNT: Final[int] = 483
EXPECTED_LEGACY_PATH_SET_SHA256: Final[str] = (
    "fa5963242798dad6767e23e875020f70a80a5b6e17ae57bdf6d0f07be53b395d"
)
EXPECTED_STATUS_COUNTS: Final[dict[LegacyAssetStatus, int]] = {
    "reusable_after_revalidation": 34,
    "historical_only": 449,
    "superseded": 0,
    "delete_candidate": 0,
    "blocking_debt": 0,
}
EXPECTED_LEGACY_REFERENCE_PATH_COUNT: Final[int] = 742
EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256: Final[str] = (
    "ae65b9d2daecfa7d84ae489389c51c70725b6e89021571e2de4619daaead0d8a"
)
EXPECTED_LEGACY_REFERENCE_STATUS_COUNTS: Final[dict[LegacyReferenceStatus, int]] = {
    "route_governance": 19,
    "historical_dependency": 524,
    "compatibility_dependency": 199,
    "blocking_debt": 0,
}
EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT: Final[int] = 2
EXPECTED_HISTORICAL_TEST_DISPOSITION_COUNT: Final[int] = 37
EXPECTED_HISTORICAL_TEST_NODE_COUNT: Final[int] = 90
EXPECTED_HISTORICAL_TEST_NODE_SET_SHA256: Final[str] = (
    "496e6c5ace45a60ccb2c0f11244be5a097b4fb6ab146647ceac9ec5cf1cabc17"
)
KERNEL_P_CURRENT_ROUTE: Final[KernelPCurrentRoute] = "Kernel-P-Phase6"
KERNEL_P_ROUTE_DECLARATION_PATH: Final[str] = "docs/Idel_kernel/03/P6-MIG01.md"
KERNEL_P_MIG01_HELPER_PATH: Final[str] = (
    "packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_mig01.py"
)
_STRUCTURED_LEGACY_REFERENCE_DISPOSITIONS: Final[
    dict[str, StructuredLegacyReferenceDisposition]
] = {
    "route_governance": "route_governance",
    "historical_dependency": "historical_dependency",
    "compatibility_dependency": "compatibility_dependency",
}
_ROUTE_DECLARATION_PREFIX: Final[str] = "kernel_p_route_declaration_v1:"
_ROUTE_DECLARATION_PREFIX_BYTES: Final[bytes] = _ROUTE_DECLARATION_PREFIX.encode()
_ROUTE_DECLARATION_RE: Final[re.Pattern[str]] = re.compile(
    r"^kernel_p_route_declaration_v1:\s*"
    r"current_route=(?P<current_route>[A-Za-z0-9.-]+);\s*"
    r"legacy_reference_disposition=(?P<disposition>[a-z_]+)$"
)

_P6K_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    r"(^|[/_.-])p6k([/_.-]|$)",
    re.IGNORECASE,
)
_P45_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    r"(^|[/_.-])p45([/_.-]|$)",
    re.IGNORECASE,
)
_P6K_CONTENT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?<![a-z0-9])p6k(?![a-z0-9])",
    re.IGNORECASE,
)
_P45_CONTENT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:(?<![a-z0-9])p4\.5(?![a-z0-9])|(?<![a-z0-9])p45(?![a-z0-9]))",
    re.IGNORECASE,
)
_LEGACY_ROUTE_TOKEN_PATTERN: Final[str] = r"(?:\bp6k(?:\b|[-_./])|\bp4\.5\b|\bp45(?:\b|[-_./]))"
_CURRENT_ROUTE_TOKEN_PATTERN: Final[str] = r"\bkernel-p-phase6\b"
_ROUTE_STATUS_PATTERN: Final[str] = r"(?:current(?:ly)?|active(?:ly)?|accepted)"
_ROUTE_NOUN_PATTERN: Final[str] = r"(?:route|phase|authority|roadmap)"
_ROUTE_OWNER_PATTERN: Final[str] = r"(?:our|this|the\s+project(?:'s)?|project's)"
_ROUTE_COPULA_PATTERN: Final[str] = (
    r"(?:is|remains|becomes|stays|continues\s+(?:as|to\s+be)|serves\s+as|acts\s+as)"
)
_CURRENT_ROUTE_SUBJECT_RE: Final[re.Pattern[str]] = re.compile(
    rf"{_CURRENT_ROUTE_TOKEN_PATTERN}[^.!?;,]{{0,24}}\b{_ROUTE_COPULA_PATTERN}\b"
    rf"[^.!?;,]{{0,48}}\b{_ROUTE_NOUN_PATTERN}\b",
    re.IGNORECASE,
)
_LEGACY_ROUTE_AUTHORITY_RE: Final[re.Pattern[str]] = re.compile(
    (
        rf"{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,48}}"
        rf"\b{_ROUTE_COPULA_PATTERN}\b"
        rf"[^.!?;]{{0,48}}\b{_ROUTE_STATUS_PATTERN}\b"
        rf"[^.!?;]{{0,60}}\b{_ROUTE_NOUN_PATTERN}\b"
        rf"|{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,48}}"
        rf"\b{_ROUTE_COPULA_PATTERN}\b"
        rf"[^.!?;]{{0,48}}\b{_ROUTE_NOUN_PATTERN}\b"
        rf"[^.!?;]{{0,48}}\b{_ROUTE_STATUS_PATTERN}\b"
        rf"|{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,48}}"
        rf"\b{_ROUTE_COPULA_PATTERN}\b[^.!?;]{{0,32}}"
        rf"\b{_ROUTE_OWNER_PATTERN}\b[^.!?;]{{0,16}}\b{_ROUTE_NOUN_PATTERN}\b"
        rf"|{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?]{{0,100}}"
        r"\b(?:it|this(?:\s+(?:route|phase))?)\s+"
        rf"{_ROUTE_COPULA_PATTERN}\b"
        rf"[^.!?;]{{0,48}}\b{_ROUTE_STATUS_PATTERN}\b"
        rf"[^.!?;]{{0,60}}\b{_ROUTE_NOUN_PATTERN}\b"
        r"|\b(?:use|uses|used|choose|chooses|chose|chosen)\b"
        rf"[^.!?;]{{0,60}}{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,24}}"
        r"\bas\b[^.!?;]{0,32}"
        rf"\b(?:{_ROUTE_STATUS_PATTERN}|{_ROUTE_OWNER_PATTERN})\b"
        rf"[^.!?;]{{0,24}}\b{_ROUTE_NOUN_PATTERN}\b"
        r"|\b(?:follow|follows|followed|adopt|adopts|adopted)\b"
        rf"[^.!?;]{{0,60}}{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,24}}"
        rf"\bas\b[^.!?;]{{0,32}}\b{_ROUTE_NOUN_PATTERN}\b"
        rf"|\b{_ROUTE_STATUS_PATTERN}\b[^.!?;]{{0,32}}"
        r"\b(?:follow|follows|followed|adopt|adopts|adopted)\b"
        rf"[^.!?;]{{0,60}}{_LEGACY_ROUTE_TOKEN_PATTERN}"
        rf"|\b{_ROUTE_STATUS_PATTERN}\b"
        rf"[^.!?;]{{0,80}}\b{_ROUTE_NOUN_PATTERN}\b[^.!?;]{{0,120}}"
        rf"\b(?:is|remains|equals|:|=)\s*(?:the\s+)?{_LEGACY_ROUTE_TOKEN_PATTERN}"
    ),
    re.IGNORECASE | re.DOTALL,
)
_DIRECT_ROUTE_AUTHORITY_RE: Final[re.Pattern[str]] = re.compile(
    (
        rf"{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,24}}\b{_ROUTE_COPULA_PATTERN}\b"
        rf"[^.!?;]{{0,24}}\b(?:the|{_ROUTE_OWNER_PATTERN})?\s*{_ROUTE_NOUN_PATTERN}\b"
        r"|\b(?:use|uses|used|choose|chooses|chose|chosen|follow|follows|followed|"
        r"adopt|adopts|adopted)\b"
        rf"[^.!?;]{{0,48}}{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,16}}"
        rf"\bas\s+(?:the\s+)?{_ROUTE_NOUN_PATTERN}\b"
        rf"|\b{_ROUTE_STATUS_PATTERN}\b[^.!?;]{{0,24}}\b{_ROUTE_NOUN_PATTERN}\b"
        rf"[^.!?;]{{0,16}}\bto\s+{_LEGACY_ROUTE_TOKEN_PATTERN}"
    ),
    re.IGNORECASE,
)
_DIRECT_ROUTE_ASSIGNMENT_RE: Final[re.Pattern[str]] = re.compile(
    (
        r"\b(?:make|makes|made)\b"
        rf"[^.!?;]{{0,32}}{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,24}}"
        rf"\b(?:the\s+)?(?:{_ROUTE_STATUS_PATTERN}\s+)?{_ROUTE_NOUN_PATTERN}\b"
        r"|\b(?:promote|promotes|promoted)\b"
        rf"[^.!?;]{{0,32}}{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,24}}"
        rf"\bto\s+(?:the\s+)?(?:{_ROUTE_STATUS_PATTERN}\s+)?{_ROUTE_NOUN_PATTERN}\b"
        r"|\b(?:replace|replaces|replaced)\b"
        rf"[^.!?;]{{0,64}}\bwith\s+{_LEGACY_ROUTE_TOKEN_PATTERN}[^.!?;]{{0,24}}"
        rf"\bas\s+(?:the\s+)?(?:{_ROUTE_STATUS_PATTERN}\s+)?{_ROUTE_NOUN_PATTERN}\b"
        r"|\b(?:change|changes|changed|switch|switches|switched)\b"
        rf"[^.!?;]{{0,32}}\b(?:the\s+)?(?:{_ROUTE_STATUS_PATTERN}\s+)?"
        rf"{_ROUTE_NOUN_PATTERN}\b[^.!?;]{{0,64}}\bto\s+{_LEGACY_ROUTE_TOKEN_PATTERN}"
        rf"|\b(?:use|uses|used)\b[^.!?;]{{0,48}}{_LEGACY_ROUTE_TOKEN_PATTERN}"
        rf"[^.!?;]{{0,24}}"
        rf"\bfor\s+(?:the\s+)?{_ROUTE_STATUS_PATTERN}\s+{_ROUTE_NOUN_PATTERN}\b"
    ),
    re.IGNORECASE,
)
_ROUTE_COMPATIBILITY_QUALIFIER_RE: Final[re.Pattern[str]] = re.compile(
    rf"\b{_ROUTE_NOUN_PATTERN}\b\s+compatibility\s+"
    r"(?:label|fixture|value|identifier|field|token)\b",
    re.IGNORECASE,
)
_DIRECT_ROUTE_NEGATION_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:not|never|neither|no\s+longer|no\s+substitute\s+for|anything\s+but)\b",
    re.IGNORECASE,
)
_LEGACY_ROUTE_TOKEN_RE: Final[re.Pattern[str]] = re.compile(
    _LEGACY_ROUTE_TOKEN_PATTERN,
    re.IGNORECASE,
)
_ROUTE_NOUN_RE: Final[re.Pattern[str]] = re.compile(
    rf"\b{_ROUTE_NOUN_PATTERN}\b",
    re.IGNORECASE,
)
_ROUTE_ACTION_PATTERN: Final[str] = (
    r"(?:use|uses|used|choose|chooses|chose|chosen|follow|follows|followed|"
    r"adopt|adopts|adopted|make|makes|made|promote|promotes|promoted|"
    r"replace|replaces|replaced|change|changes|changed|switch|switches|switched)"
)
_ROUTE_ACTION_AT_START_RE: Final[re.Pattern[str]] = re.compile(
    rf"^{_ROUTE_ACTION_PATTERN}\b",
    re.IGNORECASE,
)
_ROUTE_ACTION_AUXILIARY_PATTERN: Final[str] = (
    r"(?:do|does|did|has|have|had|will|would|shall|should|"
    r"can|could|may|might|must)"
)
_ROUTE_ACTION_NEGATION_PREFIX_PATTERN: Final[str] = (
    rf"(?:{_ROUTE_ACTION_AUXILIARY_PATTERN}\s+not|"
    r"don['’]t|doesn['’]t|didn['’]t|hasn['’]t|haven['’]t|hadn['’]t|"
    r"won['’]t|wouldn['’]t|shan['’]t|shouldn['’]t|can['’]t|couldn['’]t|"
    r"mightn['’]t|mustn['’]t|never|no\s+longer)"
)
_ROUTE_REVERSE_ASSIGNMENT_ACTION_PATTERN: Final[str] = (
    r"(?:set|assign|assigns|assigned|change|changes|changed|"
    r"switch|switches|switched)"
)
_ROUTE_PREDICATE_SUBJECT_PATTERN: Final[str] = (
    rf"(?:it|this(?:\s+(?:route|phase))?|we|{_ROUTE_OWNER_PATTERN})"
)
_ROUTE_PREDICATE_ACTION_PATTERN: Final[str] = (
    rf"(?:{_ROUTE_COPULA_PATTERN}|{_ROUTE_ACTION_PATTERN}|"
    rf"{_ROUTE_REVERSE_ASSIGNMENT_ACTION_PATTERN})"
)
_ROUTE_PREDICATE_ACTION_RE: Final[re.Pattern[str]] = re.compile(
    rf"\b{_ROUTE_PREDICATE_ACTION_PATTERN}\b",
    re.IGNORECASE,
)
_ROUTE_PREDICATE_TEMPORAL_PATTERN: Final[str] = r"(?:then|now|later|subsequently|already|still|yet)"
_ROUTE_PREDICATE_AUXILIARY_COMPONENT_PATTERN: Final[str] = (
    rf"(?:{_ROUTE_ACTION_NEGATION_PREFIX_PATTERN}|"
    rf"{_ROUTE_ACTION_AUXILIARY_PATTERN})"
)
_ROUTE_PREDICATE_AUXILIARY_CHAIN_PATTERN: Final[str] = (
    rf"(?:(?:{_ROUTE_PREDICATE_AUXILIARY_COMPONENT_PATTERN})\s+"
    rf"(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?){{0,2}}"
)
_ROUTE_PREDICATE_SINGLE_AUXILIARY_CHAIN_PATTERN: Final[str] = (
    rf"(?:(?:{_ROUTE_PREDICATE_AUXILIARY_COMPONENT_PATTERN})\s+"
    rf"(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?){{0,1}}"
)
_ROUTE_PREDICATE_CONTRACTED_SUBJECT_AUXILIARY_PATTERN: Final[str] = r"(?:it|we)['’](?:ll|d)"
_ROUTE_PREDICATE_CONTRACTED_SUBJECT_NEGATION_PATTERN: Final[str] = (
    rf"{_ROUTE_PREDICATE_CONTRACTED_SUBJECT_AUXILIARY_PATTERN}\s+not"
)
_ROUTE_PREDICATE_EXPLICIT_SUBJECT_PRELUDE_PATTERN: Final[str] = (
    rf"(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?"
    rf"(?:{_ROUTE_PREDICATE_SUBJECT_PATTERN}\s+"
    rf"(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?"
    rf"{_ROUTE_PREDICATE_AUXILIARY_CHAIN_PATTERN}|"
    rf"{_ROUTE_PREDICATE_CONTRACTED_SUBJECT_AUXILIARY_PATTERN}\s+"
    rf"(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?"
    rf"(?:not\s+(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?)?"
    rf"{_ROUTE_PREDICATE_SINGLE_AUXILIARY_CHAIN_PATTERN})"
)
_ROUTE_PREDICATE_IMPLICIT_SUBJECT_PRELUDE_PATTERN: Final[str] = (
    rf"(?:{_ROUTE_PREDICATE_TEMPORAL_PATTERN}\s+)?"
    rf"{_ROUTE_PREDICATE_AUXILIARY_CHAIN_PATTERN}"
)
_ROUTE_PREDICATE_PRELUDE_PATTERN: Final[str] = (
    rf"(?:{_ROUTE_PREDICATE_EXPLICIT_SUBJECT_PRELUDE_PATTERN}|"
    rf"{_ROUTE_PREDICATE_IMPLICIT_SUBJECT_PRELUDE_PATTERN})"
)
_ROUTE_PREDICATE_COORDINATOR_RE: Final[re.Pattern[str]] = re.compile(
    (
        r"(?:,\s*)?\b(?:(?<!anything )but|however|while|whereas|although|though|"
        r"because)\b"
        r"|(?:,\s*)?\byet\b"
        rf"(?=\s+{_ROUTE_PREDICATE_EXPLICIT_SUBJECT_PRELUDE_PATTERN}"
        rf"{_ROUTE_PREDICATE_ACTION_PATTERN}\b)"
        r"|(?:,\s*)?\band\b"
        rf"(?=\s+{_ROUTE_PREDICATE_PRELUDE_PATTERN}"
        rf"{_ROUTE_PREDICATE_ACTION_PATTERN}\b)"
        rf"|,\s*(?={_ROUTE_PREDICATE_PRELUDE_PATTERN}"
        rf"{_ROUTE_PREDICATE_ACTION_PATTERN}\b)"
    ),
    re.IGNORECASE,
)
_ROUTE_IMPLICIT_SUBJECT_YET_COORDINATOR_RE: Final[re.Pattern[str]] = re.compile(
    (
        r"(?:,\s*)?\byet\b"
        rf"(?=\s+{_ROUTE_PREDICATE_IMPLICIT_SUBJECT_PRELUDE_PATTERN}"
        rf"{_ROUTE_PREDICATE_ACTION_PATTERN}\b)"
    ),
    re.IGNORECASE,
)
_NEGATED_ROUTE_ACTION_RE: Final[re.Pattern[str]] = re.compile(
    rf"\b{_ROUTE_ACTION_NEGATION_PREFIX_PATTERN}"
    rf"[^.!?;]{{0,40}}\b{_ROUTE_ACTION_PATTERN}\b",
    re.IGNORECASE,
)
_NEGATED_ROUTE_ASSIGNMENT_PREFIX_RE: Final[re.Pattern[str]] = re.compile(
    rf"\b(?:{_ROUTE_ACTION_NEGATION_PREFIX_PATTERN}|"
    rf"{_ROUTE_PREDICATE_CONTRACTED_SUBJECT_NEGATION_PATTERN})"
    rf"[^.!?;]{{0,32}}\b{_ROUTE_REVERSE_ASSIGNMENT_ACTION_PATTERN}"
    r"\b[^.!?;]{0,32}$",
    re.IGNORECASE,
)
_ROUTE_CLAUSE_BOUNDARY_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:[!?;\r\n]+|(?<!\d)\.(?!\d)|(?<!anything )\bbut\b|\bhowever\b)",
    re.IGNORECASE,
)
_EXPECTED_INVENTORY_SHA_RE: Final[re.Pattern[str]] = re.compile(
    r"(EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256: Final\[str\] = \(\n\s*\")"
    r"[0-9a-f]{64}(\")"
)
_RECORDED_INVENTORY_SHA_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<prefix>legacy_reference_inventory_sha256:\s*)"
    r"(?P<sha256>[0-9a-f]{64})"
)
_TEXT_SOURCE_SUFFIXES: Final[frozenset[str]] = frozenset(
    {
        ".bat",
        ".cfg",
        ".example",
        ".ini",
        ".json",
        ".md",
        ".mk",
        ".ps1",
        ".py",
        ".pyi",
        ".rst",
        ".sh",
        ".toml",
        ".txt",
        ".yaml",
        ".yml",
    }
)
_HISTORICAL_P45_PATHS: Final[frozenset[str]] = frozenset(
    {
        "packages/zephyr-ingest/src/zephyr_ingest/tests/test_p45_closeout_audit.py",
        "validation/p45_closeout_exit_matrix.json",
    }
)


@dataclass(frozen=True, slots=True)
class LegacyAssetEntry:
    path: str
    namespace: LegacyNamespace
    status: LegacyAssetStatus
    owner: str
    current_capability: str
    evidence_role: str
    runtime_evidence: bool
    reason: str

    def to_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "namespace": self.namespace,
            "status": self.status,
            "owner": self.owner,
            "current_capability": self.current_capability,
            "evidence_role": self.evidence_role,
            "runtime_evidence": self.runtime_evidence,
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class GovernanceSurface:
    surface: str
    owner: str
    current_status: str
    phase6_closure: str

    def to_dict(self) -> dict[str, str]:
        return {
            "surface": self.surface,
            "owner": self.owner,
            "current_status": self.current_status,
            "phase6_closure": self.phase6_closure,
        }


@dataclass(frozen=True, slots=True)
class CapabilityCoverage:
    capability: str
    current_test_surface: str
    evidence_tier: str
    phase6_closure: str

    def to_dict(self) -> dict[str, str]:
        return {
            "capability": self.capability,
            "current_test_surface": self.current_test_surface,
            "evidence_tier": self.evidence_tier,
            "phase6_closure": self.phase6_closure,
        }


@dataclass(frozen=True, slots=True)
class KernelPRouteDeclaration:
    current_route: KernelPCurrentRoute
    legacy_reference_disposition: StructuredLegacyReferenceDisposition

    def to_dict(self) -> dict[str, str]:
        return {
            "current_route": self.current_route,
            "legacy_reference_disposition": self.legacy_reference_disposition,
        }


@dataclass(frozen=True, slots=True)
class KernelPRouteDeclarationOccurrence:
    path: str
    declaration: KernelPRouteDeclaration

    def to_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "declaration": self.declaration.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class LegacyContentReference:
    path: str
    namespaces: tuple[LegacyNamespace, ...]
    status: LegacyReferenceStatus
    reference_sha256: str
    owner: str
    current_role: str
    runtime_evidence: bool
    reason: str
    route_language_diagnostic: bool = False
    route_declaration: KernelPRouteDeclaration | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "namespaces": list(self.namespaces),
            "status": self.status,
            "reference_sha256": self.reference_sha256,
            "owner": self.owner,
            "current_role": self.current_role,
            "runtime_evidence": self.runtime_evidence,
            "reason": self.reason,
            "route_language_diagnostic": self.route_language_diagnostic,
            "route_declaration": (
                None if self.route_declaration is None else self.route_declaration.to_dict()
            ),
        }


@dataclass(frozen=True, slots=True)
class HistoricalTestDisposition:
    path: str
    status: HistoricalTestStatus
    capability: str
    replacement_tests: tuple[str, ...]
    reason: str

    def to_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "status": self.status,
            "capability": self.capability,
            "replacement_tests": list(self.replacement_tests),
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class HistoricalTestNodeDisposition:
    node_id: str
    path: str
    test_name: str
    status: HistoricalTestNodeStatus
    capability: str
    replacement_test_nodes: tuple[str, ...]
    reason: str

    def to_dict(self) -> dict[str, object]:
        return {
            "node_id": self.node_id,
            "path": self.path,
            "test_name": self.test_name,
            "status": self.status,
            "capability": self.capability,
            "replacement_test_nodes": list(self.replacement_test_nodes),
            "reason": self.reason,
        }


GOVERNANCE_SURFACES: Final[tuple[GovernanceSurface, ...]] = (
    GovernanceSurface(
        surface="root_and_package_agents",
        owner="repository_and_package_maintainers",
        current_status="Kernel-P-Phase6 route authority",
        phase6_closure="MIG01",
    ),
    GovernanceSurface(
        surface="makefile_auth_targets",
        owner="repository_build",
        current_status="canonical auth-* targets with explicit legacy aliases",
        phase6_closure="MIG01",
    ),
    GovernanceSurface(
        surface="pytest_auth_markers",
        owner="repository_testing",
        current_status="capability-based auth tiers",
        phase6_closure="MIG01",
    ),
    GovernanceSurface(
        surface="github_actions",
        owner="repository_ci",
        current_status="Linux portable/default coverage only",
        phase6_closure="Q06 and OPS01",
    ),
    GovernanceSurface(
        surface="legacy_p6k_docs_validation_tools_tests",
        owner="repository_governance",
        current_status="historical and opt-in only",
        phase6_closure="MIG01",
    ),
    GovernanceSurface(
        surface="legacy_p45_authenticity_substrate",
        owner="zephyr-ingest testing",
        current_status="active compatibility paths behind current auth tiers",
        phase6_closure="C01, Q05, Q06, and MATRIX-CLOSE",
    ),
    GovernanceSurface(
        surface="generated_and_temporary_outputs",
        owner="test_or_validation_invocation",
        current_status="ignored non-source state",
        phase6_closure="MIG01",
    ),
    GovernanceSurface(
        surface="external_corpora",
        owner="Kernel-P-Phase6-DATA01",
        current_status="unregistered local imports are quarantined",
        phase6_closure="DATA01",
    ),
)

CAPABILITY_COVERAGE: Final[tuple[CapabilityCoverage, ...]] = (
    CapabilityCoverage(
        capability="phase1_local_runtime_spine",
        current_test_surface="test_phase1_runtime_spine_integration.py",
        evidence_tier="portable representative runtime",
        phase6_closure="R01 and R02",
    ),
    CapabilityCoverage(
        capability="phase2_uns_representative_runtime",
        current_test_surface="test_phase2_uns_representative_runtime.py",
        evidence_tier="portable representative runtime",
        phase6_closure="Q01-Q04, R01, and R02",
    ),
    CapabilityCoverage(
        capability="phase3_it_representative_runtime",
        current_test_surface="test_phase3_it_representative_runtime.py",
        evidence_tier="portable representative runtime",
        phase6_closure="Q05, R01, and R02",
    ),
    CapabilityCoverage(
        capability="phase4_ingest_and_delivery",
        current_test_surface="test_p4*.py and test_p4a*.py focused suites",
        evidence_tier="portable local/operator runtime",
        phase6_closure="Q05, Q06, R01, and R02",
    ),
    CapabilityCoverage(
        capability="phase5_document_intelligence",
        current_test_surface="test_p5_document_intelligence_representative_runtime.py",
        evidence_tier="portable candidate/evidence runtime",
        phase6_closure="Q01-Q04 and R01",
    ),
    CapabilityCoverage(
        capability="retained_connector_contracts",
        current_test_surface="current source and destination focused suites",
        evidence_tier="portable contract and bounded behavior",
        phase6_closure="C01, Q05, Q06, and MATRIX-CLOSE",
    ),
    CapabilityCoverage(
        capability="connector_authenticity",
        current_test_surface="legacy-named test_p45_* files selected by auth_* markers",
        evidence_tier="contract/local-real/service-live/SaaS-live/recovery tiers",
        phase6_closure="C01, Q05, Q06, and MATRIX-CLOSE",
    ),
    CapabilityCoverage(
        capability="legacy_p6k_audits",
        current_test_surface="test_p6k_* files behind --include-legacy-audits",
        evidence_tier="historical report audit only",
        phase6_closure="none; never runtime evidence",
    ),
)

_P6K_TEST_ROOT: Final[str] = "packages/zephyr-ingest/src/zephyr_ingest/tests"
_INGEST_TEST_ROOT: Final[str] = "packages/zephyr-ingest/src/zephyr_ingest/tests"
_UNS_TEST_ROOT: Final[str] = "packages/uns-stream/src/uns_stream/tests"
_CORE_TEST_ROOT: Final[str] = "packages/zephyr-core/src/zephyr_core/tests"
_CURRENT_BOUNDARY_GUARD_TEST: Final[str] = (
    f"{_INGEST_TEST_ROOT}/test_kernel_p_repository_boundary_guards.py"
)


def _historical_test(
    name: str,
    *,
    capability: str,
    replacements: tuple[str, ...] = (),
) -> HistoricalTestDisposition:
    status: HistoricalTestStatus = (
        "historical_with_current_replacement" if replacements else "historical_diagnostic_only"
    )
    reason = (
        "current capability coverage is owned by the listed current tests"
        if replacements
        else "historical repository diagnostic/report test; no current runtime claim retained"
    )
    return HistoricalTestDisposition(
        path=f"{_P6K_TEST_ROOT}/{name}",
        status=status,
        capability=capability,
        replacement_tests=replacements,
        reason=reason,
    )


HISTORICAL_TEST_DISPOSITIONS: Final[tuple[HistoricalTestDisposition, ...]] = (
    _historical_test(
        "test_p6k_arch1_repository_package_map_audit.py",
        capability="historical_repository_architecture_report",
    ),
    _historical_test(
        "test_p6k_arch2_tools_validation_lifecycle_audit.py",
        capability="historical_tools_validation_report",
    ),
    _historical_test(
        "test_p6k_arch3_artifact_quarantine_plan_audit.py",
        capability="historical_artifact_quarantine_plan",
    ),
    _historical_test(
        "test_p6k_arch3_move0_validation_local_only_audit.py",
        capability="historical_validation_quarantine_report",
    ),
    _historical_test(
        "test_p6k_arch3_move1_historical_tools_audit.py",
        capability="historical_tool_quarantine_report",
    ),
    _historical_test(
        "test_p6k_arch6_codex_output_budget_audit.py",
        capability="historical_codex_output_policy",
    ),
    _historical_test(
        "test_p6k_ch1_chunking_strategy_registry_audit.py",
        capability="chunking_strategy_registry",
        replacements=(f"{_UNS_TEST_ROOT}/test_chunking_strategy_registry.py",),
    ),
    _historical_test(
        "test_p6k_emb1_semantic_embedding_provider_adapter_audit.py",
        capability="semantic_embedding_provider",
        replacements=(
            f"{_UNS_TEST_ROOT}/test_embedding_providers.py",
            f"{_UNS_TEST_ROOT}/test_semantic_provider_embedder.py",
        ),
    ),
    _historical_test(
        "test_p6k_m1_diagnose_fapiao3.py",
        capability="historical_partition_diagnostic",
    ),
    _historical_test(
        "test_p6k_m1_enhanced_partition_benchmark.py",
        capability="historical_partition_benchmark",
    ),
    _historical_test(
        "test_p6k_m4_contract_alignment_audit.py",
        capability="cross_package_contract_alignment",
        replacements=(f"{_CORE_TEST_ROOT}/test_contract_alignment.py",),
    ),
    _historical_test(
        "test_p6k_m5_planning_gate_audit.py",
        capability="planning_contracts",
        replacements=(
            f"{_CORE_TEST_ROOT}/test_planning_contracts.py",
            f"{_CORE_TEST_ROOT}/test_planning_runtime_readiness.py",
        ),
    ),
    _historical_test(
        "test_p6k_model1_fix0_legacy_qa1_model_contract_audit.py",
        capability="model_provider_contracts",
        replacements=(f"{_CORE_TEST_ROOT}/test_model_provider_contracts.py",),
    ),
    _historical_test(
        "test_p6k_ocr1_paddle_failure_diag.py",
        capability="historical_paddle_failure_diagnostic",
    ),
    _historical_test(
        "test_p6k_ocr1_paddle_vs_tesseract_benchmark.py",
        capability="ocr_benchmark_contract",
        replacements=(f"{_INGEST_TEST_ROOT}/test_p5_q01_ocr_benchmark.py",),
    ),
    _historical_test(
        "test_p6k_ocr1_runtime_diag.py",
        capability="paddleocr_candidate_runtime",
        replacements=(
            f"{_INGEST_TEST_ROOT}/test_p5_g02_paddleocr_candidate.py",
            f"{_UNS_TEST_ROOT}/test_p5_paddleocr_candidate.py",
        ),
    ),
    _historical_test(
        "test_p6k_pipe1_local_pipeline_execution_audit.py",
        capability="local_pipeline_execution",
        replacements=(f"{_INGEST_TEST_ROOT}/test_local_pipeline_executor.py",),
    ),
    _historical_test(
        "test_p6k_pipe2_plan_to_pipeline_bridge_audit.py",
        capability="plan_to_pipeline_bridge",
        replacements=(f"{_INGEST_TEST_ROOT}/test_plan_to_pipeline_bridge_execution.py",),
    ),
    _historical_test(
        "test_p6k_pipe3_controlled_workflow_runner_audit.py",
        capability="controlled_workflow_runner",
        replacements=(f"{_INGEST_TEST_ROOT}/test_controlled_workflow_runner.py",),
    ),
    _historical_test(
        "test_p6k_pipe4_workflow_run_replay_audit.py",
        capability="workflow_replay",
        replacements=(f"{_INGEST_TEST_ROOT}/test_workflow_replay_runner.py",),
    ),
    _historical_test(
        "test_p6k_pipe5_artifact_registry_lineage_audit.py",
        capability="artifact_registry_and_lineage",
        replacements=(
            f"{_INGEST_TEST_ROOT}/test_artifact_registry_store.py",
            f"{_INGEST_TEST_ROOT}/test_run_lineage_indexer.py",
        ),
    ),
    _historical_test(
        "test_p6k_pipe6_failure_retry_classification_audit.py",
        capability="failure_retry_classification",
        replacements=(
            f"{_INGEST_TEST_ROOT}/test_failure_retry_classifier.py",
            f"{_INGEST_TEST_ROOT}/test_failure_retry_store.py",
        ),
    ),
    _historical_test(
        "test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py",
        capability="mixed_repository_boundary_cleanup",
        replacements=(_CURRENT_BOUNDARY_GUARD_TEST,),
    ),
    _historical_test(
        "test_p6k_qa1_fix1_p2_maintainability_cleanup_audit.py",
        capability="mixed_repository_maintainability_cleanup",
        replacements=(_CURRENT_BOUNDARY_GUARD_TEST,),
    ),
    _historical_test(
        "test_p6k_qa1_repository_architecture_debt_audit.py",
        capability="historical_repository_debt_report",
    ),
    _historical_test(
        "test_p6k_src1_source_artifact_runtime_audit.py",
        capability="source_artifact_runtime",
        replacements=(f"{_INGEST_TEST_ROOT}/test_source_artifact_runtime.py",),
    ),
    _historical_test(
        "test_p6k_src2_local_file_partition_boundary_audit.py",
        capability="local_file_partition_pipeline",
        replacements=(f"{_INGEST_TEST_ROOT}/test_src2_file_to_pipeline_integration.py",),
    ),
    _historical_test(
        "test_p6k_uns2_s0_s1_module_runtime_boundary_audit.py",
        capability="module_runtime_boundary",
        replacements=(
            f"{_CORE_TEST_ROOT}/test_module_runtime_contracts.py",
            f"{_CORE_TEST_ROOT}/test_module_placement_contracts.py",
        ),
    ),
    _historical_test(
        "test_p6k_uns2_s2_5_core_uns_boundary_audit.py",
        capability="core_uns_ownership_boundary",
        replacements=(f"{_CORE_TEST_ROOT}/test_module_placement_contracts.py",),
    ),
    _historical_test(
        "test_p6k_uns2_s2_rule_based_chunker_audit.py",
        capability="rule_based_chunker",
        replacements=(f"{_UNS_TEST_ROOT}/test_rule_based_chunker.py",),
    ),
    _historical_test(
        "test_p6k_uns2_s3_deterministic_local_embedder_audit.py",
        capability="deterministic_embedder",
        replacements=(f"{_UNS_TEST_ROOT}/test_deterministic_embedder.py",),
    ),
    _historical_test(
        "test_p6k_uns2_s4_vector_stager_audit.py",
        capability="vector_stager",
        replacements=(f"{_UNS_TEST_ROOT}/test_vector_stager.py",),
    ),
    _historical_test(
        "test_p6k_vec1_local_vector_destination_audit.py",
        capability="local_vector_destination",
        replacements=(f"{_INGEST_TEST_ROOT}/test_local_vector_destination.py",),
    ),
    _historical_test(
        "test_p6k_vec2_remote_vector_destination_adapter_audit.py",
        capability="remote_vector_destination",
        replacements=(f"{_INGEST_TEST_ROOT}/test_remote_vector_destination.py",),
    ),
    _historical_test(
        "test_p6k_wf1_workflow_planning_audit.py",
        capability="workflow_planning",
        replacements=(
            f"{_CORE_TEST_ROOT}/test_workflow_contracts.py",
            f"{_CORE_TEST_ROOT}/test_workflow_dry_run.py",
        ),
    ),
    _historical_test(
        "test_p6k_wf2_workflow_compile_audit.py",
        capability="workflow_compile",
        replacements=(
            f"{_CORE_TEST_ROOT}/test_workflow_compile.py",
            f"{_CORE_TEST_ROOT}/test_workflow_compile_contracts.py",
        ),
    ),
    _historical_test(
        "test_p6k_wf3_runtime_readiness_audit.py",
        capability="workflow_runtime_readiness",
        replacements=(
            f"{_CORE_TEST_ROOT}/test_workflow_runtime_readiness.py",
            f"{_CORE_TEST_ROOT}/test_runtime_readiness.py",
        ),
    ),
)

_PROMOTED_HISTORICAL_TEST_NODE_REPLACEMENTS: Final[dict[str, str]] = {
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py"
        "::test_dump_partition_artifacts_uses_flow_adapter_hook"
    ): f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_dump_partition_artifacts_uses_flow_adapter_hook",
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py"
        "::test_it_flow_artifact_adapter_lazy_import"
    ): (f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_it_flow_artifact_adapter_remains_lazily_imported"),
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py"
        "::test_representative_smoke_no_longer_imports_test_helpers"
    ): (f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_representative_smoke_does_not_import_test_helpers"),
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py"
        "::test_ci_uses_lean_install_target"
    ): f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_ci_uses_lean_install_target",
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix1_p2_maintainability_cleanup_audit.py"
        "::test_fix1_active_docs_root_is_cleaned"
    ): f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_active_docs_root_excludes_transcript_residue",
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix1_p2_maintainability_cleanup_audit.py"
        "::test_fix1_spec_registry_uses_neutral_example_path"
    ): f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_spec_registry_uses_neutral_example_path",
    (
        f"{_P6K_TEST_ROOT}/test_p6k_qa1_fix1_p2_maintainability_cleanup_audit.py"
        "::test_fix1_makefile_exposes_pytest_cleanup_target"
    ): f"{_CURRENT_BOUNDARY_GUARD_TEST}::test_makefile_exposes_pytest_cleanup_target",
}


def _normalize_path(path: str) -> str:
    normalized = path.replace("\\", "/").strip()
    if not normalized or normalized.startswith("/") or "/../" in f"/{normalized}/":
        raise ValueError("legacy asset path must be a non-empty repository-relative path")
    return normalized


def _validate_source_truth_path(path: str) -> str:
    windows_path = PureWindowsPath(path)
    if (
        not path
        or "\x00" in path
        or path.startswith("/")
        or bool(windows_path.drive)
        or bool(windows_path.root)
        or any(part == ".." for part in path.split("/"))
        or any(part == ".." for part in windows_path.parts)
    ):
        raise ValueError("source-truth path must be an exact repository-relative Git path")
    return path


def _resolve_source_truth_file(*, repo_root: Path, path: str) -> Path | None:
    validated_path = _validate_source_truth_path(path)
    candidate = repo_root / validated_path
    try:
        candidate_status = candidate.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ValueError(f"unable to inspect source-truth path: {path}") from exc
    if stat.S_ISLNK(candidate_status.st_mode):
        raise ValueError(f"source-truth path must not be a symbolic link: {path}")
    if not stat.S_ISREG(candidate_status.st_mode):
        return None
    try:
        resolved_root = repo_root.resolve(strict=True)
        resolved_candidate = candidate.resolve(strict=True)
    except OSError as exc:
        raise ValueError(f"unable to resolve source-truth path: {path}") from exc
    if not resolved_candidate.is_relative_to(resolved_root):
        raise ValueError(f"source-truth path escapes repository root: {path}")
    return resolved_candidate


def legacy_namespace(path: str) -> LegacyNamespace | None:
    normalized = _normalize_path(path)
    if _P6K_TOKEN_RE.search(normalized):
        return "p6k"
    if _P45_TOKEN_RE.search(normalized):
        return "p45"
    return None


def _content_namespaces(content: str) -> tuple[LegacyNamespace, ...]:
    namespaces: list[LegacyNamespace] = []
    if _P6K_CONTENT_RE.search(content):
        namespaces.append("p6k")
    if _P45_CONTENT_RE.search(content):
        namespaces.append("p45")
    return tuple(namespaces)


def legacy_reference_content_sha256(*, path: str, content: str) -> str:
    normalized_path = _normalize_path(path)
    normalized = content.replace("\r\n", "\n").replace("\r", "\n")
    if normalized_path == KERNEL_P_MIG01_HELPER_PATH:
        normalized = _EXPECTED_INVENTORY_SHA_RE.sub(r"\1<pinned-inventory-sha>\2", normalized)
    if normalized_path == KERNEL_P_ROUTE_DECLARATION_PATH:
        normalized = _RECORDED_INVENTORY_SHA_RE.sub(
            r"\g<prefix><pinned-inventory-sha>",
            normalized,
        )
    payload = normalized.encode()
    return hashlib.sha256(payload).hexdigest()


def recorded_legacy_reference_inventory_sha256_values(content: str) -> tuple[str, ...]:
    normalized = content.replace("\r\n", "\n").replace("\r", "\n")
    return tuple(match.group("sha256") for match in _RECORDED_INVENTORY_SHA_RE.finditer(normalized))


def validate_recorded_legacy_reference_inventory_sha256(content: str) -> None:
    values = recorded_legacy_reference_inventory_sha256_values(content)
    if len(values) != EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT:
        raise ValueError(
            "recorded legacy reference inventory digest count drift: "
            f"expected {EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT}, "
            f"got {len(values)}"
        )
    mismatched = tuple(
        value for value in values if value != EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256
    )
    if mismatched:
        raise ValueError(
            "recorded legacy reference inventory digest mismatch: "
            f"expected {EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256}, "
            f"got {', '.join(mismatched)}"
        )


def parse_kernel_p_route_declaration(content: str) -> KernelPRouteDeclaration | None:
    declaration_lines = tuple(
        normalized_line
        for line in content.replace("\r\n", "\n").replace("\r", "\n").splitlines()
        if (normalized_line := line.strip().lstrip("\ufeff").strip()).startswith(
            _ROUTE_DECLARATION_PREFIX
        )
    )
    if not declaration_lines:
        return None
    if len(declaration_lines) != 1:
        raise ValueError("exactly one Kernel-P route declaration is allowed")

    match = _ROUTE_DECLARATION_RE.fullmatch(declaration_lines[0])
    if match is None:
        raise ValueError("Kernel-P route declaration is malformed")
    if match.group("current_route") != KERNEL_P_CURRENT_ROUTE:
        raise ValueError(
            f"current route must be {KERNEL_P_CURRENT_ROUTE}, got {match.group('current_route')}"
        )
    disposition = _STRUCTURED_LEGACY_REFERENCE_DISPOSITIONS.get(match.group("disposition"))
    if disposition is None:
        raise ValueError("legacy reference disposition is not recognized")
    return KernelPRouteDeclaration(
        current_route=KERNEL_P_CURRENT_ROUTE,
        legacy_reference_disposition=disposition,
    )


def _route_match_clause(
    content: str,
    match: re.Match[str],
) -> tuple[int, str]:
    clause_start = 0
    for boundary in _ROUTE_CLAUSE_BOUNDARY_RE.finditer(content, 0, match.start()):
        clause_start = boundary.end()
    next_boundary = _ROUTE_CLAUSE_BOUNDARY_RE.search(content, match.end())
    clause_end = next_boundary.start() if next_boundary is not None else len(content)
    return clause_start, content[clause_start:clause_end]


def _match_targets_route_compatibility_object(
    *,
    clause_start: int,
    clause: str,
    route_match: re.Match[str],
) -> bool:
    route_nouns = tuple(_ROUTE_NOUN_RE.finditer(route_match.group()))
    if not route_nouns:
        return False
    route_noun = route_nouns[-1]
    route_noun_start = route_match.start() + route_noun.start()
    route_noun_end = route_match.start() + route_noun.end()
    for qualifier in _ROUTE_COMPATIBILITY_QUALIFIER_RE.finditer(clause):
        qualifier_start = clause_start + qualifier.start()
        qualifier_end = clause_start + qualifier.end()
        if qualifier_start < route_noun_end and qualifier_end > route_noun_start:
            return True
    return False


def _route_predicate_coordinator_matches(
    value: str,
    start: int = 0,
    end: int | None = None,
) -> tuple[re.Match[str], ...]:
    stop = len(value) if end is None else end
    base_matches = tuple(_ROUTE_PREDICATE_COORDINATOR_RE.finditer(value, start, stop))
    matches_by_span = {match.span(): match for match in base_matches}
    for match in _ROUTE_IMPLICIT_SUBJECT_YET_COORDINATOR_RE.finditer(
        value,
        start,
        stop,
    ):
        predicate_start = start
        for boundary in _ROUTE_CLAUSE_BOUNDARY_RE.finditer(
            value,
            start,
            match.start(),
        ):
            predicate_start = boundary.end()
        for coordinator in base_matches:
            if predicate_start <= coordinator.start() < match.start():
                predicate_start = max(predicate_start, coordinator.end())
        if (
            _ROUTE_PREDICATE_ACTION_RE.search(
                value,
                predicate_start,
                match.start(),
            )
            is not None
        ):
            matches_by_span[match.span()] = match
    return tuple(
        match
        for _, match in sorted(
            matches_by_span.items(),
            key=lambda item: item[0],
        )
    )


def _route_predicate_segment(route_match: re.Match[str]) -> str:
    matched = route_match.group()
    route_nouns = tuple(_ROUTE_NOUN_RE.finditer(matched))
    if not route_nouns:
        return matched
    route_noun = route_nouns[-1]
    predicate_start = 0
    for boundary in _ROUTE_CLAUSE_BOUNDARY_RE.finditer(
        matched,
        0,
        route_noun.start(),
    ):
        predicate_start = boundary.end()
    for coordinator in _route_predicate_coordinator_matches(
        matched,
        0,
        route_noun.start(),
    ):
        predicate_start = max(predicate_start, coordinator.end())
    return matched[predicate_start : route_noun.end()]


def _route_assignment_prefix_segment(prefix: str) -> str:
    predicate_start = 0
    for coordinator in _route_predicate_coordinator_matches(prefix):
        predicate_start = coordinator.end()
    return prefix[predicate_start:]


def _route_match_rebinds_before_legacy_target(route_match: re.Match[str]) -> bool:
    matched = route_match.group()
    action = _ROUTE_ACTION_AT_START_RE.match(matched)
    if action is None:
        return False
    legacy_target = _LEGACY_ROUTE_TOKEN_RE.search(matched, action.end())
    if legacy_target is None:
        return False
    return (
        next(
            iter(
                _route_predicate_coordinator_matches(
                    matched,
                    action.end(),
                    legacy_target.start(),
                )
            ),
            None,
        )
        is not None
    )


def _route_match_is_negated(
    *,
    clause_start: int,
    clause: str,
    route_match: re.Match[str],
) -> bool:
    matched = route_match.group()
    relative_match_start = route_match.start() - clause_start
    action = _ROUTE_ACTION_AT_START_RE.match(matched)
    if action is not None:
        action_end = relative_match_start + action.end()
        if any(
            negated_action.end() == action_end
            for negated_action in _NEGATED_ROUTE_ACTION_RE.finditer(clause)
        ):
            return True
    elif _NEGATED_ROUTE_ASSIGNMENT_PREFIX_RE.search(
        _route_assignment_prefix_segment(clause[:relative_match_start])
    ):
        return True
    return _DIRECT_ROUTE_NEGATION_RE.search(_route_predicate_segment(route_match)) is not None


def _route_match_binds_current_subject(route_match: re.Match[str]) -> bool:
    return _CURRENT_ROUTE_SUBJECT_RE.search(_route_predicate_segment(route_match)) is not None


def diagnose_unqualified_legacy_route_claim(content: str) -> bool:
    """Return a best-effort prose diagnostic; never use this as route authority."""
    normalized = content.replace("\r\n", "\n").replace("\r", "\n")
    for route_pattern in (_DIRECT_ROUTE_AUTHORITY_RE, _DIRECT_ROUTE_ASSIGNMENT_RE):
        for match in route_pattern.finditer(normalized):
            clause_start, clause = _route_match_clause(normalized, match)
            if _route_match_rebinds_before_legacy_target(match):
                continue
            if _route_match_binds_current_subject(match):
                continue
            if _match_targets_route_compatibility_object(
                clause_start=clause_start,
                clause=clause,
                route_match=match,
            ):
                continue
            if _route_match_is_negated(
                clause_start=clause_start,
                clause=clause,
                route_match=match,
            ):
                continue
            return True
    for match in _LEGACY_ROUTE_AUTHORITY_RE.finditer(normalized):
        clause_start, clause = _route_match_clause(normalized, match)
        if _route_match_binds_current_subject(match):
            continue
        if _match_targets_route_compatibility_object(
            clause_start=clause_start,
            clause=clause,
            route_match=match,
        ):
            continue
        if _route_match_is_negated(
            clause_start=clause_start,
            clause=clause,
            route_match=match,
        ):
            continue
        return True
    return False


def _is_route_governance_path(path: str) -> bool:
    return (
        path == "AGENTS.md"
        or path.endswith("/AGENTS.md")
        or path in {"Makefile", "conftest.py", "pyproject.toml"}
        or path.startswith("docs/Idel_kernel/")
        or path
        in {
            ("packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_mig01.py"),
            ("packages/zephyr-ingest/src/zephyr_ingest/tests/test_kernel_p_phase6_mig01.py"),
            "tools/kernel_p_phase6_mig01_inventory.py",
        }
    )


def _classify_legacy_content_reference_by_path(
    *,
    path: str,
    content: str,
) -> LegacyContentReference | None:
    normalized = _normalize_path(path)
    namespaces = _content_namespaces(content)
    if not namespaces:
        return None
    reference_sha256 = legacy_reference_content_sha256(path=normalized, content=content)
    path_namespace = legacy_namespace(normalized)

    if path_namespace == "p6k":
        asset = classify_legacy_asset(normalized)
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="historical_dependency",
            reference_sha256=reference_sha256,
            owner=asset.owner,
            current_role=asset.evidence_role,
            runtime_evidence=False,
            reason=asset.reason,
        )

    if normalized.startswith("docs/") and not normalized.startswith("docs/Idel_kernel/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="historical_dependency",
            reference_sha256=reference_sha256,
            owner="historical_docs",
            current_role="historical route/reference material",
            runtime_evidence=False,
            reason="non-Kernel-P route document retained for history, not current authority",
        )

    if normalized.startswith("validation/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="historical_dependency",
            reference_sha256=reference_sha256,
            owner="historical_validation",
            current_role="historical validation snapshot",
            runtime_evidence=False,
            reason="validation snapshot is compatibility evidence, never current runtime evidence",
        )

    if _is_route_governance_path(normalized):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="route_governance",
            reference_sha256=reference_sha256,
            owner="Kernel-P-Phase6-MIG01",
            current_role="route migration and compatibility governance",
            runtime_evidence=False,
            reason="legacy terms are used only to identify and constrain obsolete namespaces",
        )

    if path_namespace == "p45":
        asset = classify_legacy_asset(normalized)
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status=(
                "compatibility_dependency"
                if asset.status == "reusable_after_revalidation"
                else "historical_dependency"
            ),
            reference_sha256=reference_sha256,
            owner=asset.owner,
            current_role=asset.evidence_role,
            runtime_evidence=False,
            reason=asset.reason,
        )

    if normalized == "packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py":
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="zephyr-ingest connector spec registry",
            current_role="legacy environment-variable compatibility",
            runtime_evidence=False,
            reason="retained connector specs accept legacy environment-variable names",
        )

    if normalized == "tests/tools/test_p6_handoff_temp_artifact_exclusion.py":
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="repository handoff scanner tests",
            current_role="legacy temporary-directory compatibility guard",
            runtime_evidence=False,
            reason="test fixture verifies that generated legacy-named temp paths remain excluded",
        )

    if normalized.startswith("packages/zephyr-core/src/zephyr_core/tests/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="zephyr-core compatibility tests",
            current_role="legacy contract compatibility guard",
            runtime_evidence=False,
            reason=(
                "default contract test preserves a historical serialized shape; it does not "
                "establish current Kernel-P route status"
            ),
        )

    if normalized.startswith("packages/zephyr-core/src/zephyr_core/contracts/v2/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="zephyr-core compatibility contracts",
            current_role="legacy serialized contract/fixture compatibility",
            runtime_evidence=False,
            reason=(
                "legacy phase values remain only in versioned planning fixtures/contracts; "
                "current route status is not derived from them"
            ),
        )

    if normalized.startswith("packages/zephyr-vlm/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="zephyr-vlm compatibility shell",
            current_role="legacy package/skeleton identifier compatibility",
            runtime_evidence=False,
            reason=(
                "exported legacy phase identifiers describe the retained skeleton compatibility "
                "surface, not current Kernel-P authority"
            ),
        )

    if normalized.startswith("packages/uns-stream/src/uns_stream/tests/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="uns-stream compatibility tests",
            current_role="legacy serialized capability compatibility guard",
            runtime_evidence=False,
            reason="current tests preserve legacy shapes without granting route authority",
        )

    if normalized.startswith(
        "packages/zephyr-ingest/src/zephyr_ingest/testing/"
    ) or normalized.startswith("packages/zephyr-ingest/src/zephyr_ingest/tests/"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="zephyr-ingest compatibility tests",
            current_role="retained authentication/release compatibility support",
            runtime_evidence=False,
            reason=(
                "legacy identifiers remain bounded compatibility inputs; current Kernel-P gates "
                "own capability status"
            ),
        )

    if normalized.startswith("tools/p5_") or normalized.startswith("tools/_p5_"):
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="compatibility_dependency",
            reference_sha256=reference_sha256,
            owner="historical Phase5 release tooling",
            current_role="retained release-report compatibility",
            runtime_evidence=False,
            reason="legacy identifiers are compatibility fields, not current route status",
        )

    return LegacyContentReference(
        path=normalized,
        namespaces=namespaces,
        status="blocking_debt",
        reference_sha256=reference_sha256,
        owner="unclassified",
        current_role="none",
        runtime_evidence=False,
        reason="legacy content reference requires explicit MIG01 classification",
    )


def classify_legacy_content_reference(
    *,
    path: str,
    content: str,
) -> LegacyContentReference | None:
    normalized = _normalize_path(path)
    namespaces = _content_namespaces(content)
    reference_sha256 = legacy_reference_content_sha256(path=normalized, content=content)
    diagnostic = diagnose_unqualified_legacy_route_claim(content)
    try:
        declaration = parse_kernel_p_route_declaration(content)
    except ValueError as exc:
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="blocking_debt",
            reference_sha256=reference_sha256,
            owner="invalid_structured_route_declaration",
            current_role="none",
            runtime_evidence=False,
            reason=str(exc),
            route_language_diagnostic=diagnostic,
        )

    if declaration is not None and normalized != KERNEL_P_ROUTE_DECLARATION_PATH:
        return LegacyContentReference(
            path=normalized,
            namespaces=namespaces,
            status="blocking_debt",
            reference_sha256=reference_sha256,
            owner="invalid_structured_route_declaration",
            current_role="none",
            runtime_evidence=False,
            reason=(
                f"Kernel-P route declaration is allowed only at {KERNEL_P_ROUTE_DECLARATION_PATH}"
            ),
            route_language_diagnostic=diagnostic,
            route_declaration=declaration,
        )

    entry = _classify_legacy_content_reference_by_path(
        path=normalized,
        content=content,
    )
    if entry is None:
        if declaration is None:
            return None
        return LegacyContentReference(
            path=normalized,
            namespaces=(),
            status=declaration.legacy_reference_disposition,
            reference_sha256=reference_sha256,
            owner="Kernel-P-Phase6 structured route declaration",
            current_role="declared legacy-reference disposition",
            runtime_evidence=False,
            reason="route authority comes from the fixed-path structured declaration",
            route_language_diagnostic=diagnostic,
            route_declaration=declaration,
        )
    if declaration is None:
        return replace(
            entry,
            route_language_diagnostic=diagnostic,
        )
    if declaration.legacy_reference_disposition != entry.status:
        return replace(
            entry,
            status="blocking_debt",
            owner="invalid_structured_route_declaration",
            current_role="none",
            reason=(
                "declared legacy disposition does not match the path-owned "
                f"disposition {entry.status}"
            ),
            route_language_diagnostic=diagnostic,
            route_declaration=declaration,
        )
    return replace(
        entry,
        status=declaration.legacy_reference_disposition,
        owner="Kernel-P-Phase6 structured route declaration",
        current_role="declared legacy-reference disposition",
        reason="route authority and legacy disposition come from the structured declaration",
        route_language_diagnostic=diagnostic,
        route_declaration=declaration,
    )


def _p6k_owner(path: str) -> str:
    if path.startswith("docs/p6k/"):
        return "historical_docs"
    if path.startswith("validation/p6k"):
        return "historical_validation"
    if path.startswith("tools/"):
        return "historical_audit_tools"
    if "/tests/test_p6k_" in path:
        return "historical_audit_tests"
    return "unclassified_p6k"


def _p45_owner(path: str) -> str:
    if path.startswith("tools/"):
        return "authenticity_tools"
    if "/tests/" in path:
        return "authenticity_tests"
    if "/testing/" in path:
        return "authenticity_test_support"
    if path == "validation/p45_truth_matrix.json":
        return "authenticity_matrix"
    if path in {".env.p45.example", "docker-compose.p45-validation.yml"}:
        return "authenticity_substrate_templates"
    return "unclassified_p45"


def classify_legacy_asset(path: str) -> LegacyAssetEntry:
    normalized = _normalize_path(path)
    namespace = legacy_namespace(normalized)
    if namespace is None:
        raise ValueError(f"path is not a legacy p6k/p45 asset: {normalized}")

    if namespace == "p6k":
        owner = _p6k_owner(normalized)
        if owner == "unclassified_p6k":
            return LegacyAssetEntry(
                path=normalized,
                namespace=namespace,
                status="blocking_debt",
                owner=owner,
                current_capability="none",
                evidence_role="unclassified",
                runtime_evidence=False,
                reason="new p6k path requires explicit MIG01 classification",
            )
        return LegacyAssetEntry(
            path=normalized,
            namespace=namespace,
            status="historical_only",
            owner=owner,
            current_capability="none",
            evidence_role="historical_report_or_audit",
            runtime_evidence=False,
            reason=(
                "legacy P6K planning/report audit retained for history; current Kernel-P source "
                "and focused tests own behavioral evidence"
            ),
        )

    if normalized in _HISTORICAL_P45_PATHS:
        return LegacyAssetEntry(
            path=normalized,
            namespace=namespace,
            status="historical_only",
            owner="historical_p45_closeout",
            current_capability="none",
            evidence_role="historical_closeout_record",
            runtime_evidence=False,
            reason="old P4.5 phase-closeout claim is not current Kernel-P authority",
        )

    owner = _p45_owner(normalized)
    if owner == "unclassified_p45":
        return LegacyAssetEntry(
            path=normalized,
            namespace=namespace,
            status="blocking_debt",
            owner=owner,
            current_capability="connector_authenticity",
            evidence_role="unclassified",
            runtime_evidence=False,
            reason="new p45 path requires explicit MIG01 classification",
        )
    return LegacyAssetEntry(
        path=normalized,
        namespace=namespace,
        status="reusable_after_revalidation",
        owner=owner,
        current_capability="connector_authenticity",
        evidence_role="compatibility_test_substrate",
        runtime_evidence=False,
        reason=(
            "legacy path/env spelling is compatibility-only; current auth_* tiers and Phase6 "
            "connector gates own capability claims"
        ),
    )


def build_legacy_asset_inventory(
    paths: list[str] | tuple[str, ...],
) -> tuple[LegacyAssetEntry, ...]:
    entries = [
        classify_legacy_asset(path)
        for path in sorted({_normalize_path(path) for path in paths})
        if legacy_namespace(path) is not None
    ]
    return tuple(entries)


def legacy_path_set_sha256(entries: tuple[LegacyAssetEntry, ...]) -> str:
    payload = "".join(f"{entry.path}\n" for entry in entries).encode()
    return hashlib.sha256(payload).hexdigest()


def load_source_truth_paths(repo_root: Path) -> tuple[str, ...]:
    completed = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=repo_root,
        check=True,
        capture_output=True,
    )
    try:
        source_truth_output = completed.stdout.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("Git source-truth paths must be UTF-8") from exc
    return tuple(
        sorted(
            {
                path
                for raw_path in source_truth_output.split("\0")
                if raw_path and (path := _validate_source_truth_path(raw_path))
            }
        )
    )


def load_tracked_legacy_paths(repo_root: Path) -> tuple[str, ...]:
    return tuple(
        path for path in load_source_truth_paths(repo_root) if legacy_namespace(path) is not None
    )


def build_kernel_p_route_declaration_inventory(
    *,
    repo_root: Path,
    paths: tuple[str, ...] | None = None,
) -> tuple[KernelPRouteDeclarationOccurrence, ...]:
    source_paths = load_source_truth_paths(repo_root) if paths is None else paths
    entries: list[KernelPRouteDeclarationOccurrence] = []
    for raw_path in source_paths:
        path = _validate_source_truth_path(raw_path)
        absolute_path = _resolve_source_truth_file(repo_root=repo_root, path=path)
        if absolute_path is None:
            continue
        content_bytes = absolute_path.read_bytes()
        null_stripped_content_bytes = content_bytes.replace(b"\x00", b"")
        if (
            _ROUTE_DECLARATION_PREFIX_BYTES not in content_bytes
            and _ROUTE_DECLARATION_PREFIX_BYTES not in null_stripped_content_bytes
        ):
            continue
        if b"\x00" in content_bytes:
            raise ValueError(f"Kernel-P route declaration candidate must be UTF-8 text: {path}")
        try:
            content = content_bytes.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise ValueError(
                f"Kernel-P route declaration candidate is not UTF-8 text: {path}"
            ) from exc
        try:
            declaration = parse_kernel_p_route_declaration(content)
        except ValueError as exc:
            raise ValueError(f"invalid Kernel-P route declaration in {path}: {exc}") from exc
        if declaration is None:
            continue
        entries.append(
            KernelPRouteDeclarationOccurrence(
                path=path,
                declaration=declaration,
            )
        )
    return tuple(sorted(entries, key=lambda entry: entry.path))


def _is_text_source_path(path: str) -> bool:
    normalized = _normalize_path(path)
    name = normalized.rsplit("/", maxsplit=1)[-1]
    return name in {"AGENTS.md", "Makefile"} or Path(name).suffix.lower() in _TEXT_SOURCE_SUFFIXES


def build_legacy_content_reference_inventory(
    *,
    repo_root: Path,
    paths: tuple[str, ...] | None = None,
) -> tuple[LegacyContentReference, ...]:
    source_paths = load_source_truth_paths(repo_root) if paths is None else paths
    entries: list[LegacyContentReference] = []
    for raw_path in source_paths:
        path = _validate_source_truth_path(raw_path)
        if not _is_text_source_path(path):
            continue
        absolute_path = _resolve_source_truth_file(repo_root=repo_root, path=path)
        if absolute_path is None:
            continue
        try:
            content = absolute_path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        entry = classify_legacy_content_reference(path=path, content=content)
        if entry is not None:
            entries.append(entry)
    return tuple(sorted(entries, key=lambda entry: entry.path))


def legacy_reference_inventory_sha256(
    entries: tuple[LegacyContentReference, ...],
) -> str:
    payload = "".join(
        (f"{entry.path}\t{','.join(entry.namespaces)}\t{entry.status}\t{entry.reference_sha256}\n")
        for entry in entries
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def collect_python_test_node_names(*, repo_root: Path, path: str) -> tuple[str, ...]:
    source = (repo_root / path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=path)
    names: list[str] = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith(
            "test_"
        ):
            names.append(node.name)
            continue
        if not isinstance(node, ast.ClassDef):
            continue
        names.extend(
            f"{node.name}::{member.name}"
            for member in node.body
            if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
            and member.name.startswith("test_")
        )
    return tuple(names)


def build_historical_test_node_dispositions(
    *,
    repo_root: Path,
) -> tuple[HistoricalTestNodeDisposition, ...]:
    entries: list[HistoricalTestNodeDisposition] = []
    for file_disposition in HISTORICAL_TEST_DISPOSITIONS:
        for test_name in collect_python_test_node_names(
            repo_root=repo_root,
            path=file_disposition.path,
        ):
            node_id = f"{file_disposition.path}::{test_name}"
            promoted_replacement = _PROMOTED_HISTORICAL_TEST_NODE_REPLACEMENTS.get(node_id)
            if promoted_replacement is not None:
                entries.append(
                    HistoricalTestNodeDisposition(
                        node_id=node_id,
                        path=file_disposition.path,
                        test_name=test_name,
                        status="promoted_current_guard",
                        capability=file_disposition.capability,
                        replacement_test_nodes=(promoted_replacement,),
                        reason="current anti-drift behavior is collected under a current test name",
                    )
                )
                continue
            entries.append(
                HistoricalTestNodeDisposition(
                    node_id=node_id,
                    path=file_disposition.path,
                    test_name=test_name,
                    status="historical_diagnostic_only",
                    capability=file_disposition.capability,
                    replacement_test_nodes=(),
                    reason=(
                        "historical audit/report behavior is not a current capability test; "
                        "file-level capability replacements are tracked separately"
                    ),
                )
            )
    return tuple(sorted(entries, key=lambda entry: entry.node_id))


def historical_test_node_set_sha256(
    entries: tuple[HistoricalTestNodeDisposition, ...],
) -> str:
    payload = "".join(
        (
            f"{entry.node_id}\t{entry.status}\t{entry.capability}\t"
            f"{','.join(entry.replacement_test_nodes)}\n"
        )
        for entry in entries
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def validate_current_inventory(entries: tuple[LegacyAssetEntry, ...]) -> None:
    if len(entries) != EXPECTED_LEGACY_PATH_COUNT:
        raise ValueError(
            f"legacy asset count drift: expected {EXPECTED_LEGACY_PATH_COUNT}, got {len(entries)}"
        )
    observed_sha256 = legacy_path_set_sha256(entries)
    if observed_sha256 != EXPECTED_LEGACY_PATH_SET_SHA256:
        raise ValueError(
            "legacy asset path set drift: "
            f"expected {EXPECTED_LEGACY_PATH_SET_SHA256}, got {observed_sha256}"
        )

    observed_counts: dict[LegacyAssetStatus, int] = dict.fromkeys(EXPECTED_STATUS_COUNTS, 0)
    for entry in entries:
        observed_counts[entry.status] += 1
    if observed_counts != EXPECTED_STATUS_COUNTS:
        raise ValueError(
            f"legacy asset status counts drift: expected {EXPECTED_STATUS_COUNTS}, "
            f"got {observed_counts}"
        )


def validate_kernel_p_route_declaration_inventory(
    entries: tuple[KernelPRouteDeclarationOccurrence, ...],
) -> None:
    if len(entries) != 1:
        raise ValueError(f"Kernel-P route declaration count drift: expected 1, got {len(entries)}")
    entry = entries[0]
    declaration = entry.declaration
    if entry.path != KERNEL_P_ROUTE_DECLARATION_PATH:
        raise ValueError(
            "Kernel-P route declaration path drift: "
            f"expected {KERNEL_P_ROUTE_DECLARATION_PATH}, got {entry.path}"
        )
    if declaration.current_route != KERNEL_P_CURRENT_ROUTE:
        raise ValueError(
            "Kernel-P route declaration current route drift: "
            f"expected {KERNEL_P_CURRENT_ROUTE}, got {declaration.current_route}"
        )
    if declaration.legacy_reference_disposition != "route_governance":
        raise ValueError(
            "Kernel-P route declaration disposition drift: "
            "expected route_governance, got "
            f"{declaration.legacy_reference_disposition}"
        )


def validate_legacy_content_reference_inventory(
    entries: tuple[LegacyContentReference, ...],
) -> None:
    if len(entries) != EXPECTED_LEGACY_REFERENCE_PATH_COUNT:
        raise ValueError(
            "legacy content reference count drift: "
            f"expected {EXPECTED_LEGACY_REFERENCE_PATH_COUNT}, got {len(entries)}"
        )
    observed_sha256 = legacy_reference_inventory_sha256(entries)
    if observed_sha256 != EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256:
        raise ValueError(
            "legacy content reference inventory drift: "
            f"expected {EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256}, got {observed_sha256}"
        )
    observed_counts: dict[LegacyReferenceStatus, int] = dict.fromkeys(
        EXPECTED_LEGACY_REFERENCE_STATUS_COUNTS,
        0,
    )
    for entry in entries:
        observed_counts[entry.status] += 1
    if observed_counts != EXPECTED_LEGACY_REFERENCE_STATUS_COUNTS:
        raise ValueError(
            "legacy content reference status drift: "
            f"expected {EXPECTED_LEGACY_REFERENCE_STATUS_COUNTS}, got {observed_counts}"
        )


def _validate_current_replacement_test(*, repo_root: Path, replacement: str) -> None:
    replacement_path, separator, replacement_name = replacement.partition("::")
    if is_historical_audit_test_path(replacement_path):
        raise ValueError(f"historical test cannot be its own current replacement: {replacement}")
    if not (repo_root / replacement_path).is_file():
        raise ValueError(f"historical test replacement does not exist: {replacement_path}")
    test_names = collect_python_test_node_names(repo_root=repo_root, path=replacement_path)
    if not test_names:
        raise ValueError(f"historical test replacement has no test nodes: {replacement_path}")
    if separator and replacement_name not in test_names:
        raise ValueError(f"historical test replacement node does not exist: {replacement}")


def validate_historical_test_dispositions(
    *,
    repo_root: Path,
    legacy_paths: tuple[str, ...],
) -> None:
    observed_tests = {
        path for path in legacy_paths if path.rsplit("/", maxsplit=1)[-1].startswith("test_p6k_")
    }
    disposition_paths = {entry.path for entry in HISTORICAL_TEST_DISPOSITIONS}
    if len(HISTORICAL_TEST_DISPOSITIONS) != EXPECTED_HISTORICAL_TEST_DISPOSITION_COUNT:
        raise ValueError(
            "historical test disposition count drift: "
            f"expected {EXPECTED_HISTORICAL_TEST_DISPOSITION_COUNT}, "
            f"got {len(HISTORICAL_TEST_DISPOSITIONS)}"
        )
    if len(disposition_paths) != len(HISTORICAL_TEST_DISPOSITIONS):
        raise ValueError("historical test dispositions contain duplicate paths")
    if disposition_paths != observed_tests:
        missing = sorted(observed_tests - disposition_paths)
        extra = sorted(disposition_paths - observed_tests)
        raise ValueError(
            f"historical test disposition path drift: missing={missing}, extra={extra}"
        )
    for disposition in HISTORICAL_TEST_DISPOSITIONS:
        if (
            disposition.status == "historical_with_current_replacement"
            and not disposition.replacement_tests
        ):
            raise ValueError(f"replacement tests required for {disposition.path}")
        for replacement in disposition.replacement_tests:
            _validate_current_replacement_test(
                repo_root=repo_root,
                replacement=replacement,
            )

    node_dispositions = build_historical_test_node_dispositions(repo_root=repo_root)
    observed_node_ids = {entry.node_id for entry in node_dispositions}
    if len(node_dispositions) != EXPECTED_HISTORICAL_TEST_NODE_COUNT:
        raise ValueError(
            "historical test node count drift: "
            f"expected {EXPECTED_HISTORICAL_TEST_NODE_COUNT}, got {len(node_dispositions)}"
        )
    observed_node_sha256 = historical_test_node_set_sha256(node_dispositions)
    if observed_node_sha256 != EXPECTED_HISTORICAL_TEST_NODE_SET_SHA256:
        raise ValueError(
            "historical test node disposition drift: "
            f"expected {EXPECTED_HISTORICAL_TEST_NODE_SET_SHA256}, got {observed_node_sha256}"
        )
    unknown_promotions = set(_PROMOTED_HISTORICAL_TEST_NODE_REPLACEMENTS) - observed_node_ids
    if unknown_promotions:
        raise ValueError(
            f"promoted historical test nodes do not exist: {sorted(unknown_promotions)}"
        )
    for node_disposition in node_dispositions:
        if node_disposition.status == "historical_diagnostic_only":
            if node_disposition.replacement_test_nodes:
                raise ValueError(
                    f"historical diagnostic node cannot have replacements: "
                    f"{node_disposition.node_id}"
                )
            continue
        if not node_disposition.replacement_test_nodes:
            raise ValueError(
                f"current replacement required for historical test node: {node_disposition.node_id}"
            )
        for replacement in node_disposition.replacement_test_nodes:
            _validate_current_replacement_test(
                repo_root=repo_root,
                replacement=replacement,
            )


def is_historical_audit_test_path(path: str) -> bool:
    normalized = _normalize_path(path)
    name = normalized.rsplit("/", maxsplit=1)[-1]
    return name.startswith("test_p6k_") or name == "test_p45_closeout_audit.py"


def build_inventory_report(repo_root: Path) -> dict[str, object]:
    source_paths = load_source_truth_paths(repo_root)
    route_declarations = build_kernel_p_route_declaration_inventory(
        repo_root=repo_root,
        paths=source_paths,
    )
    validate_kernel_p_route_declaration_inventory(route_declarations)
    entries = build_legacy_asset_inventory(source_paths)
    validate_current_inventory(entries)
    content_references = build_legacy_content_reference_inventory(
        repo_root=repo_root,
        paths=source_paths,
    )
    validate_legacy_content_reference_inventory(content_references)
    route_record_content = (repo_root / KERNEL_P_ROUTE_DECLARATION_PATH).read_text(encoding="utf-8")
    validate_recorded_legacy_reference_inventory_sha256(route_record_content)
    recorded_inventory_sha256_values = recorded_legacy_reference_inventory_sha256_values(
        route_record_content
    )
    legacy_paths = tuple(entry.path for entry in entries)
    validate_historical_test_dispositions(
        repo_root=repo_root,
        legacy_paths=legacy_paths,
    )
    historical_test_nodes = build_historical_test_node_dispositions(repo_root=repo_root)
    route_declaration_entry = route_declarations[0]
    route_declaration = route_declaration_entry.declaration
    return {
        "schema_version": 1,
        "goal_id": "Kernel-P-Phase6-MIG01",
        "route_namespace": "Kernel-P-Phase",
        "legacy_path_count": len(entries),
        "legacy_path_set_sha256": legacy_path_set_sha256(entries),
        "status_counts": dict(EXPECTED_STATUS_COUNTS),
        "governance_surfaces": [surface.to_dict() for surface in GOVERNANCE_SURFACES],
        "capability_coverage": [coverage.to_dict() for coverage in CAPABILITY_COVERAGE],
        "assets": [entry.to_dict() for entry in entries],
        "legacy_reference_path_count": len(content_references),
        "legacy_reference_inventory_sha256": legacy_reference_inventory_sha256(content_references),
        "legacy_reference_status_counts": dict(EXPECTED_LEGACY_REFERENCE_STATUS_COUNTS),
        "legacy_content_references": [entry.to_dict() for entry in content_references],
        "route_declaration_count": 1,
        "route_declaration_path": route_declaration_entry.path,
        "route_declaration_current_route": route_declaration.current_route,
        "route_declaration_legacy_reference_disposition": (
            route_declaration.legacy_reference_disposition
        ),
        "recorded_legacy_reference_inventory_sha256_count": len(recorded_inventory_sha256_values),
        "recorded_legacy_reference_inventory_sha256_matches": True,
        "historical_test_dispositions": [entry.to_dict() for entry in HISTORICAL_TEST_DISPOSITIONS],
        "historical_test_node_count": len(historical_test_nodes),
        "historical_test_node_set_sha256": historical_test_node_set_sha256(historical_test_nodes),
        "historical_test_node_dispositions": [entry.to_dict() for entry in historical_test_nodes],
        "runtime_evidence_claimed": False,
    }


__all__ = [
    "CAPABILITY_COVERAGE",
    "EXPECTED_LEGACY_PATH_COUNT",
    "EXPECTED_LEGACY_PATH_SET_SHA256",
    "EXPECTED_LEGACY_REFERENCE_INVENTORY_SHA256",
    "EXPECTED_LEGACY_REFERENCE_PATH_COUNT",
    "EXPECTED_LEGACY_REFERENCE_STATUS_COUNTS",
    "EXPECTED_RECORDED_LEGACY_REFERENCE_INVENTORY_SHA256_COUNT",
    "EXPECTED_HISTORICAL_TEST_DISPOSITION_COUNT",
    "EXPECTED_HISTORICAL_TEST_NODE_COUNT",
    "EXPECTED_HISTORICAL_TEST_NODE_SET_SHA256",
    "EXPECTED_STATUS_COUNTS",
    "GOVERNANCE_SURFACES",
    "HISTORICAL_TEST_DISPOSITIONS",
    "KERNEL_P_CURRENT_ROUTE",
    "KERNEL_P_MIG01_HELPER_PATH",
    "KERNEL_P_ROUTE_DECLARATION_PATH",
    "CapabilityCoverage",
    "GovernanceSurface",
    "HistoricalTestDisposition",
    "HistoricalTestNodeDisposition",
    "HistoricalTestNodeStatus",
    "HistoricalTestStatus",
    "LegacyAssetEntry",
    "LegacyAssetStatus",
    "LegacyContentReference",
    "LegacyNamespace",
    "LegacyReferenceStatus",
    "KernelPRouteDeclaration",
    "KernelPRouteDeclarationOccurrence",
    "build_historical_test_node_dispositions",
    "build_legacy_asset_inventory",
    "build_legacy_content_reference_inventory",
    "build_kernel_p_route_declaration_inventory",
    "build_inventory_report",
    "classify_legacy_asset",
    "classify_legacy_content_reference",
    "collect_python_test_node_names",
    "diagnose_unqualified_legacy_route_claim",
    "historical_test_node_set_sha256",
    "is_historical_audit_test_path",
    "legacy_reference_content_sha256",
    "legacy_reference_inventory_sha256",
    "legacy_namespace",
    "legacy_path_set_sha256",
    "load_source_truth_paths",
    "load_tracked_legacy_paths",
    "parse_kernel_p_route_declaration",
    "recorded_legacy_reference_inventory_sha256_values",
    "validate_historical_test_dispositions",
    "validate_kernel_p_route_declaration_inventory",
    "validate_legacy_content_reference_inventory",
    "validate_recorded_legacy_reference_inventory_sha256",
    "validate_current_inventory",
]
