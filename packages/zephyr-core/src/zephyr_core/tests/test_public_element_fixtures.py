from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    valid_internal_element_artifact_fixture_v1,
    valid_public_chunk_fixture_v1,
    valid_public_element_fixture_v1,
    validate_internal_element_artifact_v1,
    validate_public_chunk_v1,
    validate_public_element_v1,
)

pytestmark = [pytest.mark.fixture]

_SECRET_MARKERS = ("api_key", "token", "secret", "password", "bearer", "authorization")


def _contains_secret_marker(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if any(marker in str(key).lower() for marker in _SECRET_MARKERS):
                return True
            if _contains_secret_marker(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_marker(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        return any(marker in value.lower() for marker in _SECRET_MARKERS)
    return False


def test_public_element_fixture_validates_and_contains_no_secret_like_values() -> None:
    fixture = valid_public_element_fixture_v1()

    validate_public_element_v1(fixture)
    assert not _contains_secret_marker(fixture)


def test_public_chunk_fixture_validates_and_contains_no_secret_like_values() -> None:
    fixture = valid_public_chunk_fixture_v1()

    validate_public_chunk_v1(fixture)
    assert not _contains_secret_marker(fixture)


def test_internal_element_artifact_fixture_validates_and_contains_no_secret_like_values() -> None:
    fixture = valid_internal_element_artifact_fixture_v1()

    validate_internal_element_artifact_v1(fixture)
    assert not _contains_secret_marker(fixture)
