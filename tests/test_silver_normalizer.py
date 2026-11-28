"""Tests for Silver-layer storage type normalization."""

import pytest

from src.transformation.silver_normalizer import (
    DOUBLE_COLUMNS,
    INTEGER_COLUMNS,
    normalize_record,
    normalize_records,
)


@pytest.fixture
def valid_record():
    """Provide a representative validated Silver measurement."""

    return {
        "sensor_id": 6658670,
        "parameter_id": 2,
        "parameter_name": "pm25",
        "unit": "µg/m³",
        "value": 28.0,
        "latitude": -6.4025,
        "longitude": 106.7942,
        "summary_min": 25.0,
        "summary_max": 30.0,
        "summary_avg": 28.0,
        "summary_median": 28.0,
        "summary_q02": 25.0,
        "summary_q25": 26.0,
        "summary_q75": 29.0,
        "summary_q98": 30.0,
        "summary_sd": None,
        "utc_offset_minutes": 420,
        "expected_count": 1,
        "observed_count": 1,
        "percent_complete": 100.0,
        "percent_coverage": 100.0,
        "has_flags": False,
        "is_valid": True,
        "dq_issues": [],
        "source": "openaq",
        "ingestion_id": "test-ingestion-id",
        "source_file": "data/bronze/sample.json",
    }


def test_normalize_valid_record(valid_record):
    """Preserve a record with storage-compatible values."""

    result = normalize_record(valid_record)

    assert result == valid_record
    assert result["is_valid"] is True
    assert result["dq_issues"] == []


def test_normalize_integer_to_double(valid_record):
    """Convert integer measurements into floating-point values."""

    valid_record["value"] = 28

    result = normalize_record(valid_record)

    assert result["value"] == 28.0
    assert isinstance(result["value"], float)
    assert result["is_valid"] is True


@pytest.mark.parametrize(
    "value",
    [
        "invalid",
        "28.0",
        True,
        float("nan"),
        float("inf"),
        float("-inf"),
        [],
        {},
    ],
)
def test_normalize_invalid_double_values(valid_record, value):
    """Replace incompatible floating-point values with null."""

    valid_record["value"] = value

    result = normalize_record(valid_record)

    assert result["value"] is None
    assert result["is_valid"] is False
    assert "INVALID_TYPE_VALUE" in result["dq_issues"]


@pytest.mark.parametrize("column", DOUBLE_COLUMNS)
def test_normalize_double_columns(valid_record, column):
    """Apply normalization consistently to all DOUBLE columns."""

    valid_record[column] = "invalid"

    result = normalize_record(valid_record)

    assert result[column] is None
    assert result["is_valid"] is False
    assert f"INVALID_TYPE_{column.upper()}" in result["dq_issues"]


@pytest.mark.parametrize(
    "value",
    [
        "unknown",
        "1",
        1.5,
        True,
        2**31,
        -(2**31) - 1,
    ],
)
def test_normalize_invalid_integer_values(valid_record, value):
    """Reject incompatible values and integer overflow."""

    valid_record["observed_count"] = value

    result = normalize_record(valid_record)

    assert result["observed_count"] is None
    assert result["is_valid"] is False
    assert "INVALID_TYPE_OBSERVED_COUNT" in result["dq_issues"]


@pytest.mark.parametrize("column", INTEGER_COLUMNS)
def test_normalize_integer_columns(valid_record, column):
    """Apply normalization consistently to all INTEGER columns."""

    valid_record[column] = "invalid"

    result = normalize_record(valid_record)

    assert result[column] is None
    assert result["is_valid"] is False
    assert f"INVALID_TYPE_{column.upper()}" in result["dq_issues"]


@pytest.mark.parametrize("value", [True, False, None])
def test_normalize_valid_boolean_values(valid_record, value):
    """Preserve valid boolean values and unknown flags."""

    valid_record["has_flags"] = value

    result = normalize_record(valid_record)

    assert result["has_flags"] is value
    assert result["is_valid"] is True


@pytest.mark.parametrize("value", ["false", "true", 0, 1])
def test_normalize_invalid_boolean_values(valid_record, value):
    """Reject non-boolean source quality flags."""

    valid_record["has_flags"] = value

    result = normalize_record(valid_record)

    assert result["has_flags"] is None
    assert result["is_valid"] is False
    assert "INVALID_TYPE_HAS_FLAGS" in result["dq_issues"]


def test_normalize_nullable_attributes(valid_record):
    """Preserve null values in optional storage columns."""

    for column in DOUBLE_COLUMNS + INTEGER_COLUMNS:
        valid_record[column] = None

    valid_record["has_flags"] = None

    result = normalize_record(valid_record)

    for column in DOUBLE_COLUMNS + INTEGER_COLUMNS:
        assert result[column] is None

    assert result["has_flags"] is None
    assert result["dq_issues"] == []


def test_normalize_preserves_existing_quality_issues(valid_record):
    """Preserve previously detected data quality issues."""

    valid_record["value"] = -5.0
    valid_record["is_valid"] = False
    valid_record["dq_issues"] = ["NEGATIVE_VALUE"]

    result = normalize_record(valid_record)

    assert result["value"] == -5.0
    assert result["is_valid"] is False
    assert result["dq_issues"] == ["NEGATIVE_VALUE"]


def test_normalize_combines_quality_issues(valid_record):
    """Combine measurement and storage compatibility issues."""

    valid_record["value"] = "invalid"
    valid_record["is_valid"] = False
    valid_record["dq_issues"] = ["INVALID_VALUE"]

    result = normalize_record(valid_record)

    assert result["value"] is None
    assert result["is_valid"] is False
    assert result["dq_issues"] == [
        "INVALID_VALUE",
        "INVALID_TYPE_VALUE",
    ]


def test_normalize_removes_duplicate_issues(valid_record):
    """Avoid duplicate data quality issue codes."""

    valid_record["value"] = "invalid"
    valid_record["is_valid"] = False
    valid_record["dq_issues"] = [
        "INVALID_TYPE_VALUE",
        "INVALID_TYPE_VALUE",
    ]

    result = normalize_record(valid_record)

    assert result["dq_issues"] == ["INVALID_TYPE_VALUE"]


def test_normalize_preserves_invalid_status(valid_record):
    """Do not automatically promote invalid records to valid."""

    valid_record["is_valid"] = False

    result = normalize_record(valid_record)

    assert result["is_valid"] is False


def test_normalize_preserves_lineage(valid_record):
    """Preserve source identifiers and Bronze lineage."""

    result = normalize_record(valid_record)

    assert result["source"] == valid_record["source"]
    assert result["ingestion_id"] == valid_record["ingestion_id"]
    assert result["source_file"] == valid_record["source_file"]


def test_normalize_does_not_mutate_input(valid_record):
    """Preserve the original record and its quality issue list."""

    valid_record["value"] = "invalid"

    result = normalize_record(valid_record)

    assert valid_record["value"] == "invalid"
    assert valid_record["is_valid"] is True
    assert valid_record["dq_issues"] == []

    assert result is not valid_record
    assert result["dq_issues"] is not valid_record["dq_issues"]


def test_normalize_records(valid_record):
    """Normalize multiple records in a single batch."""

    invalid_record = {
        **valid_record,
        "value": "invalid",
    }

    result = normalize_records([valid_record, invalid_record])

    assert len(result) == 2
    assert result[0]["is_valid"] is True
    assert result[1]["is_valid"] is False
    assert result[1]["value"] is None


def test_normalize_empty_records():
    """Handle an empty normalization batch."""

    assert normalize_records([]) == []


def test_normalize_extremely_large_integer(valid_record):
    """Normalize values exceeding floating-point representation."""

    valid_record["value"] = 10**400

    result = normalize_record(valid_record)

    assert result["value"] is None
    assert result["is_valid"] is False
    assert "INVALID_TYPE_VALUE" in result["dq_issues"]
