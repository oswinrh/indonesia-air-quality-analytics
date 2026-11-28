"""Tests for Silver-layer data quality validation."""

from datetime import UTC, date, datetime, timedelta

import pytest

from src.transformation.data_quality import (
    validate_measurement,
    validate_record,
    validate_records,
    validate_structure,
)


@pytest.fixture
def valid_record():
    """Provide a structurally valid hourly PM2.5 measurement."""

    return {
        "sensor_id": 6658670,
        "parameter_id": 2,
        "parameter_name": "pm25",
        "unit": "µg/m³",
        "value": 28.0,
        "datetime_from_utc": datetime(2026, 10, 25, 0, tzinfo=UTC),
        "datetime_to_utc": datetime(2026, 10, 25, 1, tzinfo=UTC),
        "has_flags": False,
        "percent_complete": 100.0,
        "percent_coverage": 100.0,
        "is_valid": None,
        "dq_issues": [],
        "source": "openaq",
        "ingestion_id": "test-ingestion-id",
        "source_file": "data/bronze/sample.json",
        "ingested_at_utc": datetime(2026, 10, 26, 6, tzinfo=UTC),
        "processed_at_utc": datetime(2026, 11, 28, 8, tzinfo=UTC),
        "measurement_date": date(2026, 10, 25),
    }


def test_validate_valid_record(valid_record):
    """Accept a measurement that satisfies all quality rules."""

    result = validate_record(valid_record)

    assert result["is_valid"] is True
    assert result["dq_issues"] == []


@pytest.mark.parametrize(
    "field, value, expected_issue",
    [
        ("sensor_id", None, "INVALID_SENSOR_ID"),
        ("sensor_id", -1, "INVALID_SENSOR_ID"),
        ("sensor_id", True, "INVALID_SENSOR_ID"),
        ("parameter_id", None, "INVALID_PARAMETER_ID"),
        ("parameter_id", 0, "INVALID_PARAMETER_ID"),
        ("parameter_name", None, "MISSING_PARAMETER_NAME"),
        ("parameter_name", "", "MISSING_PARAMETER_NAME"),
        ("unit", None, "MISSING_UNIT"),
        ("unit", " ", "MISSING_UNIT"),
    ],
)
def test_validate_structural_attributes(
    valid_record,
    field,
    value,
    expected_issue,
):
    """Detect missing or invalid required measurement attributes."""

    valid_record[field] = value

    issues = validate_structure(valid_record)

    assert expected_issue in issues


def test_validate_invalid_timestamp(valid_record):
    """Reject timestamps without timezone information."""

    valid_record["datetime_from_utc"] = datetime(2026, 10, 25)

    issues = validate_structure(valid_record)

    assert "INVALID_TIMESTAMP" in issues


def test_validate_invalid_period(valid_record):
    """Reject measurements that do not cover exactly one hour."""

    valid_record["datetime_to_utc"] = valid_record["datetime_from_utc"] + timedelta(
        minutes=30
    )

    issues = validate_structure(valid_record)

    assert "INVALID_PERIOD" in issues


@pytest.mark.parametrize(
    "field, value, expected_issue",
    [
        ("value", None, "MISSING_VALUE"),
        ("value", -5.0, "NEGATIVE_VALUE"),
        ("value", "invalid", "INVALID_VALUE"),
        ("value", True, "INVALID_VALUE"),
        ("value", float("nan"), "INVALID_VALUE"),
        ("value", float("inf"), "INVALID_VALUE"),
        ("has_flags", True, "SOURCE_QUALITY_FLAG"),
        ("percent_complete", 80.0, "INCOMPLETE_MEASUREMENT"),
        ("percent_complete", -1.0, "INVALID_COMPLETENESS"),
        ("percent_complete", 101.0, "INVALID_COMPLETENESS"),
        ("percent_complete", "invalid", "INVALID_COMPLETENESS"),
        ("percent_coverage", 75.0, "INCOMPLETE_COVERAGE"),
        ("percent_coverage", -1.0, "INVALID_COVERAGE"),
        ("percent_coverage", 101.0, "INVALID_COVERAGE"),
        ("percent_coverage", "invalid", "INVALID_COVERAGE"),
    ],
)
def test_validate_measurement_quality(
    valid_record,
    field,
    value,
    expected_issue,
):
    """Detect individual measurement quality issues."""

    valid_record[field] = value

    issues = validate_measurement(valid_record)

    assert expected_issue in issues


def test_validate_multiple_quality_issues(valid_record):
    """Capture multiple quality issues in a single record."""

    valid_record["value"] = -5.0
    valid_record["has_flags"] = True
    valid_record["percent_coverage"] = 80.0

    result = validate_record(valid_record)

    assert result["is_valid"] is False

    assert set(result["dq_issues"]) == {
        "NEGATIVE_VALUE",
        "SOURCE_QUALITY_FLAG",
        "INCOMPLETE_COVERAGE",
    }


def test_validate_custom_thresholds(valid_record):
    """Support configurable completeness and coverage thresholds."""

    valid_record["percent_complete"] = 95.0
    valid_record["percent_coverage"] = 95.0

    issues = validate_measurement(
        valid_record,
        completeness_threshold=90.0,
        coverage_threshold=90.0,
    )

    assert issues == []


def test_validate_missing_optional_quality_attributes(valid_record):
    """Allow unavailable optional upstream quality metadata."""

    valid_record["has_flags"] = None
    valid_record["percent_complete"] = None
    valid_record["percent_coverage"] = None

    result = validate_record(valid_record)

    assert result["is_valid"] is True
    assert result["dq_issues"] == []


def test_validate_zero_measurement(valid_record):
    """Treat zero as a valid measurement value."""

    valid_record["value"] = 0.0

    result = validate_record(valid_record)

    assert result["is_valid"] is True


def test_validate_record_does_not_mutate_input(valid_record):
    """Preserve the original transformed record."""

    original_record = valid_record.copy()

    result = validate_record(valid_record)

    assert valid_record == original_record
    assert result is not valid_record
    assert result["is_valid"] is True
    assert valid_record["is_valid"] is None


def test_validate_records_separates_quarantine(valid_record):
    """Quarantine structural errors while retaining quality issues."""

    invalid_measurement = {
        **valid_record,
        "value": -10.0,
    }

    invalid_structure = {
        **valid_record,
        "sensor_id": None,
    }

    accepted, quarantined = validate_records(
        [
            valid_record,
            invalid_measurement,
            invalid_structure,
        ]
    )

    # Valid and questionable measurements remain accepted.
    assert len(accepted) == 2
    assert accepted[0]["is_valid"] is True
    assert accepted[1]["is_valid"] is False
    assert "NEGATIVE_VALUE" in accepted[1]["dq_issues"]

    # Structurally invalid measurements are quarantined.
    assert len(quarantined) == 1
    assert quarantined[0]["is_valid"] is False
    assert "INVALID_SENSOR_ID" in quarantined[0]["dq_issues"]


def test_validate_empty_records():
    """Handle an empty transformation batch."""

    accepted, quarantined = validate_records([])

    assert accepted == []
    assert quarantined == []


@pytest.mark.parametrize(
    "field, value, expected_issue",
    [
        ("sensor_id", 2**63, "INVALID_SENSOR_ID"),
        ("parameter_id", 2**31, "INVALID_PARAMETER_ID"),
        ("source", None, "MISSING_SOURCE"),
        ("source", "", "MISSING_SOURCE"),
        ("ingestion_id", None, "MISSING_INGESTION_ID"),
        ("ingestion_id", " ", "MISSING_INGESTION_ID"),
        ("source_file", None, "MISSING_SOURCE_FILE"),
        ("source_file", "", "MISSING_SOURCE_FILE"),
        (
            "ingested_at_utc",
            None,
            "INVALID_INGESTION_TIMESTAMP",
        ),
        (
            "ingested_at_utc",
            datetime(2026, 10, 26),
            "INVALID_INGESTION_TIMESTAMP",
        ),
        (
            "processed_at_utc",
            None,
            "INVALID_PROCESSING_TIMESTAMP",
        ),
        (
            "processed_at_utc",
            datetime(2026, 11, 28),
            "INVALID_PROCESSING_TIMESTAMP",
        ),
        (
            "measurement_date",
            None,
            "INVALID_MEASUREMENT_DATE",
        ),
        (
            "measurement_date",
            "2026-10-25",
            "INVALID_MEASUREMENT_DATE",
        ),
        (
            "measurement_date",
            datetime(2026, 10, 25, tzinfo=UTC),
            "INVALID_MEASUREMENT_DATE",
        ),
        (
            "measurement_date",
            date(2026, 10, 26),
            "MEASUREMENT_DATE_MISMATCH",
        ),
    ],
)
def test_validate_storage_structure(
    valid_record,
    field,
    value,
    expected_issue,
):
    """Reject records incompatible with required Silver attributes."""

    valid_record[field] = value

    issues = validate_structure(valid_record)

    assert expected_issue in issues


def test_validate_identifier_upper_boundaries(valid_record):
    """Accept identifiers within their maximum storage ranges."""

    valid_record["sensor_id"] = 2**63 - 1
    valid_record["parameter_id"] = 2**31 - 1

    assert validate_structure(valid_record) == []


def test_validate_extremely_large_measurement(valid_record):
    """Reject numeric values exceeding floating-point representation."""

    valid_record["value"] = 10**400

    result = validate_record(valid_record)

    assert result["is_valid"] is False
    assert "INVALID_VALUE" in result["dq_issues"]


def test_validate_missing_lineage_quarantine(valid_record):
    """Quarantine records without required ingestion lineage."""

    valid_record["ingestion_id"] = None

    accepted, quarantined = validate_records([valid_record])

    assert accepted == []
    assert len(quarantined) == 1
    assert quarantined[0]["is_valid"] is False
    assert "MISSING_INGESTION_ID" in quarantined[0]["dq_issues"]


def test_validate_utc_partition_date(valid_record):
    """Use UTC measurement dates instead of local calendar dates."""

    valid_record["datetime_from_utc"] = datetime(2026, 10, 25, 19, tzinfo=UTC)

    valid_record["datetime_to_utc"] = datetime(2026, 10, 25, 20, tzinfo=UTC)

    valid_record["datetime_from_local"] = datetime(2026, 10, 26, 2)

    valid_record["datetime_to_local"] = datetime(2026, 10, 26, 3)

    valid_record["measurement_date"] = date(2026, 10, 25)

    assert validate_structure(valid_record) == []
