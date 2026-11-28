"""Tests for DuckDB-based Silver measurement deduplication."""

from datetime import UTC, datetime, timedelta

import pytest

from src.transformation.silver_deduplicator import (
    deduplicate_records,
)


@pytest.fixture
def sample_record():
    """Provide a representative validated Silver measurement."""

    return {
        "sensor_id": 6658670,
        "parameter_id": 2,
        "parameter_name": "pm25",
        "unit": "µg/m³",
        "value": 28.0,
        "datetime_from_utc": datetime(2026, 10, 25, 0, tzinfo=UTC),
        "datetime_to_utc": datetime(2026, 10, 25, 1, tzinfo=UTC),
        "ingested_at_utc": datetime(2026, 10, 26, 6, tzinfo=UTC),
        "processed_at_utc": datetime(2026, 11, 28, 8, tzinfo=UTC),
        "ingestion_id": "ingestion-001",
        "source_file": "data/bronze/ingestion-001.json",
        "is_valid": True,
        "dq_issues": [],
    }


def test_deduplicate_empty_records():
    """Handle an empty transformation batch."""

    assert deduplicate_records([]) == []


def test_deduplicate_single_record(sample_record):
    """Preserve a single measurement without modification."""

    result = deduplicate_records([sample_record])

    assert len(result) == 1
    assert result[0] == sample_record


def test_deduplicate_identical_records(sample_record):
    """Remove identical copies of the same measurement."""

    records = [
        sample_record.copy(),
        sample_record.copy(),
        sample_record.copy(),
    ]

    result = deduplicate_records(records)

    assert len(result) == 1
    assert result[0] == sample_record


def test_deduplicate_retains_latest_ingestion(sample_record):
    """Retain the latest ingested version of a measurement."""

    newer_record = {
        **sample_record,
        "ingested_at_utc": (sample_record["ingested_at_utc"] + timedelta(hours=1)),
        "ingestion_id": "ingestion-002",
        "source_file": "data/bronze/ingestion-002.json",
    }

    # Supply the newest record first to ensure that ingestion
    # timestamps, rather than input order, determine the winner.
    result = deduplicate_records([newer_record, sample_record])

    assert len(result) == 1
    assert result[0] == newer_record


def test_deduplicate_retains_corrected_measurement(sample_record):
    """Preserve upstream corrections to historical measurements."""

    corrected_record = {
        **sample_record,
        "value": 32.5,
        "ingested_at_utc": (sample_record["ingested_at_utc"] + timedelta(hours=1)),
        "ingestion_id": "ingestion-002",
        "source_file": "data/bronze/ingestion-002.json",
    }

    result = deduplicate_records([sample_record, corrected_record])

    assert len(result) == 1
    assert result[0]["value"] == 32.5
    assert result[0]["ingestion_id"] == "ingestion-002"


def test_deduplicate_uses_ingestion_not_processing_time(
    sample_record,
):
    """Use source ingestion time instead of transformation time."""

    older_record = {
        **sample_record,
        "processed_at_utc": (sample_record["processed_at_utc"] + timedelta(days=1)),
    }

    newer_record = {
        **sample_record,
        "ingested_at_utc": (sample_record["ingested_at_utc"] + timedelta(hours=1)),
        "ingestion_id": "ingestion-002",
    }

    result = deduplicate_records([older_record, newer_record])

    assert len(result) == 1
    assert result[0] == newer_record


def test_deduplicate_preserves_different_sensors(sample_record):
    """Retain measurements belonging to different sensors."""

    another_sensor = {
        **sample_record,
        "sensor_id": 14336462,
    }

    result = deduplicate_records([sample_record, another_sensor])

    assert len(result) == 2
    assert {record["sensor_id"] for record in result} == {
        6658670,
        14336462,
    }


def test_deduplicate_preserves_different_parameters(sample_record):
    """Retain different pollutants measured at the same time."""

    another_parameter = {
        **sample_record,
        "parameter_id": 1,
        "parameter_name": "pm10",
    }

    result = deduplicate_records([sample_record, another_parameter])

    assert len(result) == 2
    assert {record["parameter_id"] for record in result} == {
        1,
        2,
    }


def test_deduplicate_preserves_different_hours(sample_record):
    """Retain measurements from different hourly periods."""

    another_hour = {
        **sample_record,
        "datetime_from_utc": (sample_record["datetime_from_utc"] + timedelta(hours=1)),
        "datetime_to_utc": (sample_record["datetime_to_utc"] + timedelta(hours=1)),
    }

    result = deduplicate_records([sample_record, another_hour])

    assert len(result) == 2


def test_deduplicate_ingestion_id_tie_breaker(sample_record):
    """Resolve identical ingestion timestamps using ingestion IDs."""

    another_record = {
        **sample_record,
        "ingestion_id": "ingestion-002",
    }

    result = deduplicate_records([another_record, sample_record])

    assert len(result) == 1
    assert result[0]["ingestion_id"] == "ingestion-002"


def test_deduplicate_source_file_tie_breaker(sample_record):
    """Resolve identical ingestion IDs using source file paths."""

    another_record = {
        **sample_record,
        "source_file": "data/bronze/ingestion-002.json",
    }

    result = deduplicate_records([another_record, sample_record])

    assert len(result) == 1
    assert result[0]["source_file"] == ("data/bronze/ingestion-002.json")


def test_deduplicate_record_index_tie_breaker(sample_record):
    """Resolve remaining ties using the original record order."""

    another_record = {
        **sample_record,
        "value": 35.0,
    }

    result = deduplicate_records([sample_record, another_record])

    assert len(result) == 1
    assert result[0]["value"] == 35.0


def test_deduplicate_retains_latest_invalid_measurement(
    sample_record,
):
    """Preserve the latest upstream state despite quality issues."""

    invalid_record = {
        **sample_record,
        "value": -5.0,
        "is_valid": False,
        "dq_issues": ["NEGATIVE_VALUE"],
        "ingested_at_utc": (sample_record["ingested_at_utc"] + timedelta(hours=1)),
        "ingestion_id": "ingestion-002",
    }

    result = deduplicate_records([sample_record, invalid_record])

    assert len(result) == 1
    assert result[0]["is_valid"] is False
    assert result[0]["dq_issues"] == ["NEGATIVE_VALUE"]
    assert result[0]["value"] == -5.0


def test_deduplicate_does_not_mutate_input(sample_record):
    """Preserve the original input records during deduplication."""

    records = [
        sample_record.copy(),
        sample_record.copy(),
    ]

    original_records = [record.copy() for record in records]

    result = deduplicate_records(records)

    assert records == original_records
    assert len(records) == 2
    assert len(result) == 1


def test_deduplicate_returns_sorted_records(sample_record):
    """Return records ordered by their composite measurement key."""

    another_hour = {
        **sample_record,
        "datetime_from_utc": (sample_record["datetime_from_utc"] + timedelta(hours=1)),
        "datetime_to_utc": (sample_record["datetime_to_utc"] + timedelta(hours=1)),
    }

    another_sensor = {
        **sample_record,
        "sensor_id": 14336462,
    }

    result = deduplicate_records([another_sensor, another_hour, sample_record])

    assert result == [
        sample_record,
        another_hour,
        another_sensor,
    ]
