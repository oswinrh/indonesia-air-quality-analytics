"""Tests for Bronze-to-Silver measurement transformations."""

import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from src.transformation.silver_transformer import (
    flatten_measurement,
    parse_utc_timestamp,
    transform_bronze_directory,
    transform_bronze_file,
)


@pytest.fixture
def sample_metadata():
    """Provide representative Bronze ingestion metadata."""

    return {
        "source": "openaq",
        "sensor_id": 6658670,
        "ingestion_id": "test-ingestion-id",
        "ingested_at_utc": "2026-10-26T06:18:11Z",
    }


@pytest.fixture
def sample_measurement():
    """Provide a representative hourly OpenAQ PM2.5 measurement."""

    return {
        "value": 28.0,
        "parameter": {
            "id": 2,
            "name": "pm25",
            "units": "µg/m³",
        },
        "period": {
            "label": "1hour",
            "interval": "01:00:00",
            "datetimeFrom": {
                "utc": "2026-10-25T00:00:00Z",
                "local": "2026-10-25T07:00:00+07:00",
            },
            "datetimeTo": {
                "utc": "2026-10-25T01:00:00Z",
                "local": "2026-10-25T08:00:00+07:00",
            },
        },
        "coordinates": None,
        "summary": {
            "min": 28.0,
            "max": 28.0,
            "avg": 28.0,
            "median": 28.0,
            "q02": 28.0,
            "q25": 28.0,
            "q75": 28.0,
            "q98": 28.0,
            "sd": None,
        },
        "flagInfo": {
            "hasFlags": False,
        },
        "coverage": {
            "expectedCount": 1,
            "observedCount": 1,
            "percentComplete": 100.0,
            "percentCoverage": 100.0,
        },
    }


@pytest.fixture
def sample_bronze_file(
    tmp_path,
    sample_metadata,
    sample_measurement,
):
    """Create an isolated Bronze JSON file for testing."""

    sensor_dir = tmp_path / "sensor_id=6658670"
    sensor_dir.mkdir()

    file_path = sensor_dir / "sample.json"

    payload = {
        "metadata": sample_metadata,
        "response": {
            "results": [sample_measurement],
        },
    }

    file_path.write_text(
        json.dumps(payload),
        encoding="utf-8",
    )

    return file_path


def test_parse_utc_timestamp():
    """Normalize timezone-aware timestamps to UTC."""

    result = parse_utc_timestamp("2026-10-25T07:00:00+07:00")

    assert result == datetime(2026, 10, 25, tzinfo=UTC)
    assert result.tzinfo == UTC


def test_parse_utc_timestamp_rejects_naive_timestamp():
    """Reject timestamps without timezone information."""

    with pytest.raises(ValueError, match="timezone"):
        parse_utc_timestamp("2026-10-25T00:00:00")


def test_flatten_measurement(
    sample_metadata,
    sample_measurement,
):
    """Flatten nested attributes into the expected Silver structure."""

    processed_at = datetime(2026, 11, 28, tzinfo=UTC)

    record = flatten_measurement(
        measurement=sample_measurement,
        metadata=sample_metadata,
        source_file=Path("data/bronze/sample.json"),
        processed_at=processed_at,
    )

    # Verify the expected number of Silver columns.
    assert len(record) == 34

    # Verify measurement attributes.
    assert record["sensor_id"] == 6658670
    assert record["parameter_id"] == 2
    assert record["parameter_name"] == "pm25"
    assert record["unit"] == "µg/m³"
    assert record["value"] == 28.0

    # Verify UTC and local timestamps.
    assert record["datetime_from_utc"] == datetime(2026, 10, 25, tzinfo=UTC)
    assert record["datetime_to_utc"] == datetime(2026, 10, 25, 1, tzinfo=UTC)
    assert record["datetime_from_local"] == datetime(2026, 10, 25, 7)
    assert record["datetime_to_local"] == datetime(2026, 10, 25, 8)
    assert record["utc_offset_minutes"] == 420

    # Verify statistics and coverage.
    assert record["summary_avg"] == 28.0
    assert record["expected_count"] == 1
    assert record["observed_count"] == 1
    assert record["percent_complete"] == 100.0
    assert record["percent_coverage"] == 100.0
    assert record["has_flags"] is False

    # Verify data lineage.
    assert record["source"] == "openaq"
    assert record["ingestion_id"] == "test-ingestion-id"
    assert record["source_file"] == "data/bronze/sample.json"
    assert record["processed_at_utc"] == processed_at
    assert record["measurement_date"] == date(2026, 10, 25)

    # Data quality validation is performed separately.
    assert record["is_valid"] is None
    assert record["dq_issues"] == []


def test_flatten_measurement_handles_null_attributes(
    sample_metadata,
    sample_measurement,
):
    """Preserve missing optional attributes as null values."""

    sample_measurement["coordinates"] = None
    sample_measurement["summary"] = None
    sample_measurement["coverage"] = None
    sample_measurement["flagInfo"] = None
    sample_measurement["value"] = None

    record = flatten_measurement(
        measurement=sample_measurement,
        metadata=sample_metadata,
        source_file=Path("sample.json"),
        processed_at=datetime.now(UTC),
    )

    assert record["latitude"] is None
    assert record["longitude"] is None
    assert record["summary_avg"] is None
    assert record["percent_coverage"] is None
    assert record["has_flags"] is None
    assert record["value"] is None


def test_transform_bronze_file(sample_bronze_file):
    """Transform measurements from a single Bronze JSON file."""

    records = transform_bronze_file(sample_bronze_file)

    assert len(records) == 1
    assert records[0]["sensor_id"] == 6658670
    assert records[0]["value"] == 28.0
    assert records[0]["source_file"] == sample_bronze_file.as_posix()


def test_transform_bronze_directory(
    tmp_path,
    sample_bronze_file,
):
    """Discover and transform files for a selected sensor."""

    records = transform_bronze_directory(
        bronze_dir=tmp_path,
        sensor_id=6658670,
    )

    assert len(records) == 1
    assert records[0]["sensor_id"] == 6658670


def test_transform_bronze_directory_missing(tmp_path):
    """Raise an error when the requested directory does not exist."""

    with pytest.raises(FileNotFoundError):
        transform_bronze_directory(
            bronze_dir=tmp_path,
            sensor_id=999999,
        )
