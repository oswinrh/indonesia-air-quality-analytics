"""Tests for partitioned Silver Parquet persistence."""

from datetime import UTC, date, datetime, timedelta

import duckdb
import pytest

from src.transformation.silver_writer import (
    get_partition_path,
    read_existing_partition,
    write_partition,
    write_silver_records,
)


@pytest.fixture
def silver_dir(tmp_path):
    """Provide an isolated Silver storage directory."""

    return tmp_path / "silver" / "hourly_measurements"


@pytest.fixture
def sample_record():
    """Provide a complete normalized Silver measurement."""

    return {
        "sensor_id": 6658670,
        "parameter_id": 2,
        "parameter_name": "pm25",
        "unit": "µg/m³",
        "value": 28.0,
        "datetime_from_utc": datetime(2026, 10, 25, 0, tzinfo=UTC),
        "datetime_to_utc": datetime(2026, 10, 25, 1, tzinfo=UTC),
        "datetime_from_local": datetime(2026, 10, 25, 7),
        "datetime_to_local": datetime(2026, 10, 25, 8),
        "utc_offset_minutes": 420,
        "latitude": None,
        "longitude": None,
        "summary_min": 28.0,
        "summary_max": 28.0,
        "summary_avg": 28.0,
        "summary_median": 28.0,
        "summary_q02": 28.0,
        "summary_q25": 28.0,
        "summary_q75": 28.0,
        "summary_q98": 28.0,
        "summary_sd": None,
        "has_flags": False,
        "expected_count": 1,
        "observed_count": 1,
        "percent_complete": 100.0,
        "percent_coverage": 100.0,
        "is_valid": True,
        "dq_issues": [],
        "source": "openaq",
        "ingestion_id": "ingestion-001",
        "ingested_at_utc": datetime(2026, 10, 26, 6, tzinfo=UTC),
        "source_file": "data/bronze/ingestion-001.json",
        "processed_at_utc": datetime(2026, 11, 28, 8, tzinfo=UTC),
        "measurement_date": date(2026, 10, 25),
    }


def test_get_partition_path(silver_dir):
    """Generate a Hive-style UTC date partition path."""

    result = get_partition_path(
        date(2026, 10, 25),
        silver_dir=silver_dir,
    )

    assert result == (silver_dir / "measurement_date=2026-10-25" / "part-000.parquet")


def test_read_nonexistent_partition(silver_dir):
    """Return an empty dataset for a missing partition."""

    partition_path = get_partition_path(
        date(2026, 10, 25),
        silver_dir=silver_dir,
    )

    assert read_existing_partition(partition_path) == []


def test_write_empty_batch(silver_dir):
    """Avoid creating files or directories for empty batches."""

    result = write_silver_records(
        [],
        silver_dir=silver_dir,
    )

    assert result == {}
    assert not silver_dir.exists()


def test_write_initial_partition(sample_record, silver_dir):
    """Persist the first measurement in a new partition."""

    result = write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    assert result == {date(2026, 10, 25): 1}
    assert partition_path.is_file()

    persisted = read_existing_partition(partition_path)

    assert persisted == [sample_record]


def test_write_multiple_partitions(sample_record, silver_dir):
    """Write measurements into separate UTC date partitions."""

    next_day_record = {
        **sample_record,
        "datetime_from_utc": (sample_record["datetime_from_utc"] + timedelta(days=1)),
        "datetime_to_utc": (sample_record["datetime_to_utc"] + timedelta(days=1)),
        "datetime_from_local": (
            sample_record["datetime_from_local"] + timedelta(days=1)
        ),
        "datetime_to_local": (sample_record["datetime_to_local"] + timedelta(days=1)),
        "measurement_date": date(2026, 10, 26),
    }

    result = write_silver_records(
        [sample_record, next_day_record],
        silver_dir=silver_dir,
    )

    assert result == {
        date(2026, 10, 25): 1,
        date(2026, 10, 26): 1,
    }

    assert len(list(silver_dir.rglob("*.parquet"))) == 2


def test_write_idempotent_rerun(sample_record, silver_dir):
    """Avoid rewriting an identical ingestion version."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    original_mtime = partition_path.stat().st_mtime_ns
    original_content = partition_path.read_bytes()

    reprocessed_record = {
        **sample_record,
        "processed_at_utc": (sample_record["processed_at_utc"] + timedelta(hours=1)),
    }

    result = write_silver_records(
        [reprocessed_record],
        silver_dir=silver_dir,
    )

    assert result == {date(2026, 10, 25): 1}

    assert partition_path.stat().st_mtime_ns == original_mtime
    assert partition_path.read_bytes() == original_content

    assert read_existing_partition(partition_path) == [sample_record]


def test_write_preserves_existing_sensors(
    sample_record,
    silver_dir,
):
    """Preserve existing sensors during partition updates."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    another_sensor = {
        **sample_record,
        "sensor_id": 14336462,
        "ingestion_id": "ingestion-002",
    }

    result = write_silver_records(
        [another_sensor],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    persisted = read_existing_partition(partition_path)

    assert result == {date(2026, 10, 25): 2}

    assert {record["sensor_id"] for record in persisted} == {
        6658670,
        14336462,
    }


def test_write_preserves_existing_hours(
    sample_record,
    silver_dir,
):
    """Preserve historical hours when new measurements arrive."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    another_hour = {
        **sample_record,
        "datetime_from_utc": (sample_record["datetime_from_utc"] + timedelta(hours=1)),
        "datetime_to_utc": (sample_record["datetime_to_utc"] + timedelta(hours=1)),
        "datetime_from_local": (
            sample_record["datetime_from_local"] + timedelta(hours=1)
        ),
        "datetime_to_local": (sample_record["datetime_to_local"] + timedelta(hours=1)),
    }

    result = write_silver_records(
        [another_hour],
        silver_dir=silver_dir,
    )

    assert result == {date(2026, 10, 25): 2}


def test_write_updates_corrected_measurement(
    sample_record,
    silver_dir,
):
    """Replace an existing measurement with a newer version."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    corrected_record = {
        **sample_record,
        "value": 32.5,
        "ingestion_id": "ingestion-002",
        "source_file": "data/bronze/ingestion-002.json",
        "ingested_at_utc": (sample_record["ingested_at_utc"] + timedelta(hours=1)),
    }

    result = write_silver_records(
        [corrected_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    persisted = read_existing_partition(partition_path)

    assert result == {date(2026, 10, 25): 1}
    assert persisted == [corrected_record]


def test_write_rejects_older_ingestion_version(
    sample_record,
    silver_dir,
):
    """Prevent stale incoming measurements from replacing newer data."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    older_record = {
        **sample_record,
        "value": 20.0,
        "ingestion_id": "ingestion-000",
        "ingested_at_utc": (sample_record["ingested_at_utc"] - timedelta(hours=1)),
    }

    result = write_silver_records(
        [older_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    assert result == {date(2026, 10, 25): 1}

    assert read_existing_partition(partition_path) == [sample_record]


def test_write_deduplicates_incoming_batch(
    sample_record,
    silver_dir,
):
    """Remove duplicate measurements within an incoming batch."""

    result = write_silver_records(
        [sample_record, sample_record.copy()],
        silver_dir=silver_dir,
    )

    assert result == {date(2026, 10, 25): 1}


def test_write_retains_invalid_measurements(
    sample_record,
    silver_dir,
):
    """Persist structurally valid records with measurement issues."""

    invalid_record = {
        **sample_record,
        "value": None,
        "is_valid": False,
        "dq_issues": [
            "INVALID_VALUE",
            "INVALID_TYPE_VALUE",
        ],
    }

    write_silver_records(
        [invalid_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    persisted = read_existing_partition(partition_path)

    assert persisted == [invalid_record]


def test_write_rejects_invalid_structure(
    sample_record,
    silver_dir,
):
    """Reject structural errors before modifying storage."""

    invalid_record = {
        **sample_record,
        "sensor_id": None,
    }

    with pytest.raises(
        ValueError,
        match="INVALID_SENSOR_ID",
    ):
        write_silver_records(
            [sample_record, invalid_record],
            silver_dir=silver_dir,
        )

    assert not silver_dir.exists()


def test_write_enforces_required_schema(
    sample_record,
    silver_dir,
):
    """Enforce required fields using the DuckDB table schema."""

    invalid_record = {
        **sample_record,
        "is_valid": None,
    }

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    with pytest.raises(duckdb.ConstraintException):
        write_partition(
            [invalid_record],
            partition_path,
        )

    assert not partition_path.exists()
    assert list(partition_path.parent.iterdir()) == []


def test_write_enforces_primary_key(
    sample_record,
    silver_dir,
):
    """Reject duplicate primary keys at the low-level writer."""

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    with pytest.raises(duckdb.ConstraintException):
        write_partition(
            [sample_record, sample_record.copy()],
            partition_path,
        )

    assert not partition_path.exists()
    assert list(partition_path.parent.iterdir()) == []


def test_write_failure_preserves_existing_partition(
    sample_record,
    silver_dir,
):
    """Preserve existing data when schema enforcement fails."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    original_content = partition_path.read_bytes()

    invalid_record = {
        **sample_record,
        "is_valid": None,
    }

    with pytest.raises(duckdb.ConstraintException):
        write_partition(
            [invalid_record],
            partition_path,
        )

    assert partition_path.read_bytes() == original_content

    assert read_existing_partition(partition_path) == [sample_record]

    assert list(partition_path.parent.iterdir()) == [partition_path]


def test_atomic_replace_failure_preserves_partition(
    sample_record,
    silver_dir,
    monkeypatch,
):
    """Preserve existing data if atomic replacement fails."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    original_content = partition_path.read_bytes()

    def fail_replace(*args, **kwargs):
        """Simulate a filesystem replacement failure."""

        raise OSError("Simulated replacement failure")

    monkeypatch.setattr(
        "src.transformation.silver_writer.os.replace",
        fail_replace,
    )

    updated_record = {
        **sample_record,
        "value": 32.5,
    }

    with pytest.raises(
        OSError,
        match="Simulated replacement failure",
    ):
        write_partition(
            [updated_record],
            partition_path,
        )

    assert partition_path.read_bytes() == original_content

    # Verify that the temporary export was cleaned up.
    assert list(partition_path.parent.iterdir()) == [partition_path]


def test_write_preserves_schema_types(
    sample_record,
    silver_dir,
):
    """Verify important data types after Parquet persistence."""

    write_silver_records(
        [sample_record],
        silver_dir=silver_dir,
    )

    partition_path = get_partition_path(
        sample_record["measurement_date"],
        silver_dir=silver_dir,
    )

    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            """
            DESCRIBE SELECT *
            FROM read_parquet(
                ?,
                hive_partitioning = false
            )
            """,
            [str(partition_path)],
        ).fetchall()

    schema = {row[0]: row[1] for row in rows}

    assert len(schema) == 34
    assert schema["sensor_id"] == "BIGINT"
    assert schema["parameter_id"] == "INTEGER"
    assert schema["value"] == "DOUBLE"
    assert schema["is_valid"] == "BOOLEAN"
    assert schema["dq_issues"] == "VARCHAR[]"
    assert schema["measurement_date"] == "DATE"
    assert schema["datetime_from_local"] == "TIMESTAMP"

    assert schema["datetime_from_utc"] == "TIMESTAMP WITH TIME ZONE"
