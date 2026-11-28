"""Persist Silver-layer hourly measurements as partitioned Parquet.

Merge incoming measurements with existing partitions, enforce the
Silver schema, and atomically replace affected Parquet files.
"""

import logging
import os
from collections import defaultdict
from datetime import date
from pathlib import Path
from uuid import uuid4

import duckdb

from src.transformation.data_quality import validate_structure
from src.transformation.silver_deduplicator import deduplicate_records
from src.transformation.silver_schema import HOURLY_MEASUREMENTS_SCHEMA

logger = logging.getLogger(__name__)

SILVER_DIR = Path("data/silver/hourly_measurements")
PARQUET_FILENAME = "part-000.parquet"


def get_partition_path(
    measurement_date: date,
    silver_dir: Path = SILVER_DIR,
) -> Path:
    """Return the Parquet file path for a UTC measurement date."""

    return (
        silver_dir
        / f"measurement_date={measurement_date.isoformat()}"
        / PARQUET_FILENAME
    )


def read_existing_partition(
    partition_path: Path,
) -> list[dict]:
    """Read existing Silver measurements from a Parquet partition."""

    if not partition_path.exists():
        return []

    with duckdb.connect(":memory:") as conn:
        conn.execute("SET TimeZone = 'UTC'")

        # Disable Hive partition inference because measurement_date
        # is already physically stored in the Parquet file.
        cursor = conn.execute(
            """
            SELECT *
            FROM read_parquet(
                ?,
                hive_partitioning = false
            )
            """,
            [str(partition_path)],
        )

        columns = [description[0] for description in cursor.description]

        records = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    logger.info(
        "Read existing partition | Path: %s | Records: %s",
        partition_path,
        len(records),
    )

    return records


def write_partition(
    records: list[dict],
    partition_path: Path,
) -> int:
    """Write a complete Silver partition using atomic replacement.

    The supplied records must already be normalized and deduplicated.
    """

    if not records:
        return 0

    partition_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    # Keep the temporary file on the same filesystem as the
    # destination to support atomic replacement.
    temporary_path = partition_path.with_name(
        f".{partition_path.name}.{uuid4().hex}.tmp"
    )

    try:
        with duckdb.connect(":memory:") as conn:
            conn.execute("SET TimeZone = 'UTC'")

            # Reuse the existing Silver data contract.
            conn.execute(HOURLY_MEASUREMENTS_SCHEMA)

            # Retrieve the canonical column order from DuckDB.
            columns = [
                row[0]
                for row in conn.execute("DESCRIBE hourly_measurements").fetchall()
            ]

            placeholders = ", ".join("?" for _ in columns)

            # Explicitly map dictionaries to schema column order.
            rows = [tuple(record[column] for column in columns) for record in records]

            conn.executemany(
                f"""
                INSERT INTO hourly_measurements
                VALUES ({placeholders})
                """,
                rows,
            )

            # Export the typed and constrained table to Parquet.
            conn.execute(
                """
                COPY (
                    SELECT *
                    FROM hourly_measurements
                    ORDER BY
                        sensor_id,
                        parameter_id,
                        datetime_from_utc
                )
                TO ?
                (
                    FORMAT PARQUET,
                    COMPRESSION ZSTD
                )
                """,
                [str(temporary_path)],
            )

        # Replace the destination only after the export succeeds.
        os.replace(temporary_path, partition_path)

    finally:
        # Remove incomplete temporary files if an error occurs.
        temporary_path.unlink(missing_ok=True)

    logger.info(
        "Silver partition written | Path: %s | Records: %s",
        partition_path,
        len(records),
    )

    return len(records)


def write_silver_records(
    records: list[dict],
    silver_dir: Path = SILVER_DIR,
) -> dict[date, int]:
    """Merge and persist normalized Silver measurements.

    Group incoming measurements by UTC measurement date, merge
    them with existing partitions, and retain the latest ingestion
    version of each measurement.

    Args:
        records: Validated and normalized Silver records.
        silver_dir: Root directory for Silver measurements.

    Returns:
        Mapping of affected partition dates to final row counts.
    """

    if not records:
        return {}

    partitions: dict[date, list[dict]] = defaultdict(list)

    # Validate incoming structural attributes before modifying
    # any existing partition.
    for record in records:
        issues = validate_structure(record)

        if issues:
            raise ValueError(f"Invalid Silver record: {', '.join(issues)}")

        partitions[record["measurement_date"]].append(record)

    partition_counts = {}

    for measurement_date, incoming_records in sorted(partitions.items()):
        partition_path = get_partition_path(
            measurement_date=measurement_date,
            silver_dir=silver_dir,
        )

        existing_records = read_existing_partition(partition_path)

        # Put existing records last so an exact ingestion-version
        # tie retains the already persisted record.
        merged_records = incoming_records + existing_records

        deduplicated_records = deduplicate_records(merged_records)

        # Skip unchanged partitions during identical reruns.
        if deduplicated_records == existing_records:
            partition_counts[measurement_date] = len(existing_records)

            logger.info(
                "Silver partition unchanged | Date: %s",
                measurement_date,
            )

            continue

        written_count = write_partition(
            records=deduplicated_records,
            partition_path=partition_path,
        )

        partition_counts[measurement_date] = written_count

        logger.info(
            "Silver partition merged | Date: %s | "
            "Existing: %s | Incoming: %s | Final: %s",
            measurement_date,
            len(existing_records),
            len(incoming_records),
            written_count,
        )

    return partition_counts
