"""Deduplicate Silver-layer hourly air quality measurements.

Use DuckDB window functions to retain the latest ingested version
of each measurement while preserving its original data lineage.
"""

import logging

import duckdb

logger = logging.getLogger(__name__)


# Deduplicate measurement keys using the latest ingestion version.
DEDUPLICATION_SQL = """
SELECT * EXCLUDE (_record_index)
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY
                sensor_id,
                parameter_id,
                datetime_from_utc
            ORDER BY
                ingested_at_utc DESC,
                ingestion_id DESC,
                source_file DESC,
                _record_index DESC
        ) AS row_num
    FROM staged_measurements
)
WHERE row_num = 1
ORDER BY
    sensor_id,
    parameter_id,
    datetime_from_utc
"""


def deduplicate_records(records: list[dict]) -> list[dict]:
    """Retain the latest ingestion version of each measurement.

    Measurement grain:
        sensor_id + parameter_id + datetime_from_utc

    DuckDB determines the winning record for each measurement key.
    The original Python records are returned to preserve their
    data types and avoid unnecessary conversions.

    Args:
        records: Structurally valid measurement records.

    Returns:
        Deduplicated measurement records.
    """

    if not records:
        return []

    # Create an isolated in-memory DuckDB database.
    with duckdb.connect(":memory:") as conn:
        conn.execute("SET TimeZone = 'UTC'")

        # Stage only the attributes required for deduplication.
        # The record index links each staged row to its original record.
        conn.execute("""
            CREATE TABLE staged_measurements (
                _record_index BIGINT NOT NULL,
                sensor_id BIGINT NOT NULL,
                parameter_id INTEGER NOT NULL,
                datetime_from_utc TIMESTAMPTZ NOT NULL,
                ingested_at_utc TIMESTAMPTZ NOT NULL,
                ingestion_id VARCHAR NOT NULL,
                source_file VARCHAR NOT NULL
            )
        """)

        staged_records = [
            (
                index,
                record["sensor_id"],
                record["parameter_id"],
                record["datetime_from_utc"],
                record["ingested_at_utc"],
                record["ingestion_id"],
                record["source_file"],
            )
            for index, record in enumerate(records)
        ]

        conn.executemany(
            """
            INSERT INTO staged_measurements
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            staged_records,
        )

        # Identify the winning record index for each measurement.
        winning_indices = conn.execute("""
            SELECT _record_index
            FROM staged_measurements
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY
                    sensor_id,
                    parameter_id,
                    datetime_from_utc
                ORDER BY
                    ingested_at_utc DESC,
                    ingestion_id DESC,
                    source_file DESC,
                    _record_index DESC
            ) = 1
            ORDER BY
                sensor_id,
                parameter_id,
                datetime_from_utc
        """).fetchall()

    # Retrieve the original records without altering their data types.
    deduplicated_records = [records[index] for (index,) in winning_indices]

    logger.info(
        "Deduplication completed | Input: %s | Output: %s | Removed: %s",
        len(records),
        len(deduplicated_records),
        len(records) - len(deduplicated_records),
    )

    return deduplicated_records
