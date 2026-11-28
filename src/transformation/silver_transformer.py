"""Transform raw Bronze OpenAQ responses into standardized Silver records."""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path

logger = logging.getLogger(__name__)

BRONZE_DIR = Path("data/bronze/openaq")


def parse_utc_timestamp(value: str) -> datetime:
    """Parse a timezone-aware timestamp and normalize it to UTC."""

    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        raise ValueError("Timestamp must include timezone information.")

    return timestamp.astimezone(UTC)


def flatten_measurement(
    measurement: dict,
    metadata: dict,
    source_file: Path,
    processed_at: datetime,
) -> dict:
    """Flatten a single OpenAQ measurement into the Silver schema.

    Preserve measurement attributes, statistics, coverage information,
    and ingestion metadata for downstream processing.
    """

    # Extract nested measurement attributes.
    parameter = measurement["parameter"]
    period = measurement["period"]

    coordinates = measurement.get("coordinates") or {}
    summary = measurement.get("summary") or {}
    coverage = measurement.get("coverage") or {}
    flag_info = measurement.get("flagInfo") or {}

    # Normalize measurement timestamps to UTC.
    datetime_from_utc = parse_utc_timestamp(period["datetimeFrom"]["utc"])

    datetime_to_utc = parse_utc_timestamp(period["datetimeTo"]["utc"])

    # Preserve local timestamps and their UTC offset.
    local_from = period["datetimeFrom"].get("local")
    local_to = period["datetimeTo"].get("local")

    datetime_from_local = datetime.fromisoformat(local_from) if local_from else None

    datetime_to_local = datetime.fromisoformat(local_to) if local_to else None

    utc_offset = (
        datetime_from_local.utcoffset() if datetime_from_local is not None else None
    )

    utc_offset_minutes = (
        int(utc_offset.total_seconds() / 60) if utc_offset is not None else None
    )

    return {
        # Measurement identifiers
        "sensor_id": metadata["sensor_id"],
        "parameter_id": parameter["id"],
        "parameter_name": parameter["name"],
        "unit": parameter["units"],
        # Measurement value
        "value": measurement.get("value"),
        # Measurement period
        "datetime_from_utc": datetime_from_utc,
        "datetime_to_utc": datetime_to_utc,
        "datetime_from_local": (
            datetime_from_local.replace(tzinfo=None)
            if datetime_from_local is not None
            else None
        ),
        "datetime_to_local": (
            datetime_to_local.replace(tzinfo=None)
            if datetime_to_local is not None
            else None
        ),
        "utc_offset_minutes": utc_offset_minutes,
        # Geographic coordinates
        "latitude": coordinates.get("latitude"),
        "longitude": coordinates.get("longitude"),
        # Measurement statistics
        "summary_min": summary.get("min"),
        "summary_max": summary.get("max"),
        "summary_avg": summary.get("avg"),
        "summary_median": summary.get("median"),
        "summary_q02": summary.get("q02"),
        "summary_q25": summary.get("q25"),
        "summary_q75": summary.get("q75"),
        "summary_q98": summary.get("q98"),
        "summary_sd": summary.get("sd"),
        # Source data quality attributes
        "has_flags": flag_info.get("hasFlags"),
        "expected_count": coverage.get("expectedCount"),
        "observed_count": coverage.get("observedCount"),
        "percent_complete": coverage.get("percentComplete"),
        "percent_coverage": coverage.get("percentCoverage"),
        # Data quality attributes populated during validation
        "is_valid": None,
        "dq_issues": [],
        # Data lineage and audit attributes
        "source": metadata["source"],
        "ingestion_id": metadata["ingestion_id"],
        "ingested_at_utc": parse_utc_timestamp(metadata["ingested_at_utc"]),
        "source_file": source_file.as_posix(),
        "processed_at_utc": processed_at,
        # Partitioning attribute
        "measurement_date": datetime_from_utc.date(),
    }


def transform_bronze_file(
    file_path: Path,
    processed_at: datetime | None = None,
) -> list[dict]:
    """Transform all measurements from a single Bronze JSON file."""

    processed_at = processed_at or datetime.now(UTC)

    with file_path.open(encoding="utf-8") as file:
        data = json.load(file)

    metadata = data["metadata"]
    measurements = data["response"]["results"]

    records = [
        flatten_measurement(
            measurement=measurement,
            metadata=metadata,
            source_file=file_path,
            processed_at=processed_at,
        )
        for measurement in measurements
    ]

    logger.info(
        "Transformed %s | Records %s",
        file_path.name,
        len(records),
    )

    return records


def transform_bronze_directory(
    bronze_dir: Path = BRONZE_DIR,
    sensor_id: int | None = None,
) -> list[dict]:
    """Transform Bronze JSON files for one or all available sensors."""

    if sensor_id is not None:
        bronze_dir = bronze_dir / f"sensor_id={sensor_id}"

    if not bronze_dir.is_dir():
        raise FileNotFoundError(f"Bronze directory does not exist: {bronze_dir}")

    # Use a consistent processing timestamp across the batch.
    processed_at = datetime.now(UTC)

    records = []

    for file_path in sorted(bronze_dir.rglob("*.json")):
        records.extend(
            transform_bronze_file(
                file_path=file_path,
                processed_at=processed_at,
            )
        )

    logger.info(
        "Bronze transformation completed | Total records %s",
        len(records),
    )

    return records
