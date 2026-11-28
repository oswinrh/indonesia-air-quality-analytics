"""Validate Silver-layer air quality measurement records.

Separate structural errors from measurement quality issues.
Structural errors require quarantine, while measurement quality
issues are retained for downstream monitoring and analysis.
"""

import math
from datetime import UTC, date, datetime, timedelta


def is_positive_integer(value: object) -> bool:
    """Check whether a value is a positive integer."""

    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def is_finite_number(value: object) -> bool:
    """Check whether a value is a finite numeric measurement.

    Reject booleans, non-numeric values, NaN, infinity,
    and integers that exceed floating-point representation.
    """

    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False

    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def is_aware_datetime(value: object) -> bool:
    """Check whether a datetime contains timezone information."""

    return isinstance(value, datetime) and value.utcoffset() is not None


def is_non_empty_string(value: object) -> bool:
    """Check whether a value is a non-empty string."""

    return isinstance(value, str) and bool(value.strip())


def validate_structure(record: dict) -> list[str]:
    """Identify structural errors that prevent Silver persistence.

    Validate measurement identifiers, timestamps, partition keys,
    and required lineage attributes before deduplication.
    """

    issues = []

    # Validate measurement identifiers and storage ranges.
    sensor_id = record.get("sensor_id")
    parameter_id = record.get("parameter_id")

    if not is_positive_integer(sensor_id) or sensor_id > 2**63 - 1:
        issues.append("INVALID_SENSOR_ID")

    if not is_positive_integer(parameter_id) or parameter_id > 2**31 - 1:
        issues.append("INVALID_PARAMETER_ID")

    # Validate required parameter metadata.
    if not is_non_empty_string(record.get("parameter_name")):
        issues.append("MISSING_PARAMETER_NAME")

    if not is_non_empty_string(record.get("unit")):
        issues.append("MISSING_UNIT")

    # Validate the hourly measurement period.
    start = record.get("datetime_from_utc")
    end = record.get("datetime_to_utc")

    if not is_aware_datetime(start) or not is_aware_datetime(end):
        issues.append("INVALID_TIMESTAMP")
    elif end.astimezone(UTC) - start.astimezone(UTC) != timedelta(hours=1):
        issues.append("INVALID_PERIOD")

    # Validate required source lineage attributes.
    required_lineage_fields = {
        "source": "MISSING_SOURCE",
        "ingestion_id": "MISSING_INGESTION_ID",
        "source_file": "MISSING_SOURCE_FILE",
    }

    for field, issue in required_lineage_fields.items():
        if not is_non_empty_string(record.get(field)):
            issues.append(issue)

    # Validate ingestion and processing timestamps.
    ingested_at = record.get("ingested_at_utc")
    processed_at = record.get("processed_at_utc")

    if not is_aware_datetime(ingested_at):
        issues.append("INVALID_INGESTION_TIMESTAMP")

    if not is_aware_datetime(processed_at):
        issues.append("INVALID_PROCESSING_TIMESTAMP")

    # Validate the UTC date used for Silver partitioning.
    measurement_date = record.get("measurement_date")

    if not isinstance(measurement_date, date) or isinstance(measurement_date, datetime):
        issues.append("INVALID_MEASUREMENT_DATE")
    elif is_aware_datetime(start) and measurement_date != start.astimezone(UTC).date():
        issues.append("MEASUREMENT_DATE_MISMATCH")

    return issues


def validate_measurement(
    record: dict,
    completeness_threshold: float = 100.0,
    coverage_threshold: float = 100.0,
) -> list[str]:
    """Identify measurement quality issues without dropping records."""

    issues = []

    # Validate the measurement value.
    value = record.get("value")

    if value is None:
        issues.append("MISSING_VALUE")
    elif not is_finite_number(value):
        issues.append("INVALID_VALUE")
    elif record.get("parameter_name") == "pm25" and value < 0:
        issues.append("NEGATIVE_VALUE")

    # Preserve upstream quality flags.
    if record.get("has_flags") is True:
        issues.append("SOURCE_QUALITY_FLAG")

    # Validate measurement completeness.
    percent_complete = record.get("percent_complete")

    if percent_complete is not None:
        if not is_finite_number(percent_complete) or not 0 <= percent_complete <= 100:
            issues.append("INVALID_COMPLETENESS")
        elif percent_complete < completeness_threshold:
            issues.append("INCOMPLETE_MEASUREMENT")

    # Validate measurement coverage.
    percent_coverage = record.get("percent_coverage")

    if percent_coverage is not None:
        if not is_finite_number(percent_coverage) or not 0 <= percent_coverage <= 100:
            issues.append("INVALID_COVERAGE")
        elif percent_coverage < coverage_threshold:
            issues.append("INCOMPLETE_COVERAGE")

    return issues


def validate_record(record: dict) -> dict:
    """Return a measurement record enriched with data quality results.

    Avoid modifying the original transformed record.
    """

    validated_record = record.copy()

    structural_issues = validate_structure(record)
    measurement_issues = validate_measurement(record)

    issues = structural_issues + measurement_issues

    validated_record["is_valid"] = not issues
    validated_record["dq_issues"] = issues

    return validated_record


def validate_records(
    records: list[dict],
) -> tuple[list[dict], list[dict]]:
    """Separate structurally valid records from quarantined records.

    Records with measurement quality issues remain eligible for Silver
    persistence, but are marked as invalid for downstream analytics.
    """

    accepted_records = []
    quarantined_records = []

    for record in records:
        validated_record = validate_record(record)

        if validate_structure(record):
            quarantined_records.append(validated_record)
        else:
            accepted_records.append(validated_record)

    return accepted_records, quarantined_records
