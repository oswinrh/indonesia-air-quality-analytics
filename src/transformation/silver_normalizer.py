"""Normalize validated measurements for Silver storage.

Convert incompatible optional values to null while preserving
data quality issue codes and original Bronze lineage.
"""

from src.transformation.data_quality import is_finite_number

# Nullable floating-point columns in the Silver schema.
DOUBLE_COLUMNS = (
    "value",
    "latitude",
    "longitude",
    "summary_min",
    "summary_max",
    "summary_avg",
    "summary_median",
    "summary_q02",
    "summary_q25",
    "summary_q75",
    "summary_q98",
    "summary_sd",
    "percent_complete",
    "percent_coverage",
)


# Nullable integer columns in the Silver schema.
INTEGER_COLUMNS = (
    "utc_offset_minutes",
    "expected_count",
    "observed_count",
)


def normalize_record(record: dict) -> dict:
    """Normalize optional numeric and boolean storage attributes.

    Preserve valid values and replace incompatible values with None.
    Record normalization issues without modifying the input record.
    """

    normalized = record.copy()
    issues = list(record["dq_issues"])

    # Normalize floating-point columns.
    for column in DOUBLE_COLUMNS:
        value = normalized.get(column)

        if value is None:
            continue

        if is_finite_number(value):
            normalized[column] = float(value)
        else:
            normalized[column] = None
            issues.append(f"INVALID_TYPE_{column.upper()}")

    # Normalize integer columns.
    for column in INTEGER_COLUMNS:
        value = normalized.get(column)

        if value is None:
            continue

        # DuckDB INTEGER uses a signed 32-bit integer.
        if (
            isinstance(value, int)
            and not isinstance(value, bool)
            and -(2**31) <= value <= 2**31 - 1
        ):
            continue

        normalized[column] = None
        issues.append(f"INVALID_TYPE_{column.upper()}")

    # Preserve valid boolean values and unknown source flags.
    has_flags = normalized.get("has_flags")

    if has_flags is not None and not isinstance(has_flags, bool):
        normalized["has_flags"] = None
        issues.append("INVALID_TYPE_HAS_FLAGS")

    # Preserve existing DQ issues and remove duplicate issue codes.
    normalized["dq_issues"] = list(dict.fromkeys(issues))

    # Normalization errors must also affect measurement validity.
    normalized["is_valid"] = record["is_valid"] is True and not normalized["dq_issues"]

    return normalized


def normalize_records(records: list[dict]) -> list[dict]:
    """Normalize a batch of validated Silver measurements."""

    return [normalize_record(record) for record in records]
