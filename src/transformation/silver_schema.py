"""Define the schema for Silver-layer hourly air quality measurements.

The schema provides a consistent data contract for transformation,
validation, deduplication, and Parquet persistence.
"""

# DuckDB table definition for standardized hourly measurements.
HOURLY_MEASUREMENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hourly_measurements (
    -- Measurement identifiers
    sensor_id BIGINT NOT NULL,
    parameter_id INTEGER NOT NULL,
    parameter_name VARCHAR NOT NULL,
    unit VARCHAR NOT NULL,

    -- Measurement value
    value DOUBLE,

    -- Measurement period
    datetime_from_utc TIMESTAMPTZ NOT NULL,
    datetime_to_utc TIMESTAMPTZ NOT NULL,
    datetime_from_local TIMESTAMP,
    datetime_to_local TIMESTAMP,
    utc_offset_minutes INTEGER,

    -- Geographic coordinates
    latitude DOUBLE,
    longitude DOUBLE,

    -- Measurement statistics
    summary_min DOUBLE,
    summary_max DOUBLE,
    summary_avg DOUBLE,
    summary_median DOUBLE,
    summary_q02 DOUBLE,
    summary_q25 DOUBLE,
    summary_q75 DOUBLE,
    summary_q98 DOUBLE,
    summary_sd DOUBLE,

    -- Source data quality attributes
    has_flags BOOLEAN,
    expected_count INTEGER,
    observed_count INTEGER,
    percent_complete DOUBLE,
    percent_coverage DOUBLE,

    -- Derived data quality attributes
    is_valid BOOLEAN NOT NULL,
    dq_issues VARCHAR[] NOT NULL,

    -- Data lineage and audit attributes
    source VARCHAR NOT NULL,
    ingestion_id VARCHAR NOT NULL,
    ingested_at_utc TIMESTAMPTZ NOT NULL,
    source_file VARCHAR NOT NULL,
    processed_at_utc TIMESTAMPTZ NOT NULL,

    -- Partitioning attribute derived from UTC measurement time
    measurement_date DATE NOT NULL,

    -- Enforce uniqueness at the measurement grain
    PRIMARY KEY (
        sensor_id,
        parameter_id,
        datetime_from_utc
    )
);
"""
