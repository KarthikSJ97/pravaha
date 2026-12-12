"""Event envelope v1 validation (matches envelope.schema.json required fields)."""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

ENVELOPE_SCHEMA_VERSION = 1


def _non_empty(col_name: str) -> Column:
    return F.col(col_name).isNotNull() & (F.length(F.trim(F.col(col_name).cast("string"))) > 0)


def envelope_valid_expr() -> Column:
    """Boolean column: record satisfies envelope v1 required fields."""
    return (
        (F.col("schema_version") == ENVELOPE_SCHEMA_VERSION)
        & _non_empty("source")
        & _non_empty("source_event_id")
        & _non_empty("ingested_at")
        & _non_empty("payload_format")
        & F.col("payload").isNotNull()
    )


def quarantine_reason_expr() -> Column:
    """Human-readable rejection reason for invalid rows."""
    return (
        F.when(
            F.col("schema_version").isNull() | (F.col("schema_version") != ENVELOPE_SCHEMA_VERSION),
            F.lit("invalid_schema_version"),
        )
        .when(~_non_empty("source"), F.lit("missing_source"))
        .when(~_non_empty("source_event_id"), F.lit("missing_source_event_id"))
        .when(~_non_empty("ingested_at"), F.lit("missing_ingested_at"))
        .when(~_non_empty("payload_format"), F.lit("missing_payload_format"))
        .when(F.col("payload").isNull(), F.lit("missing_payload"))
        .otherwise(F.lit("invalid_envelope"))
    )