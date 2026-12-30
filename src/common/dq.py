"""Data quality framework for silver tables.

Two layers of protection:
  1. Hard rules -> Delta `CHECK` constraints on Databricks (fail bad writes).
  2. Soft rules -> row-level `_dq_flags ARRAY<STRING>` + aggregated `silver.dq_results`
     audit table so anomalies are visible without silently dropping runs.

Free Edition does not include Lakeflow Declarative Pipelines (DLT) expectations,
so implementing a clean PySpark DQ module demonstrates the exact same pattern.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, SparkSession, functions as F


@dataclass(frozen=True)
class DQRule:
    name: str
    condition: Column  # evaluates True when row is VALID
    severity: str = "warn"  # "warn" | "error"


def apply_dq_rules(df: DataFrame, rules: list[DQRule]) -> DataFrame:
    """Attach `_dq_flags` array listing every failed rule name (empty array = clean)."""
    flag_exprs = [
        F.when(~F.coalesce(r.condition, F.lit(True)), F.lit(r.name))
        for r in rules
    ]
    return df.withColumn("_dq_flags", F.array_compact(F.array(*flag_exprs)))


def summarize_dq(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    rules: list[DQRule],
    run_id: str,
) -> DataFrame:
    """Compute per-rule pass/fail counts for `silver.dq_results`."""
    total = df.count()
    now = datetime.now(timezone.utc)
    agg_exprs = [
        F.sum(F.when(F.array_contains(F.col("_dq_flags"), r.name), 1).otherwise(0)).alias(r.name)
        for r in rules
    ]
    counts = df.agg(*agg_exprs).collect()[0].asDict() if (total > 0 and rules) else {}
    rows = []
    for r in rules:
        failed = int(counts.get(r.name) or 0)
        passed = total - failed
        rows.append({
            "run_id": run_id,
            "checked_at_utc": now,
            "table_name": table_name,
            "rule_name": r.name,
            "severity": r.severity,
            "total_rows": total,
            "passed_rows": passed,
            "failed_rows": failed,
            "pass_rate": round(passed / total, 6) if total > 0 else 1.0,
        })
    return spark.createDataFrame(rows)
