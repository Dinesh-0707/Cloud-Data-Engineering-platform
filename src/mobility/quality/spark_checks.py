"""Apply quality rules to a Spark DataFrame in a single pass."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from mobility.quality.report import QualityReport
from mobility.quality.rules import Rule, validate_rules

DQ_RESULTS_SCHEMA = StructType(
    [
        StructField("dataset", StringType()),
        StructField("batch_id", LongType()),
        StructField("run_id", StringType()),
        StructField("rule", StringType()),
        StructField("severity", StringType()),
        StructField("expression", StringType()),
        StructField("failed_rows", LongType()),
        StructField("total_rows", LongType()),
        StructField("checked_at", TimestampType()),
    ]
)


def _passes(rule: Rule) -> Column:
    # NULL -> failed: a rule that cannot be evaluated is not a pass
    return F.coalesce(F.expr(rule.expr), F.lit(False))


def _failed_names(rules: list[Rule]) -> Column:
    if not rules:
        return F.array().cast("array<string>")
    return F.filter(
        F.array(*[F.when(~_passes(r), F.lit(r.name)) for r in rules]), lambda x: x.isNotNull()
    )


def apply_rules(df: DataFrame, rules: list[Rule], dataset: str, batch_id: int | None = None,
                run_id: str | None = None) -> tuple[DataFrame, DataFrame, QualityReport]:
    """Returns (valid rows, quarantined rows, report). Cache `df` before calling."""
    validate_rules(rules)
    errors = [r for r in rules if r.severity == "error"]
    warns = [r for r in rules if r.severity == "warn"]

    flagged = df.withColumn("_dq_errors", _failed_names(errors)).withColumn(
        "_dq_warnings", _failed_names(warns)
    )

    aggs = [F.count(F.lit(1)).alias("__total"),
            F.sum((F.size("_dq_errors") > 0).cast(IntegerType())).alias("__error_rows")]
    aggs += [F.sum((~_passes(r)).cast(IntegerType())).alias(r.name) for r in rules]
    stats = flagged.agg(*aggs).collect()[0].asDict()

    report = QualityReport(
        dataset=dataset,
        total_rows=int(stats.pop("__total") or 0),
        error_rows=int(stats.pop("__error_rows") or 0),
        rule_failures={k: int(v or 0) for k, v in stats.items()},
        rules=rules,
        batch_id=batch_id,
        run_id=run_id,
    )
    valid = flagged.filter(F.size("_dq_errors") == 0).drop("_dq_errors", "_dq_warnings")
    quarantine = flagged.filter(F.size("_dq_errors") > 0).withColumn(
        "_dq_checked_at", F.current_timestamp()
    )
    return valid, quarantine, report
