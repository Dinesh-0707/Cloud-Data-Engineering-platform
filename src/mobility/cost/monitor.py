"""Daily cost collection, budget forecasting and alerting.

Sources
  * AWS Cost Explorer, filtered on the `project` cost-allocation tag (S3, EC2 for
    Databricks clusters, data transfer, ...). Terraform applies that tag everywhere.
  * Databricks `system.billing.usage` joined with `system.billing.list_prices`, filtered on
    the same custom tag, which job clusters and the SQL warehouse carry.

Results are merged into ops.cost_daily (surfaced in Power BI via dbt) and the month-end
forecast is checked against the budget on every pipeline run.
"""

from __future__ import annotations

import calendar
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import date, timedelta

from mobility.logging_utils import get_logger, kv

log = get_logger(__name__)


@dataclass(frozen=True)
class CostRecord:
    usage_date: date
    platform: str  # "aws" | "databricks"
    service: str
    cost_usd: float
    usage_quantity: float | None = None


@dataclass(frozen=True)
class BudgetStatus:
    as_of: date
    month_to_date_usd: float
    forecast_usd: float
    budget_usd: float
    forecast_pct: float
    level: str  # "ok" | "warning" | "critical"

    @property
    def alert(self) -> bool:
        return self.level != "ok"


def evaluate_budget(records: Iterable[CostRecord], budget_usd: float,
                    alert_threshold_pct: float, as_of: date) -> BudgetStatus:
    """Linear month-end forecast from month-to-date spend.

    critical: already over budget; warning: forecast crosses the alert threshold.
    """
    month_start = as_of.replace(day=1)
    mtd = sum(r.cost_usd for r in records if month_start <= r.usage_date <= as_of)
    days_in_month = calendar.monthrange(as_of.year, as_of.month)[1]
    forecast = mtd / as_of.day * days_in_month
    pct = forecast / budget_usd * 100 if budget_usd else 0.0
    if mtd >= budget_usd:
        level = "critical"
    elif pct >= alert_threshold_pct:
        level = "warning"
    else:
        level = "ok"
    return BudgetStatus(as_of, round(mtd, 2), round(forecast, 2), budget_usd, round(pct, 1),
                        level)


def fetch_aws_costs(start: date, end_exclusive: date, tag_key: str, tag_value: str,
                    client=None) -> list[CostRecord]:
    if client is None:
        import boto3

        client = boto3.client("ce", region_name="us-east-1")  # Cost Explorer is global
    records: list[CostRecord] = []
    token = None
    while True:
        kwargs = dict(
            TimePeriod={"Start": start.isoformat(), "End": end_exclusive.isoformat()},
            Granularity="DAILY",
            Metrics=["UnblendedCost"],
            Filter={"Tags": {"Key": tag_key, "Values": [tag_value]}},
            GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}],
        )
        if token:
            kwargs["NextPageToken"] = token
        resp = client.get_cost_and_usage(**kwargs)
        for day in resp["ResultsByTime"]:
            usage_date = date.fromisoformat(day["TimePeriod"]["Start"])
            for group in day.get("Groups", []):
                amount = float(group["Metrics"]["UnblendedCost"]["Amount"])
                if amount:
                    records.append(CostRecord(usage_date, "aws", group["Keys"][0], amount))
        token = resp.get("NextPageToken")
        if not token:
            return records


DATABRICKS_COST_SQL = """
SELECT
  u.usage_date,
  coalesce(u.billing_origin_product, u.sku_name)          AS service,
  sum(u.usage_quantity)                                    AS usage_quantity,
  sum(u.usage_quantity * p.pricing.default)                AS cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON  u.sku_name = p.sku_name
  AND u.cloud = p.cloud
  AND u.usage_start_time >= p.price_start_time
  AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date >= '{start}' AND u.usage_date < '{end}'
  AND u.custom_tags['{tag_key}'] = '{tag_value}'
GROUP BY 1, 2
"""


def fetch_databricks_costs(spark, start: date, end_exclusive: date, tag_key: str,
                           tag_value: str) -> list[CostRecord]:
    rows = spark.sql(DATABRICKS_COST_SQL.format(start=start, end=end_exclusive,
                                                tag_key=tag_key, tag_value=tag_value)).collect()
    return [CostRecord(r.usage_date, "databricks", r.service, float(r.cost_usd or 0),
                       float(r.usage_quantity or 0)) for r in rows]


def collect_costs(spark, cost_cfg: dict, as_of: date, on_databricks: bool) -> list[CostRecord]:
    start = as_of.replace(day=1) - timedelta(days=7)  # small overlap: late billing restates
    end = as_of + timedelta(days=1)
    tag_key, tag_value = cost_cfg["tag_key"], cost_cfg["tag_value"]
    records: list[CostRecord] = []
    try:
        records += fetch_aws_costs(start, end, tag_key, tag_value)
    except Exception as exc:  # noqa: BLE001 - missing creds locally is expected
        log.warning("AWS cost collection skipped", extra=kv(error=str(exc)))
    if on_databricks:
        try:
            records += fetch_databricks_costs(spark, start, end, tag_key, tag_value)
        except Exception as exc:  # noqa: BLE001 - system tables need explicit grants
            log.warning("Databricks cost collection skipped", extra=kv(error=str(exc)))
    return records


def run_cost_report(spark, config, as_of: date | None = None) -> BudgetStatus:
    from pyspark.sql import functions as F

    from mobility.notify import send_alert
    from mobility.spark.session import is_databricks, table_name
    from mobility.spark.silver import merge_into

    as_of = as_of or date.today() - timedelta(days=1)  # yesterday is the last full day
    cost_cfg = config.cost
    records = collect_costs(spark, cost_cfg, as_of, is_databricks())

    if records:
        df = spark.createDataFrame([asdict(r) for r in records],
                                   "usage_date date, platform string, service string, "
                                   "cost_usd double, usage_quantity double")
        df = df.withColumn("_loaded_at", F.current_timestamp())
        merge_into(spark, df, table_name(config, "ops", "cost_daily"),
                   ["usage_date", "platform", "service"])

    status = evaluate_budget(records, float(cost_cfg["monthly_budget_usd"]),
                             float(cost_cfg["alert_threshold_pct"]), as_of)
    log.info("Cost report", extra=kv(**{k: str(v) for k, v in asdict(status).items()},
                                     records=len(records)))
    if status.alert:
        send_alert(
            f"NYC Mobility platform cost {status.level.upper()}",
            f"Month-to-date ${status.month_to_date_usd:,.2f}; forecast "
            f"${status.forecast_usd:,.2f} ({status.forecast_pct}% of "
            f"${status.budget_usd:,.0f} budget) as of {status.as_of}.",
            severity=status.level,
        )
    return status
