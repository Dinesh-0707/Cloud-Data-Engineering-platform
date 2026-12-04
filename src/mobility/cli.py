"""Command-line entry point used by Airflow tasks, Databricks jobs and the Makefile.

    mobility ingest mta|weather|tlc|all
    mobility bronze  [--source all|mta_ridership|weather|tlc_trips|taxi_zones|manifests]
    mobility silver  [--source all|subway_ridership_hourly|taxi_trips|weather_hourly|taxi_zones]
    mobility cost-report [--as-of YYYY-MM-DD]
    mobility maintain
    mobility powerbi-refresh
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date

from mobility.logging_utils import configure_logging, get_logger, new_run_id, run_context

log = get_logger("mobility.cli")

INGESTORS = ("mta", "weather", "tlc")


def run_ingest(source: str, run_id: str) -> list[dict]:
    from mobility.ingestion import mta_ridership, tlc_batch, weather
    from mobility.ingestion.base import IngestContext

    modules = {"mta": mta_ridership, "weather": weather, "tlc": tlc_batch}
    ctx = IngestContext.from_env(run_id=run_id)
    targets = INGESTORS if source == "all" else (source,)
    return [modules[t].ingest(ctx).to_dict() for t in targets]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mobility")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest")
    p.add_argument("source", choices=[*INGESTORS, "all"])
    p = sub.add_parser("bronze")
    p.add_argument("--source", default="all")
    p = sub.add_parser("silver")
    p.add_argument("--source", default="all")
    p = sub.add_parser("cost-report")
    p.add_argument("--as-of", type=date.fromisoformat)
    sub.add_parser("maintain")
    sub.add_parser("bootstrap")
    sub.add_parser("powerbi-refresh")
    parser.add_argument("--run-id", default=None)

    args = parser.parse_args(argv)
    configure_logging()
    run_id = args.run_id or new_run_id(args.command)

    with run_context(run_id):
        if args.command == "ingest":
            print(json.dumps(run_ingest(args.source, run_id), indent=2))
            return 0
        if args.command == "powerbi-refresh":
            from mobility.publish.powerbi import refresh_dataset

            refresh_dataset()
            return 0

        # Spark commands
        from mobility.config import load_config
        from mobility.spark.ops import bootstrap, maintain
        from mobility.spark.session import get_spark

        config = load_config()
        spark = get_spark(f"mobility-{args.command}")
        bootstrap(spark, config)

        if args.command == "bronze":
            from mobility.spark.bronze import run_bronze

            print(json.dumps(run_bronze(spark, config, args.source)))
        elif args.command == "silver":
            from mobility.spark.silver import run_silver

            run_silver(spark, config, args.source)
        elif args.command == "cost-report":
            from mobility.cost.monitor import run_cost_report

            run_cost_report(spark, config, args.as_of)
        elif args.command == "maintain":
            maintain(spark, config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
