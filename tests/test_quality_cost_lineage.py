from datetime import date

import pytest

from mobility.cost.monitor import CostRecord, evaluate_budget, fetch_aws_costs
from mobility.lineage import build_event
from mobility.quality.report import DataQualityError, QualityReport, enforce
from mobility.quality.rules import SUBWAY_RULES, TAXI_RULES, WEATHER_RULES, Rule, validate_rules


# ---------------------------------------------------------------- quality
@pytest.mark.parametrize("rules", [SUBWAY_RULES, TAXI_RULES, WEATHER_RULES])
def test_rule_sets_are_valid(rules):
    validate_rules(rules)
    assert any(r.severity == "error" for r in rules)


def test_rule_rejects_unknown_severity():
    with pytest.raises(ValueError):
        Rule("x", "a > 0", severity="fatal")


def test_duplicate_rule_names_rejected():
    with pytest.raises(ValueError):
        validate_rules([Rule("a", "x > 0"), Rule("a", "y > 0")])


def _report(total, errors):
    return QualityReport("silver.t", total, errors, {"r1": errors}, [Rule("r1", "x > 0")])


def test_enforce_threshold():
    enforce(_report(100, 10), 0.10)  # exactly at threshold passes
    with pytest.raises(DataQualityError, match="11.0%"):
        enforce(_report(100, 11), 0.10)
    enforce(_report(0, 0), 0.10)  # empty batch is fine


def test_report_rows_for_ops_table():
    rows = _report(50, 2).to_rows()
    assert rows[0]["rule"] == "r1" and rows[0]["failed_rows"] == 2 and rows[0]["total_rows"] == 50


# ---------------------------------------------------------------- cost
def _records(days, per_day):
    return [CostRecord(date(2026, 4, d), "aws", "S3", per_day) for d in range(1, days + 1)]


def test_budget_ok_warning_critical():
    ok = evaluate_budget(_records(10, 2.0), 150, 80, date(2026, 4, 10))
    assert ok.level == "ok" and ok.month_to_date_usd == 20 and ok.forecast_usd == 60

    warn = evaluate_budget(_records(10, 4.5), 150, 80, date(2026, 4, 10))
    assert warn.level == "warning" and warn.forecast_pct == 90.0

    crit = evaluate_budget(_records(10, 16.0), 150, 80, date(2026, 4, 10))
    assert crit.level == "critical" and crit.alert


def test_budget_ignores_previous_month():
    records = [CostRecord(date(2026, 3, 31), "aws", "EC2", 1000.0), *_records(5, 1.0)]
    assert evaluate_budget(records, 150, 80, date(2026, 4, 5)).month_to_date_usd == 5


class _FakeCE:
    def __init__(self):
        self.calls = []

    def get_cost_and_usage(self, **kwargs):
        self.calls.append(kwargs)
        if "NextPageToken" not in kwargs:
            return {"ResultsByTime": [{"TimePeriod": {"Start": "2026-04-01"}, "Groups": [
                {"Keys": ["Amazon S3"], "Metrics": {"UnblendedCost": {"Amount": "1.5"}}},
                {"Keys": ["Tax"], "Metrics": {"UnblendedCost": {"Amount": "0"}}}]}],
                "NextPageToken": "p2"}
        return {"ResultsByTime": [{"TimePeriod": {"Start": "2026-04-02"}, "Groups": [
            {"Keys": ["Amazon EC2"], "Metrics": {"UnblendedCost": {"Amount": "3.25"}}}]}]}


def test_fetch_aws_costs_paginates_and_filters_by_tag():
    ce = _FakeCE()
    records = fetch_aws_costs(date(2026, 4, 1), date(2026, 4, 3), "project", "nyc-mobility", ce)
    assert [(r.service, r.cost_usd) for r in records] == [("Amazon S3", 1.5), ("Amazon EC2", 3.25)]
    assert ce.calls[0]["Filter"] == {"Tags": {"Key": "project", "Values": ["nyc-mobility"]}}


# ---------------------------------------------------------------- lineage
def test_openlineage_event_shape():
    ev = build_event("COMPLETE", "ns", "ingest.x", "6f1c6e1e-0000-4000-8000-000000000000",
                     [{"namespace": "https://api", "name": "a"}],
                     [{"namespace": "s3://b", "name": "raw/x"}], output_stats={"rowCount": 3})
    assert ev["eventType"] == "COMPLETE" and ev["job"] == {"namespace": "ns", "name": "ingest.x"}
    assert ev["schemaURL"].endswith("#/definitions/RunEvent")
    assert ev["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"] == 3
