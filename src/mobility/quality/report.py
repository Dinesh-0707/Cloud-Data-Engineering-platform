"""Quality report object and threshold enforcement (pure Python)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime

from mobility.quality.rules import Rule


class DataQualityError(RuntimeError):
    pass


@dataclass
class QualityReport:
    dataset: str
    total_rows: int
    error_rows: int
    rule_failures: dict[str, int]
    rules: list[Rule]
    batch_id: int | None = None
    run_id: str | None = None
    checked_at: datetime = field(default_factory=lambda: datetime.now(UTC).replace(tzinfo=None))

    @property
    def error_ratio(self) -> float:
        return self.error_rows / self.total_rows if self.total_rows else 0.0

    def to_rows(self) -> list[dict]:
        """One row per rule, for the ops.dq_results table."""
        return [
            {
                "dataset": self.dataset,
                "batch_id": self.batch_id,
                "run_id": self.run_id,
                "rule": r.name,
                "severity": r.severity,
                "expression": r.expr,
                "failed_rows": int(self.rule_failures.get(r.name, 0)),
                "total_rows": int(self.total_rows),
                "checked_at": self.checked_at,
            }
            for r in self.rules
        ]


def enforce(report: QualityReport, max_error_ratio: float) -> None:
    """Fail the batch when too many rows are quarantined: that signals an upstream
    breakage (schema change, bad file) that should page someone, not silently drop data."""
    if report.error_ratio > max_error_ratio:
        worst = sorted(
            ((n, c) for n, c in report.rule_failures.items() if c), key=lambda x: -x[1]
        )[:5]
        raise DataQualityError(
            f"{report.dataset}: {report.error_rows}/{report.total_rows} rows "
            f"({report.error_ratio:.1%}) failed error rules, above the "
            f"{max_error_ratio:.0%} threshold. Top failures: {worst}"
        )
