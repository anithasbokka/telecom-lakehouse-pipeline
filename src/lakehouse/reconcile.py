"""Reconciliation: prove that no row and no cent went missing between layers."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Reconciliation:
    name: str
    expected: Decimal
    actual: Decimal

    @property
    def passed(self) -> bool:
        return self.expected == self.actual


class ReconciliationError(RuntimeError):
    pass


def _total(df: DataFrame, column: str) -> Decimal:
    value = df.agg(F.sum(column)).first()[0]
    return Decimal(value) if value is not None else Decimal(0)


def row_counts(entity: str, bronze_rows: int, valid_rows: int, rejected_rows: int, duplicates: int) -> Reconciliation:
    """Every bronze row is loaded, quarantined, or removed as a duplicate."""
    return Reconciliation(f"{entity}_rows_accounted_for", Decimal(bronze_rows), Decimal(valid_rows + rejected_rows + duplicates))


def totals(name: str, source: DataFrame, source_column: str, target: DataFrame, target_column: str) -> Reconciliation:
    return Reconciliation(name, _total(source, source_column), _total(target, target_column))


def raise_on_failure(results: list[Reconciliation]) -> None:
    failed = [r for r in results if not r.passed]
    if failed:
        detail = "; ".join(f"{r.name}: expected {r.expected}, got {r.actual}" for r in failed)
        raise ReconciliationError(f"{len(failed)} reconciliation(s) failed: {detail}")
