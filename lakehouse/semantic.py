"""A small semantic layer: compile governed metric definitions (semantic/metrics.yml) to SQL.

    from lakehouse.semantic import SemanticLayer
    sl = SemanticLayer.load()
    sql = sl.compile(["evv_compliance_rate", "billable_hours"], by=["payer_id", "service_month"],
                     where={"service_month": "2026-11"})
    sl.transpile(sql, "trino")   # Athena engine v3 / Trino
    sl.transpile(sql, "redshift")

Only declared metrics and dimensions are accepted and filter values are quoted, so
self-service users cannot inject SQL or invent a second definition of "compliance rate".
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_PATH = Path(__file__).resolve().parents[1] / "semantic" / "metrics.yml"


class SemanticError(ValueError):
    pass


def _quote(v) -> str:
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    return "'" + str(v).replace("'", "''") + "'"


@dataclass
class SemanticLayer:
    spec: dict

    @classmethod
    def load(cls, path: str | Path = DEFAULT_PATH) -> "SemanticLayer":
        return cls(yaml.safe_load(Path(path).read_text()))

    def _model(self, name: str) -> dict:
        try:
            return self.spec["models"][name]
        except KeyError:
            raise SemanticError(f"unknown model {name!r}") from None

    def _measure_sql(self, model: dict, name: str) -> str:
        m = model["measures"].get(name)
        if m is None:
            raise SemanticError(f"unknown measure {name!r}")
        if m["agg"] == "count":
            return "COUNT(*)"
        if m["agg"] in ("sum", "min", "max", "avg"):
            return f"{m['agg'].upper()}({m['expr']})"
        raise SemanticError(f"unsupported aggregation {m['agg']!r}")

    def metric_sql(self, name: str, model: dict) -> str:
        metric = self.spec["metrics"].get(name)
        if metric is None:
            raise SemanticError(f"unknown metric {name!r}")
        t = metric["type"]
        if t == "simple":
            return self._measure_sql(model, metric["measure"])
        if t == "ratio":
            num = self._measure_sql(model, metric["numerator"])
            den = self._measure_sql(model, metric["denominator"])
            return f"CAST({num} AS DOUBLE) / NULLIF({den}, 0)"
        if t == "expression":
            expr = metric["expr"]
            for measure in model["measures"]:
                expr = expr.replace("{" + measure + "}", self._measure_sql(model, measure))
            if "{" in expr:
                raise SemanticError(f"metric {name!r} references an unknown measure")
            return expr
        raise SemanticError(f"unsupported metric type {t!r}")

    def compile(self, metrics: list[str], by: list[str] | None = None, where: dict | None = None,
                model: str = "visits", order_by_dims: bool = True, table: str | None = None) -> str:
        if not metrics:
            raise SemanticError("ask for at least one metric")
        m = self._model(model)
        by = by or []
        for d in by + list((where or {}).keys()):
            if d not in m["dimensions"]:
                raise SemanticError(f"unknown dimension {d!r}")
        select = by + [f"{self.metric_sql(x, m)} AS {x}" for x in metrics]
        sql = f"SELECT {', '.join(select)} FROM {table or m['table']}"
        if where:
            sql += " WHERE " + " AND ".join(
                f"{k} IN ({', '.join(_quote(x) for x in v)})" if isinstance(v, (list, tuple)) else f"{k} = {_quote(v)}"
                for k, v in where.items())
        if by:
            sql += " GROUP BY " + ", ".join(by)
            if order_by_dims:
                sql += " ORDER BY " + ", ".join(by)
        return sql

    @staticmethod
    def transpile(sql: str, dialect: str) -> str:
        import sqlglot
        return sqlglot.transpile(sql, read="spark", write=dialect)[0]
