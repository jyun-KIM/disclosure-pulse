"""Postgres와 BigQuery의 dbt 결과를 행·칼럼 단위로 비교한다. 건수가 아니라 값을 본다.

    .venv-bq/bin/python -m tools.bq_compare

- 키로 행을 맞추고, 한쪽에만 있는 키와 칼럼별로 값이 다른 행을 센다.
- 소수(수익률 등)는 두 가지로 센다: 비트까지 같지 않은 것, 허용 오차(TOLERANCE)보다 크게 다른 것.
  더하는 순서와 ln·exp 구현이 DB마다 달라 마지막 자리는 다를 수 있다. 허용 오차를 넘는 것만 불일치로 본다.
- 하나라도 불일치하면 종료 코드 1.
- 두 쪽이 같은 날짜까지 수집하고 dbt build를 마친 뒤에 뜻이 있다.
- 두 배치가 따로 받으므로 받은 시각과 배치 번호(PROVENANCE)는 비교하지 않는다.
"""

from __future__ import annotations

import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import pandas as pd

from tools.bq_load import PROJECT, bq_client, pg_connect

# 언제 어느 배치로 받았는지. 두 배치가 따로 수집하므로 다른 것이 정상이라 비교에서 뺀다
PROVENANCE = {"batch_id", "ingested_at"}
TOLERANCE = 1e-9  # 수익률 0.0000001%p. 공시 반응을 해석할 때 의미 있는 크기보다 훨씬 작다

KEYS = {
    "staging.stg_krx__daily_price": ["stock_code", "trade_date"],
    "staging.stg_dart__disclosure": ["rcept_no"],
    "staging.stg_krx__stock": ["stock_code", "first_trade_date"],
    "staging.stg_jev__classification": ["report_base_nm"],
    "mart.int_trading_days": ["trade_date"],
    "mart.int_stock_daily_returns": ["stock_code", "trade_date"],
    "mart.int_report_classification": ["report_base_nm"],
    "mart.int_disclosure_events": ["rcept_no"],
    "mart.mart_market_return": ["trade_date"],
    "mart.mart_universe_kospi200": ["rebalance_base_date", "stock_code"],
    "mart.mart_classification_review_queue": ["report_base_nm"],
    "mart.mart_disclosure_reaction": ["rcept_no"],
}


@dataclass
class Result:
    table: str
    rows: tuple[int, int]
    only: tuple[int, int]                       # Postgres에만 / BigQuery에만 있는 키
    different: dict[str, int]                   # 칼럼 → 값이 다른 행 수 (소수는 허용 오차 초과만)
    inexact: dict[str, tuple[int, float]]       # 소수 칼럼 → (비트까지 같지 않은 행 수, 가장 큰 차이)

    @property
    def ok(self) -> bool:
        return self.only == (0, 0) and not self.different


def compare(table: str, keys: list[str], pg: pd.DataFrame, bq: pd.DataFrame) -> Result:
    if set(pg.columns) != set(bq.columns):
        raise ValueError(f"{table}: 칼럼이 다름 {set(pg.columns) ^ set(bq.columns)}")
    for name, frame in (("Postgres", pg), ("BigQuery", bq)):
        if frame.duplicated(keys).any():
            raise ValueError(f"{table}: {name}에 키가 겹치는 행이 있음")
    left, right = pg.set_index(keys), bq.set_index(keys)
    common = left.index.intersection(right.index)
    only = (len(left) - len(common), len(right) - len(common))
    left, right = left.loc[common], right.loc[common]
    different, inexact = {}, {}
    for column in left.columns.difference(PROVENANCE, sort=False):
        a, b = left[column], right[column]
        null_differs = a.isna() != b.isna()
        both = a.notna() & b.notna()
        a, b = a[both], b[both]
        if is_decimal(a) or is_decimal(b):
            gap = (a.astype(float) - b.astype(float)).abs()
            if (gap > 0).any():
                inexact[column] = (int((gap > 0).sum()), float(gap.max()))
            count = int((gap > TOLERANCE).sum())
        else:
            count = int((a != b).sum())
        count += int(null_differs.sum())
        if count:
            different[column] = count
    return Result(table, (len(pg), len(bq)), only, different, inexact)


def is_decimal(values: pd.Series) -> bool:
    """float이거나, numeric이라 Decimal 객체로 온 칼럼. 한쪽은 numeric, 다른 쪽은 float일 수 있다."""
    if pd.api.types.is_float_dtype(values):
        return True
    return len(values) > 0 and type(values.iloc[0]).__name__ in ("Decimal", "float")


def read_pg(table: str) -> pd.DataFrame:
    with pg_connect() as conn:
        cur = conn.execute(f"select * from {table}")
        # dtype=object: null이 섞인 정수 칼럼이 float으로 바뀌어 큰 수가 뭉개지는 것을 막는다
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description], dtype=object)


def read_bq(client: Any, table: str) -> pd.DataFrame:
    rows = client.query_and_wait(f"select * from `{PROJECT}.{table}`")
    names = [f.name for f in rows.schema]
    arrow = rows.to_arrow(create_bqstorage_client=False)
    return pd.DataFrame({n: pd.Series(arrow.column(n).to_pylist(), dtype=object) for n in names})


def run(client: Any, table: str) -> Result:
    return compare(table, KEYS[table], read_pg(table), read_bq(client, table))


def main() -> None:
    tables = sys.argv[1:] or list(KEYS)
    client = bq_client()
    failed = False
    with ThreadPoolExecutor(4) as pool:
        for r in pool.map(lambda t: run(client, t), tables):
            failed = failed or not r.ok
            print(f"{'일치' if r.ok else '불일치'} {r.table}: 행 {r.rows[0]:,} / {r.rows[1]:,}, 한쪽에만 있는 키 {r.only[0]} / {r.only[1]}")
            for column, count in r.different.items():
                print(f"    값이 다름 {column}: {count:,}행")
            for column, (count, gap) in r.inexact.items():
                print(f"    끝자리 차이 {column}: {count:,}행, 최대 {gap:.1e}")
    if failed:
        raise SystemExit("Postgres와 BigQuery의 결과가 다릅니다")


if __name__ == "__main__":
    main()
