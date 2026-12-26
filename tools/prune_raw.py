"""보관 기간이 지난 체결 원본(raw)을 지운다. 기본은 **건수만 보여 주고**, --apply를 붙여야 지운다.

지우는 조건 (둘 다 만족해야 한다)
  1. 저장한 지 보관 기간(기본 14일)이 지났다
  2. staging에 같은 체결이 있다 → 분석에 쓰는 값은 남는다
staging에 없는 오래된 행은 지우지 않고 건수를 알린다. 정제가 빠뜨렸다는 뜻이라 먼저 원인을 봐야 한다.

    python -m tools.prune_raw            # 대상 건수만
    python -m tools.prune_raw --apply    # 실제 삭제
"""

from __future__ import annotations

import argparse
from typing import Any

from streaming.common import warehouse_connect

# 14일 = Kafka 보관과 업비트 REST 조회 가능 기간(각 7일)의 2배. 원본을 다시 볼 일은 대부분 이 안에 생긴다
DEFAULT_DAYS = 14
MIN_DAYS = 7
TABLES = ("raw.upbit_trade", "raw.upbit_trade_backfill")
BATCH = 50_000  # 한 번에 지우면 잠금과 로그가 커져 저장을 방해한다

STAGED = "exists (select 1 from staging.stg_upbit__trade s where s.code = r.code and s.sequential_id = r.sequential_id)"


def count_targets(conn: Any, table: str, days: int) -> tuple[int, int, int]:
    """(전체, 지울 수 있음, 오래됐지만 staging에 없음)"""
    return conn.execute(
        f"select count(*), count(*) filter (where old and {STAGED}), count(*) filter (where old and not {STAGED})"
        f" from (select *, loaded_at < now() - make_interval(days => %s) as old from {table}) r",
        (days,),
    ).fetchone()


def delete_targets(conn: Any, table: str, days: int, batch: int = BATCH) -> int:
    deleted = 0
    while True:
        count = conn.execute(
            f"delete from {table} where ctid in (select r.ctid from {table} r"
            f" where r.loaded_at < now() - make_interval(days => %s) and {STAGED} limit %s)",
            (days, batch),
        ).rowcount
        deleted += count
        if count < batch:
            return deleted


def main() -> None:
    parser = argparse.ArgumentParser(description="보관 기간이 지난 체결 원본 정리")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS, help=f"보관 일수 (최소 {MIN_DAYS})")
    parser.add_argument("--apply", action="store_true", help="실제로 지운다 (없으면 건수만)")
    args = parser.parse_args()
    if args.days < MIN_DAYS:
        parser.error(f"--days는 {MIN_DAYS} 이상이어야 합니다 (REST로 다시 대조할 수 있는 기간)")
    with warehouse_connect() as conn:
        for table in TABLES:
            total, removable, unstaged = count_targets(conn, table, args.days)
            print(f"{table}: 전체 {total}건, {args.days}일 지나 지울 수 있음 {removable}건, 오래됐지만 staging에 없음 {unstaged}건")
            if args.apply and removable:
                print(f"  삭제 {delete_targets(conn, table, args.days)}건")
                conn.execute(f"vacuum analyze {table}")
    if not args.apply:
        print("(건수만 확인함. 실제로 지우려면 --apply)")


if __name__ == "__main__":
    main()
