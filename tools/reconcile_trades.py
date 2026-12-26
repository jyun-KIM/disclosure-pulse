"""받은 체결을 업비트 REST 체결 내역과 대조해 유실을 세고, 빠진 체결을 채운다.

웹소켓으로는 무엇을 못 받았는지 알 수 없으므로, 따로 조회한 목록과 체결 번호로 비교한다.
빠진 체결이 프로듀서가 기록한 구간 안이면 "설명됨", 밖이면 "설명 안 됨" = 모르고 잃어버린 것이라 실패로 끝낸다.
빠진 체결은 raw.upbit_trade_backfill에 따로 넣는다(자동 대조와 --fill). 유실 건수는 채운 뒤에도 그대로 남는다.
먼저 dbt로 staging.stg_upbit__missing_window를 만들어 두어야 한다. 업비트가 최근 7일만 제공한다.

    python -m tools.reconcile_trades --from "2026-12-23 16:00" --to "2026-12-23 17:00"
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from typing import Any, Callable, Iterator

import yaml

from streaming.common import PRODUCER_CONFIG, apply_ddl, warehouse_connect
from tools.kst import KST, parse_kst

URL = "https://api.upbit.com/v1/trades/ticks"
UTC = dt.timezone.utc
PAGE_SIZE = 500
MIN_INTERVAL_SEC = 0.12  # 업비트 제한: IP당 초당 10회
# 구간은 "받은 시각", 체결은 "체결 시각"이라 전달 시간만큼 어긋난다
TOLERANCE = dt.timedelta(seconds=1)


def fetch_page(params: dict[str, Any]) -> list[dict[str, Any]]:
    request = urllib.request.Request(f"{URL}?{urllib.parse.urlencode(params)}", headers={"User-Agent": "python"})
    for attempt in range(5):
        time.sleep(MIN_INTERVAL_SEC)
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500:
                raise
        except (urllib.error.URLError, TimeoutError):
            pass
        time.sleep(2**attempt)
    raise RuntimeError(f"업비트 REST 조회 실패: {params}")


def day_queries(start: dt.datetime, end: dt.datetime, today: dt.date) -> Iterator[dict[str, Any]]:
    """REST는 UTC 하루 안에서만 넘겨 볼 수 있어 날짜별로 나눈다 (자정을 넘어가면 빈 결과)."""
    day = start.astimezone(UTC).date()
    last = end.astimezone(UTC)
    while day <= last.date():
        query: dict[str, Any] = {}
        if day < today:
            query["days_ago"] = (today - day).days
        upper = last + dt.timedelta(seconds=1)  # to는 초 단위라 1초 넉넉히 받고 뒤에서 거른다
        if upper.date() == day:
            query["to"] = upper.strftime("%H:%M:%S")
        yield query
        day += dt.timedelta(days=1)


def traded_at(trade: dict[str, Any]) -> dt.datetime:
    return dt.datetime.fromtimestamp(trade["timestamp"] / 1000, tz=UTC)


def fetch_trades(
    code: str, start: dt.datetime, end: dt.datetime, today: dt.date, fetch: Callable[..., list] = fetch_page
) -> dict[int, dict[str, Any]]:
    """[start, end) 구간의 체결 번호 → REST 응답의 체결 1건."""
    found = {}
    for query in day_queries(start, end, today):
        params = {"market": code, "count": PAGE_SIZE, **query}
        while page := fetch(params):
            for trade in page:
                found[trade["sequential_id"]] = trade
            if traded_at(page[-1]) < start:
                break
            params = {k: v for k, v in params.items() if k != "to"} | {"cursor": page[-1]["sequential_id"]}
    return {sid: trade for sid, trade in found.items() if start <= traded_at(trade) < end}


def explain(at: dt.datetime, windows: list[tuple[str, dt.datetime, dt.datetime]]) -> str | None:
    """이 시각이 포함된 기록 구간의 원인. 없으면 None."""
    for cause, started_at, ended_at in windows:
        if started_at - TOLERANCE <= at <= ended_at + TOLERANCE:
            return cause
    return None


def reconcile(
    conn: Any, codes: list[str], start: dt.datetime, end: dt.datetime, today: dt.date, fetch: Callable[..., list] = fetch_page
) -> tuple[list[dict[str, Any]], list[tuple[str, int, dt.datetime]]]:
    """종목별 결과와, 기록된 구간 밖에서 빠진 체결 목록."""
    windows = conn.execute("select cause, started_at, ended_at from staging.stg_upbit__missing_window").fetchall()
    results, unexplained = [], []
    for code in codes:
        rest = fetch_trades(code, start, end, today, fetch)
        ours = {
            row[0]
            for row in conn.execute(
                "select sequential_id from raw.upbit_trade where code = %s and sequential_id = any(%s)", (code, list(rest))
            )
        }
        causes: Counter = Counter()
        lost = {sid: trade for sid, trade in rest.items() if sid not in ours}
        for sid, trade in lost.items():
            cause = explain(traded_at(trade), windows) or "unexplained"
            causes[cause] += 1
            if cause == "unexplained":
                unexplained.append((code, sid, traded_at(trade)))
        results.append({"code": code, "rest": len(rest), "missing": len(lost), "causes": dict(causes), "lost": lost})
    return results, unexplained


def fill(conn: Any, results: list[dict[str, Any]], window_from: dt.datetime) -> int:
    """빠진 체결을 별도 테이블에 넣는다. 이미 채운 것은 건너뛴다."""
    rows = [(r["code"], sid, json.dumps(trade), window_from) for r in results for sid, trade in r["lost"].items()]
    if not rows:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        # COPY는 중복을 건너뛸 수 없어 임시 테이블을 거친다. 절전 뒤에는 한 번에 수십만 건이라 1건씩 넣으면 너무 느리다
        cur.execute("create temp table fill (like raw.upbit_trade_backfill) on commit drop")
        with cur.copy("copy fill (code, sequential_id, payload, window_from, loaded_at) from stdin") as copy:
            now = dt.datetime.now(tz=UTC)
            for row in rows:
                copy.write_row((*row, now))
        cur.execute("insert into raw.upbit_trade_backfill select * from fill on conflict do nothing")
        return cur.rowcount


def load_codes() -> list[str]:
    return yaml.safe_load(PRODUCER_CONFIG.read_text(encoding="utf-8"))["websocket"]["codes"]


def next_windows(
    last_to: dt.datetime | None, first: dt.datetime, latest: dt.datetime, now: dt.datetime, cfg: dict[str, Any]
) -> list[tuple[dt.datetime, dt.datetime]]:
    """지난번에 대조한 끝부터 max_hours 이하 구간으로 나눈다. 겹치지 않고 빈틈도 없다.

    끝은 "지금"이 아니라 **마지막으로 저장된 체결**(latest)을 넘지 않는다. 컨슈머가 밀려 있을 때
    아직 저장되지 않았을 뿐인 체결을 유실로 세지 않기 위해서다. 나머지는 따라잡은 뒤 다음 실행이 대조한다.
    """
    oldest = now - dt.timedelta(hours=cfg["max_age_hours"])
    start = max(last_to or first, oldest)
    end = min(now, latest) - dt.timedelta(seconds=cfg["settle_seconds"])
    step = dt.timedelta(hours=cfg["max_hours"])
    windows = []
    while start < end:
        windows.append((start, min(start + step, end)))
        start += step
    return windows


def reconcile_pending(conn: Any, cfg: dict[str, Any], fetch: Callable[..., list] = fetch_page) -> dict[str, Any]:
    """아직 대조하지 않은 구간을 모두 대조해 raw.streaming_reconcile에 남긴다 (Airflow DAG가 부른다)."""
    now = dt.datetime.now(tz=UTC)
    last_to = conn.execute("select max(window_to) from raw.streaming_reconcile").fetchone()[0]
    first, latest = (
        conn.execute(
            "select to_timestamp((payload ->> 'timestamp')::bigint / 1000.0) from raw.upbit_trade"
            f" where payload ->> 'stream_type' = 'REALTIME' order by received_at {order} limit 1"
        ).fetchone()
        for order in ("asc", "desc")
    )
    if first is None:
        return {"rest": 0, "missing": 0, "filled": 0, "unexplained": [], "from": None, "to": None}
    windows = next_windows(last_to, first[0], latest[0], now, cfg)
    total: Counter = Counter()
    unexplained = []
    for start, end in windows:
        results, lost = reconcile(conn, load_codes(), start, end, now.date(), fetch)
        with conn.transaction():  # 구간의 종목 전부가 들어가거나 하나도 안 들어간다 → 재시도해도 겹치지 않음
            for r in results:
                conn.execute(
                    "insert into raw.streaming_reconcile (window_from, window_to, code, rest_count, missing, causes)"
                    " values (%s, %s, %s, %s, %s, %s)",
                    (start, end, r["code"], r["rest"], r["missing"], json.dumps(r["causes"])),
                )
            filled = fill(conn, results, start)
        total.update(rest=sum(r["rest"] for r in results), missing=sum(r["missing"] for r in results), filled=filled)
        unexplained += lost
    return {
        "rest": total["rest"], "missing": total["missing"], "filled": total["filled"], "unexplained": unexplained,
        "from": windows[0][0] if windows else None, "to": windows[-1][1] if windows else None,
    }


def describe_unexplained(unexplained: list[tuple[str, int, dt.datetime]], limit: int = 10) -> list[str]:
    return [
        f"{code} {sid} {t.astimezone(KST):%m-%d %H:%M:%S}" for code, sid, t in sorted(unexplained, key=lambda x: x[2])[:limit]
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="업비트 REST와 대조해 유실 건수 확인")
    parser.add_argument("--from", dest="start", type=parse_kst, required=True, help="시작 (KST, 포함)")
    parser.add_argument("--to", dest="end", type=parse_kst, required=True, help="끝 (KST, 미포함)")
    parser.add_argument("--fill", action="store_true", help="빠진 체결을 raw.upbit_trade_backfill에 채운다")
    args = parser.parse_args()
    now = dt.datetime.now(tz=UTC)
    if not args.start < args.end:
        parser.error("--from은 --to보다 앞이어야 합니다")
    if args.end > now - dt.timedelta(seconds=30):
        parser.error("--to는 30초 이상 지난 시각이어야 합니다 (아직 적재 중인 체결을 유실로 세지 않도록)")
    if (now.date() - args.start.astimezone(UTC).date()).days > 7:
        parser.error("업비트는 최근 7일만 제공합니다")

    with warehouse_connect() as conn:
        results, unexplained = reconcile(conn, load_codes(), args.start, args.end, now.date())
        if args.fill:
            apply_ddl(conn, "05_*.sql")
            print(f"채움: {fill(conn, results, args.start)}건")
    print(f"{'종목':<14}{'REST':>8}{'누락':>7}{'설명 안 됨':>9}")
    total: Counter = Counter()
    for r in results:
        print(f"{r['code']:<14}{r['rest']:>8}{r['missing']:>7}{r['causes'].get('unexplained', 0):>9}")
        total.update(r["causes"], rest=r["rest"], missing=r["missing"])

    rate = total["missing"] / total["rest"] * 100 if total["rest"] else 0
    print(f"\n합계: REST {total['rest']}건, 누락 {total['missing']}건 ({rate:.2f}%)")
    print("원인: " + ", ".join(f"{c} {total[c]}건" for c in ("gap", "restart", "loss", "unexplained")))
    if not total["rest"]:
        raise SystemExit("REST 결과가 0건이라 대조할 수 없습니다")
    if unexplained:
        for line in describe_unexplained(unexplained):
            print(f"  설명 안 됨: {line}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
