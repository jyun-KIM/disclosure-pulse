import datetime as dt

from tools.bq_load import TABLES, changed_dates, copy_sql, load_plan, tables_to_sync

D1, D2, D3 = dt.date(2026, 12, 21), dt.date(2026, 12, 22), dt.date(2026, 12, 23)
AT = dt.datetime(2026, 12, 24, 5, tzinfo=dt.timezone.utc)
LATER = AT + dt.timedelta(minutes=1)


def test_same_data_needs_no_load():
    assert changed_dates({D1: (10, AT)}, {D1: (10, AT)}) == []


def test_changed_dates_finds_new_recollected_and_removed():
    source = {D1: (10, AT), D2: (20, LATER)}
    target = {D1: (10, AT), D2: (10, AT), D3: (5, AT)}  # D2는 다시 수집됨, D3은 Postgres에 없음
    assert changed_dates(source, target) == [D2, D3]


def test_same_count_but_newer_rows_is_a_change():
    assert changed_dates({D1: (10, LATER)}, {D1: (10, AT)}) == [D1]


def test_load_plan_switches_to_full_when_many_dates_changed():
    assert load_plan([D1, D2], full=False, max_partitions=2) == [D1, D2]
    assert load_plan([D1, D2, D3], full=False, max_partitions=2) is None
    assert load_plan([], full=False) == []
    assert load_plan([], full=True) is None


def test_ingestion_batch_is_loaded_last():
    # 성공한 배치 기록이 데이터보다 먼저 보이면 그 날짜가 빈 것처럼 계산된다
    assert TABLES[-1].name == "ingestion_batch"


def test_copy_sql_selects_one_partition():
    table = TABLES[0]
    assert "where target_date = date '2026-12-21'" in copy_sql(table, D1)
    assert "where" not in copy_sql(table, None)
    assert r"null '\N'" in copy_sql(table, None)


def test_cloud_owned_tables_are_not_overwritten_by_default():
    # 클라우드 배치가 받은 시세·공시를 노트북이 지우면 안 된다
    assert [t.name for t in tables_to_sync(check=False, overwrite_cloud=False)] == ["jev_classification"]
    assert tables_to_sync(check=False, overwrite_cloud=True) == list(TABLES)
    assert tables_to_sync(check=True, overwrite_cloud=False) == list(TABLES)
