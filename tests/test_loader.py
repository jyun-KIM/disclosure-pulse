"""DDL의 파일별 커밋·잠금 제한 테스트."""
from pathlib import Path

from ingestion import loader


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        self.log.append(("execute", sql, params))


class FakeConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return FakeCursor(self.log)

    def commit(self):
        self.log.append(("commit",))

    def rollback(self):
        self.log.append(("rollback",))


def test_apply_ddl_commits_each_file_and_sets_lock_timeout(tmp_path: Path, monkeypatch):
    for name, sql in (("00_first.sql", "create schema if not exists raw;"), ("01_second.sql", "create table if not exists raw.x (id int);")):
        (tmp_path / name).write_text(sql, encoding="utf-8")
    monkeypatch.setattr(loader, "DDL_DIR", tmp_path)
    conn = FakeConn()

    assert loader.apply_ddl(conn, lock_timeout_seconds=60) == ["00_first.sql", "01_second.sql"]
    assert [entry[0] for entry in conn.log] == ["execute", "execute", "commit", "execute", "execute", "commit"]
    timeout_entries = [entry for entry in conn.log if entry[0] == "execute" and entry[1].startswith("select set_config")]
    assert len(timeout_entries) == 2
    assert all(entry[2] == ("60s",) for entry in timeout_entries)
