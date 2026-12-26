-- 웹소켓으로 못 받은 체결을 업비트 REST에서 가져와 채운 것. raw.upbit_trade와 섞지 않는다:
-- REST에는 호가(best_ask/bid)와 받은 시각이 없어 원본의 형태가 다르고, "실시간으로 받은 것"과 구분돼야 유실을 셀 수 있다.
create table if not exists raw.upbit_trade_backfill (
    code            text        not null,
    sequential_id   bigint      not null,
    payload         json        not null,     -- REST 응답의 체결 1건
    window_from     timestamptz not null,     -- 어느 대조에서 채웠는지 (raw.streaming_reconcile과 연결)
    loaded_at       timestamptz not null default now(),
    primary key (code, sequential_id)         -- 같은 구간을 다시 대조해도 한 번만 들어간다
);
