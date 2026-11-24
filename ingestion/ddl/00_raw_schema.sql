-- raw 스키마: API가 보낸 원본을 그대로 쌓는 곳.
-- staging / mart 스키마는 dbt가 만든다.
create schema if not exists raw;
