-- 공통 계약: ks-sheet / job-matcher 가 각자 DB 에 이 스키마를 따른다.
CREATE TABLE IF NOT EXISTS job_runs (
  id          BIGSERIAL PRIMARY KEY,
  job_name    TEXT NOT NULL,
  started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ NULL,
  status      TEXT NOT NULL CHECK (status IN ('running','ok','failed','skipped')),
  items_ok    INT NOT NULL DEFAULT 0,
  items_failed INT NOT NULL DEFAULT 0,
  error       TEXT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_runs_job_started ON job_runs (job_name, started_at DESC);
