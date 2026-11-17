CREATE TABLE IF NOT EXISTS alert_state (
  job_name     TEXT NOT NULL,
  rule         INT NOT NULL,
  first_seen   TIMESTAMPTZ NOT NULL,
  last_alerted TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (job_name, rule)
);
