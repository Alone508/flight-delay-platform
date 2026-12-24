-- Additive migration, shared by replay and the optional live producer.
CREATE TABLE IF NOT EXISTS preflight_score (
  run_id CHAR(32) NOT NULL, seq BIGINT NOT NULL, horizon INT NOT NULL,
  airline VARCHAR(12) NOT NULL, fl_number INT NOT NULL, origin VARCHAR(8) NOT NULL, dest VARCHAR(8) NOT NULL,
  scheduled_time DATETIME NOT NULL, issued_for DATETIME NOT NULL, scored_at DATETIME(6) NOT NULL,
  deadline DATETIME(6) NOT NULL, speedup DOUBLE NOT NULL,
  model_version VARCHAR(64) NOT NULL, score DOUBLE NOT NULL, threshold DOUBLE NOT NULL,
  features JSON NOT NULL,
  PRIMARY KEY(run_id,seq,horizon), KEY preflight_recent(run_id,scored_at)
);
CREATE TABLE IF NOT EXISTS preflight_outcome (
  run_id CHAR(32) NOT NULL, seq BIGINT NOT NULL,
  departure_marker DATETIME(6), result_at DATETIME(6), arr_delay DOUBLE, cancelled TINYINT, diverted TINYINT,
  PRIMARY KEY(run_id,seq)
);

CREATE OR REPLACE VIEW preflight_evaluation AS
SELECT s.*, o.departure_marker, o.result_at, o.arr_delay, o.cancelled, o.diverted,
  s.score > s.threshold AS warned,
  s.scored_at < LEAST(s.deadline,COALESCE(o.departure_marker,s.deadline),COALESCE(o.result_at,s.deadline)) AS timely,
  CASE WHEN o.cancelled=0 AND o.diverted=0 AND o.arr_delay IS NOT NULL THEN o.arr_delay >= 15 END AS actual,
  ROUND(TIMESTAMPDIFF(MICROSECOND,s.scored_at,LEAST(s.deadline,COALESCE(o.departure_marker,s.deadline),
    COALESCE(o.result_at,s.deadline))) * s.speedup / 60000000,2) AS minutes_ahead
FROM preflight_score s LEFT JOIN preflight_outcome o USING (run_id,seq);
