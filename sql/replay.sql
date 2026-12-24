-- Additive migration, select the target database before executing.
CREATE TABLE IF NOT EXISTS replay_event (
  run_id CHAR(32) NOT NULL,
  seq INT UNSIGNED NOT NULL,
  event_id VARCHAR(100) NOT NULL,
  airport VARCHAR(8) NOT NULL,
  stat_time DATETIME NOT NULL,
  sent_at DATETIME(6) NOT NULL,
  processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  delay_minutes DOUBLE,
  cancelled TINYINT NOT NULL,
  weather_matched TINYINT NOT NULL,
  visib DOUBLE, wind DOUBLE, flight_category VARCHAR(16),
  PRIMARY KEY(run_id, seq),
  KEY replay_minute(run_id, stat_time, airport)
);

CREATE OR REPLACE VIEW replay_kpi AS
SELECT run_id, stat_time, airport, COUNT(*) AS received,
       COUNT(delay_minutes) AS eligible, SUM(cancelled) AS cancelled,
       COUNT(delay_minutes) + SUM(cancelled) AS departures,
       SUM(IF(delay_minutes >= 15, 1, 0)) AS delayed_flights,
       AVG(delay_minutes) AS avg_dep_delay,
       AVG(delay_minutes < 15) AS ontime_rate,
       MAX(visib) AS visib, MAX(wind) AS wind, MAX(flight_category) AS flight_category
FROM replay_event GROUP BY run_id, stat_time, airport;

CREATE TABLE IF NOT EXISTS replay_alert (
  run_id CHAR(32) NOT NULL, airport VARCHAR(8) NOT NULL,
  alert_time DATETIME NOT NULL, updated_time DATETIME NOT NULL, recovered_at DATETIME,
  level VARCHAR(16) NOT NULL, peak_level VARCHAR(16) NOT NULL,
  samples INT NOT NULL, triggers INT NOT NULL, avg_delay DOUBLE NOT NULL, delayed_ratio DOUBLE NOT NULL,
  PRIMARY KEY(run_id, airport, alert_time)
);
