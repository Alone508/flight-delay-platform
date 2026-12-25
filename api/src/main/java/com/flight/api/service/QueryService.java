package com.flight.api.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class QueryService {
    private final JdbcTemplate jdbc;

    public QueryService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<Map<String, Object>> realtimeKpi() {
        return jdbc.queryForList(
                "SELECT k.stat_time, k.airport, a.name AS airport_name, a.city, a.latitude, a.longitude, " +
                "k.departures, k.delayed_flights, k.cancelled, " +
                "k.departures - k.cancelled AS eligible, " +
                "IF(k.departures > k.cancelled, k.avg_dep_delay, NULL) AS avg_dep_delay, " +
                "1 - k.delayed_flights / NULLIF(k.departures - k.cancelled, 0) AS ontime_rate, " +
                "k.visib, k.wind, k.flight_category " +
                "FROM ads_realtime_kpi k LEFT JOIN dim_airport a ON a.airport_code = k.airport " +
                "WHERE k.stat_time = (SELECT MAX(stat_time) FROM ads_realtime_kpi) " +
                "ORDER BY k.departures DESC");
    }

    public List<Map<String, Object>> realtimeTrend(int minutes) {
        return jdbc.queryForList(
                "SELECT stat_time, SUM(departures) AS departures, " +
                "SUM(delayed_flights) AS delayed_flights, SUM(cancelled) AS cancelled, " +
                "SUM(departures - cancelled) AS eligible, " +
                "SUM(avg_dep_delay * (departures - cancelled)) / NULLIF(SUM(departures - cancelled), 0) AS avg_dep_delay, " +
                "1 - SUM(delayed_flights) / NULLIF(SUM(departures - cancelled), 0) AS ontime_rate " +
                "FROM ads_realtime_kpi " +
                "WHERE stat_time >= DATE_SUB((SELECT MAX(stat_time) FROM ads_realtime_kpi), INTERVAL ? MINUTE) " +
                "GROUP BY stat_time ORDER BY stat_time", minutes);
    }

    public List<Map<String, Object>> airportsRank(int limit) {
        return jdbc.queryForList(
                "SELECT o.stat_month, o.airport, a.name AS airport_name, a.city, a.latitude, a.longitude, " +
                "o.flights, o.delayed_flights, o.ontime_rate, o.avg_arr_delay " +
                "FROM ads_ontime_airport o LEFT JOIN dim_airport a ON a.airport_code = o.airport " +
                "WHERE o.stat_month = (SELECT MAX(stat_month) FROM ads_ontime_airport) " +
                "AND o.flights >= 100 " +
                "ORDER BY o.ontime_rate DESC LIMIT ?", limit);
    }

    public List<Map<String, Object>> airlinesRank(int limit) {
        return jdbc.queryForList(
                "SELECT stat_month, airline_code, airline_name, flights, delayed_flights, " +
                "ontime_rate, avg_arr_delay FROM ads_ontime_airline " +
                "WHERE stat_month = (SELECT MAX(stat_month) FROM ads_ontime_airline) " +
                "ORDER BY ontime_rate DESC LIMIT ?", limit);
    }

    public List<Map<String, Object>> delayCauses(String month) {
        if (month == null || month.trim().isEmpty()) {
            return jdbc.queryForList(
                    "SELECT stat_month, cause, delay_minutes, share FROM ads_delay_cause " +
                    "WHERE stat_month = (SELECT MAX(stat_month) FROM ads_delay_cause) " +
                    "ORDER BY delay_minutes DESC");
        }
        return jdbc.queryForList(
                "SELECT stat_month, cause, delay_minutes, share FROM ads_delay_cause " +
                "WHERE stat_month = ? ORDER BY delay_minutes DESC", month);
    }

    public List<Map<String, Object>> delayHeatmap() {
        return jdbc.queryForList(
                "SELECT day_of_week, dep_hour, flights, delayed_flights, avg_arr_delay " +
                "FROM ads_delay_heatmap ORDER BY day_of_week, dep_hour");
    }

    public List<Map<String, Object>> routesTop(int limit) {
        return jdbc.queryForList(
                "SELECT r.origin, r.dest, ao.city AS origin_city, ad.city AS dest_city, " +
                "ao.latitude AS origin_lat, ao.longitude AS origin_lon, " +
                "ad.latitude AS dest_lat, ad.longitude AS dest_lon, " +
                "r.flights, r.avg_arr_delay, r.ontime_rate " +
                "FROM ads_route_stats r " +
                "LEFT JOIN dim_airport ao ON ao.airport_code = r.origin " +
                "LEFT JOIN dim_airport ad ON ad.airport_code = r.dest " +
                "WHERE ao.latitude IS NOT NULL AND ad.latitude IS NOT NULL " +
                "ORDER BY r.flights DESC LIMIT ?", limit);
    }

    public List<Map<String, Object>> alerts(int limit) {
        return jdbc.queryForList(
                "SELECT MAX(a.id) AS id, k.stat_time AS alert_time, k.airport, " +
                "IF(k.avg_dep_delay > 60 OR 2 * k.delayed_flights > k.departures - k.cancelled, " +
                "'CRITICAL', 'WARN') AS level, k.avg_dep_delay AS avg_delay, " +
                "k.delayed_flights / NULLIF(k.departures - k.cancelled, 0) AS delayed_ratio, " +
                "CONCAT('avg_dep_delay=', ROUND(k.avg_dep_delay, 1), ', delayed_ratio=', " +
                "ROUND(k.delayed_flights / NULLIF(k.departures - k.cancelled, 0), 2)) AS reason " +
                "FROM ads_realtime_kpi k JOIN ads_alerts a ON a.airport=k.airport AND a.alert_time=k.stat_time " +
                "WHERE k.stat_time=(SELECT MAX(stat_time) FROM ads_realtime_kpi) " +
                "AND k.departures > k.cancelled AND (k.avg_dep_delay > 30 " +
                "OR 10 * k.delayed_flights > 3 * (k.departures - k.cancelled)) " +
                "GROUP BY k.stat_time, k.airport ORDER BY avg_delay DESC, id DESC LIMIT ?", limit);
    }

    @org.springframework.transaction.annotation.Transactional(readOnly = true)
    public Map<String, Object> preflight(String run) {
        return preflight(run, 1, "all");
    }

    @org.springframework.transaction.annotation.Transactional(readOnly = true)
    public Map<String, Object> preflight(String run, int page, String outcome) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("run_id", run);
        // Compare timely estimates in business-time order, independent of Kafka delivery order.
        String levels = "WITH graded AS (SELECT e.*, features->>'$.raw_score' raw_score, " +
                "CASE WHEN score>COALESCE(features->>'$.high_threshold',2*threshold) THEN 3 " +
                "WHEN warned THEN 2 WHEN score>features->>'$.watch_threshold' THEN 1 ELSE 0 END grade " +
                "FROM preflight_evaluation e WHERE run_id=?), ";
        String changes = levels + "tracked AS (SELECT g.*, p.score previous_score, " +
                "ELT(g.grade+1,'LOW','WATCH','WARN','CRITICAL') risk, " +
                "CASE WHEN NOT g.timely THEN 'LATE' WHEN p.seq IS NULL THEN 'FIRST' " +
                "WHEN p.grade<2 AND g.grade>=2 THEN 'NEW' WHEN p.grade>=2 AND g.grade<2 THEN 'CLEARED' " +
                "WHEN g.grade>p.grade THEN 'UP' WHEN g.grade<p.grade THEN 'DOWN' " +
                "WHEN g.warned THEN 'PERSISTENT' ELSE 'STABLE' END transition_type " +
                "FROM graded g LEFT JOIN graded p ON g.seq=p.seq AND g.model_version=p.model_version " +
                "AND g.horizon=30 AND p.horizon=120 AND p.timely=1) ";
        String current = changes + ", current_scores AS (SELECT t.*, ROW_NUMBER() OVER " +
                "(PARTITION BY seq ORDER BY horizon ASC) rn FROM tracked t " +
                "WHERE timely=1 AND result_at IS NULL AND departure_marker IS NULL AND deadline>UTC_TIMESTAMP(6)) ";
        data.put("upcoming", jdbc.queryForList(current +
                "SELECT seq,airline,fl_number,origin,dest,scheduled_time,horizon,score,threshold,model_version, " +
                "scored_at,minutes_ahead,risk,raw_score,features->>'$.explanation' explanation,previous_score,transition_type,COUNT(*) OVER() active_count, " +
                "SUM(warned) OVER() alert_count,SUM(grade=3) OVER() critical_count, SUM(grade=1) OVER() watch_count " +
                "FROM current_scores WHERE rn=1 ORDER BY grade DESC,score DESC,seq LIMIT 30", run));
        data.put("flights", jdbc.queryForList(levels +
                "per_flight AS (SELECT model_version,seq,MAX(actual) actual,MAX(warned) alerted, " +
                "MAX(IF(warned,minutes_ahead,NULL)) first_lead,MAX(grade=3) critical, " +
                "MAX(IF(horizon=120,warned,NULL)) early_warn,MAX(IF(horizon=30,warned,NULL)) late_warn " +
                "FROM graded WHERE timely=1 GROUP BY model_version,seq) " +
                "SELECT model_version,COUNT(actual) evaluated,SUM(IF(alerted AND actual=1,1,0)) hits, " +
                "SUM(IF(alerted AND actual=0,1,0)) false_alarms,SUM(IF(NOT alerted AND actual=1,1,0)) misses, " +
                "SUM(IF(critical AND actual=1,1,0)) critical_hits,SUM(critical AND actual IS NOT NULL) critical_evaluated, " +
                "AVG(IF(actual IS NOT NULL,first_lead,NULL)) avg_first_lead, " +
                "SUM(IF(early_warn=0 AND late_warn=1,1,0)) new_count, " +
                "SUM(IF(early_warn=1 AND late_warn=0,1,0)) cleared_count, " +
                "SUM(IF(early_warn=1 AND late_warn=1,1,0)) persistent_count " +
                "FROM per_flight GROUP BY model_version", run));
        // Compare the two most recent non-overlapping windows of resolved predictions.
        data.put("health", jdbc.queryForList(
                "WITH ranked AS (SELECT model_version,horizon,score,actual,warned, " +
                "ROW_NUMBER() OVER(PARTITION BY model_version,horizon ORDER BY result_at DESC,seq DESC) pos " +
                "FROM preflight_evaluation WHERE run_id=? AND timely=1 AND actual IS NOT NULL), " +
                "bins AS (SELECT model_version,horizon,pos<=1000 recent,LEAST(9,FLOOR(score*10)) bucket, " +
                "COUNT(*) n,SUM(actual) positives,SUM(actual AND warned) hits, " +
                "ABS(SUM(score-actual)) gap_sum,SUM(POW(score-actual,2)) errors " +
                "FROM ranked WHERE pos<=2000 GROUP BY model_version,horizon,recent,bucket), " +
                "windows_by_version AS (SELECT model_version,horizon,recent,SUM(n) n, " +
                "SUM(hits)/NULLIF(SUM(positives),0) sensitivity,SUM(gap_sum)/SUM(n) ece, " +
                "SUM(errors)/SUM(n) brier FROM bins GROUP BY model_version,horizon,recent) " +
                "SELECT a.model_version,a.horizon,a.n,a.sensitivity,a.ece,a.brier,b.brier previous_brier, " +
                "CASE WHEN a.n<200 OR a.sensitivity IS NULL THEN 'PENDING' " +
                "WHEN a.sensitivity<0.60 OR a.ece>0.05 OR a.brier>b.brier+0.02 THEN 'WARN' ELSE 'OK' END health " +
                "FROM windows_by_version a LEFT JOIN windows_by_version b ON a.model_version=b.model_version " +
                "AND a.horizon=b.horizon AND b.recent=0 AND b.n=1000 WHERE a.recent=1 " +
                "ORDER BY a.model_version,a.horizon DESC", run));
        data.put("metrics", jdbc.queryForList(
                "SELECT model_version,horizon,threshold,COUNT(*) scored,SUM(1-timely) late, " +
                "AVG(CAST(features->>'$.weather_missing' AS UNSIGNED)) weather_missing_rate, " +
                "SUM(timely AND warned) warnings, SUM(timely AND actual IS NOT NULL) evaluated, " +
                "SUM(timely AND actual IS NOT NULL AND warned) predicted_positive, " +
                "SUM(IF(timely AND actual=1,1,0)) positives,SUM(IF(timely AND actual=1 AND warned,1,0)) hits, " +
                "AVG(IF(timely AND actual IS NOT NULL,POW(score-actual,2),NULL)) brier, " +
                "AVG(IF(timely AND warned, minutes_ahead,NULL)) avg_lead " +
                "FROM preflight_evaluation WHERE run_id=? GROUP BY model_version,horizon,threshold " +
                "ORDER BY MAX(scored_at) DESC,horizon DESC", run));
        String filter = "";
        if ("miss".equals(outcome)) filter = "AND timely AND actual=1 AND NOT warned ";
        if ("false".equals(outcome)) filter = "AND timely AND actual=0 AND warned ";
        if ("hit".equals(outcome)) filter = "AND timely AND actual=1 AND warned ";
        List<Map<String, Object>> results = jdbc.queryForList(changes +
                "SELECT seq,airline,fl_number,origin,dest,horizon,score,warned,timely,actual,cancelled,diverted," +
                "arr_delay,minutes_ahead,result_at,risk,raw_score,features->>'$.explanation' explanation,previous_score,transition_type,model_version FROM tracked WHERE result_at IS NOT NULL " +
                filter + "ORDER BY result_at DESC,seq,horizon DESC LIMIT 21 OFFSET ?", run, (page - 1L) * 20);
        data.put("more", results.size() > 20);
        data.put("results", results.subList(0, Math.min(20, results.size())));
        return data;
    }

    public List<Map<String, Object>> predictionRuns() {
        return jdbc.queryForList("SELECT run_id, MIN(DATE(scheduled_time)) first_day, " +
                "MAX(DATE(scheduled_time)) last_day, COUNT(DISTINCT seq) flights, MAX(scored_at) latest " +
                "FROM preflight_score WHERE run_id<>'live' GROUP BY run_id ORDER BY latest DESC");
    }

    public List<Map<String, Object>> predictionsTop(int limit) {
        return jdbc.queryForList(
                "SELECT fl_date, airline_code, fl_number, origin, dest, crs_dep_time, " +
                "predict_score, predict_label, model_version FROM ads_predictions " +
                "ORDER BY predict_score DESC LIMIT ?", limit);
    }

    public List<Map<String, Object>> modelMetrics() {
        return jdbc.queryForList(
                "SELECT m.*, " +
                "CASE WHEN precision_score + recall_score = 0 THEN 0 " +
                "ELSE 2 * precision_score * recall_score / (precision_score + recall_score) END AS positive_f1 " +
                "FROM ads_model_metrics m ORDER BY train_time DESC");
    }

    public List<Map<String, Object>> airports() {
        return jdbc.queryForList(
                "SELECT airport_code, name, city, country, latitude, longitude, flights " +
                "FROM dim_airport WHERE latitude IS NOT NULL ORDER BY flights DESC");
    }

    public Map<String, Object> flightList(String date, String airline, String origin, String dest, Integer number,
                                          Double minDelay, Double maxDelay, int page, int size) {
        page = Math.max(1, page);
        size = Math.max(1, Math.min(200, size));
        StringBuilder where = new StringBuilder(" WHERE 1=1");
        List<Object> args = new ArrayList<>();
        if (number != null) {
            where.append(" AND fl_number = ?");
            args.add(number);
        }
        if (date != null && !date.trim().isEmpty()) {
            where.append(" AND fl_date = ?");
            args.add(date.trim());
        }
        if (airline != null && !airline.trim().isEmpty()) {
            where.append(" AND airline_code = ?");
            args.add(airline.trim().toUpperCase());
        }
        if (origin != null && !origin.trim().isEmpty()) {
            where.append(" AND origin = ?");
            args.add(origin.trim().toUpperCase());
        }
        if (dest != null && !dest.trim().isEmpty()) {
            where.append(" AND dest = ?");
            args.add(dest.trim().toUpperCase());
        }
        if (minDelay != null) {
            where.append(" AND arr_delay >= ?");
            args.add(minDelay);
        }
        if (maxDelay != null) {
            where.append(" AND arr_delay <= ?");
            args.add(maxDelay);
        }
        Long total = jdbc.queryForObject("SELECT COUNT(*) FROM ads_flight_list" + where, Long.class, args.toArray());
        List<Object> pageArgs = new ArrayList<>(args);
        pageArgs.add(size);
        pageArgs.add((page - 1L) * size);
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT rowkey, fl_date, airline_code, airline_name, fl_number, origin, dest, " +
                "crs_dep_time, dep_delay, arr_delay, cancelled, " +
                "CASE WHEN cancelled=1 THEN 'cancelled' WHEN arr_delay IS NULL THEN 'unknown' " +
                "WHEN arr_delay>=15 THEN 'delayed' ELSE 'ontime' END status, distance " +
                "FROM ads_flight_list" + where +
                " ORDER BY fl_date DESC, crs_dep_time, rowkey LIMIT ? OFFSET ?",
                pageArgs.toArray());
        Map<String, Object> result = new LinkedHashMap<>();
        result.putAll(jdbc.queryForMap("SELECT MIN(fl_date) first_date, MAX(fl_date) last_date FROM ads_flight_list"));
        result.put("total", total == null ? 0 : total);
        result.put("page", page);
        result.put("size", size);
        result.put("rows", rows);
        return result;
    }
}
