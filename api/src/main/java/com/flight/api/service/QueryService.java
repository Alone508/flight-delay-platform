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
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("run_id", run);
        // A newer 30-minute estimate supersedes the 120-minute one, even after a downgrade.
        String current = "WITH current_scores AS (SELECT e.*, ROW_NUMBER() OVER " +
                "(PARTITION BY seq ORDER BY horizon ASC) rn FROM preflight_evaluation e " +
                "WHERE run_id=? AND timely=1 AND result_at IS NULL AND departure_marker IS NULL " +
                "AND deadline>UTC_TIMESTAMP(6)) ";
        data.put("upcoming", jdbc.queryForList(current +
                "SELECT seq,airline,fl_number,origin,dest,scheduled_time,horizon,score,threshold,model_version, " +
                "scored_at,minutes_ahead,CASE WHEN score>=2*threshold THEN 'CRITICAL' " +
                "WHEN warned THEN 'WARN' ELSE 'LOW' END risk, COUNT(*) OVER() active_count, " +
                "SUM(warned) OVER() alert_count FROM current_scores WHERE rn=1 ORDER BY score DESC,seq LIMIT 30", run));
        data.put("metrics", jdbc.queryForList(
                "SELECT model_version,horizon,threshold,COUNT(*) scored,SUM(1-timely) late, " +
                "SUM(timely AND warned) warnings, SUM(timely AND actual IS NOT NULL) evaluated, " +
                "SUM(timely AND actual IS NOT NULL AND warned) predicted_positive, " +
                "SUM(IF(timely AND actual=1,1,0)) positives,SUM(IF(timely AND actual=1 AND warned,1,0)) hits, " +
                "AVG(IF(timely AND warned, minutes_ahead,NULL)) avg_lead " +
                "FROM preflight_evaluation WHERE run_id=? GROUP BY model_version,horizon,threshold " +
                "ORDER BY MAX(scored_at) DESC,horizon DESC", run));
        data.put("results", jdbc.queryForList(
                "SELECT seq,airline,fl_number,origin,dest,horizon,score,warned,timely,actual,cancelled,diverted," +
                "arr_delay,minutes_ahead,result_at FROM preflight_evaluation WHERE run_id=? AND result_at IS NOT NULL " +
                "ORDER BY result_at DESC,seq,horizon DESC LIMIT 20", run));
        return data;
    }

    public List<Map<String, Object>> predictionsTop(int limit) {
        return jdbc.queryForList(
                "SELECT fl_date, airline_code, fl_number, origin, dest, crs_dep_time, " +
                "predict_score, predict_label, model_version FROM ads_predictions " +
                "ORDER BY predict_score DESC LIMIT ?", limit);
    }

    public List<Map<String, Object>> modelMetrics() {
        return jdbc.queryForList(
                "SELECT model_name, model_version, auc, val_auc, threshold, accuracy, f1, " +
                "precision_score, recall_score, " +
                "CASE WHEN precision_score + recall_score = 0 THEN 0 " +
                "ELSE 2 * precision_score * recall_score / (precision_score + recall_score) END AS positive_f1, " +
                "confusion_matrix, feature_importance, train_time " +
                "FROM ads_model_metrics ORDER BY train_time DESC");
    }

    public List<Map<String, Object>> airports() {
        return jdbc.queryForList(
                "SELECT airport_code, name, city, country, latitude, longitude, flights " +
                "FROM dim_airport WHERE latitude IS NOT NULL ORDER BY flights DESC");
    }

    public Map<String, Object> flightList(String date, String airline, String origin, String dest,
                                          Double minDelay, Double maxDelay, int page, int size) {
        StringBuilder where = new StringBuilder(" WHERE 1=1");
        List<Object> args = new ArrayList<>();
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
        pageArgs.add(Math.max(0, (page - 1) * size));
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT rowkey, fl_date, airline_code, airline_name, fl_number, origin, dest, " +
                "crs_dep_time, dep_delay, arr_delay, cancelled, status, distance " +
                "FROM ads_flight_list" + where +
                " ORDER BY fl_date DESC, crs_dep_time LIMIT ? OFFSET ?",
                pageArgs.toArray());
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("total", total == null ? 0 : total);
        result.put("page", page);
        result.put("size", size);
        result.put("rows", rows);
        return result;
    }
}
