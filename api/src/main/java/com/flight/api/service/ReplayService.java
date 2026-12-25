package com.flight.api.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class ReplayService {
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final QueryService queries;
    private final Path offset;

    public ReplayService(JdbcTemplate jdbc, ObjectMapper mapper, QueryService queries,
                         @Value("${REPLAY_OFFSET:${PROJECT_DIR:.}/data/logs/flight_events.offset}") String path) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.queries = queries;
        this.offset = Paths.get(path);
    }

    public String predictionRun() throws IOException {
        if (!Files.exists(offset)) return "live";
        JsonNode state = mapper.readTree(offset.toFile());
        return state.path("predict").asBoolean() ? state.path("run_id").asText() : "live";
    }

    public JsonNode state() throws IOException {
        return Files.exists(offset) ? mapper.readTree(offset.toFile()) : mapper.createObjectNode();
    }

    public Path offsetPath() { return offset; }

    private long age(JsonNode state, String field) {
        return Math.max(0, Duration.between(OffsetDateTime.parse(state.path(field).asText()).toInstant(), Instant.now()).getSeconds());
    }

    @Transactional(readOnly = true)
    public Map<String, Object> snapshot() throws IOException {
        JsonNode state = state();
        Map<String, Object> data = new LinkedHashMap<>();
        String run = state.path("run_id").asText("");
        if (run.isEmpty()) {
            List<Map<String, Object>> rows = queries.realtimeKpi();
            Long age = jdbc.queryForObject("SELECT TIMESTAMPDIFF(SECOND, MAX(updated_at), NOW()) FROM ads_realtime_kpi", Long.class);
            data.put("status", rows.isEmpty() ? "WAITING" : age == null || age > 60 ? "STALE" : "LIVE");
            data.put("age", age);
            data.put("kpi", rows);
            data.put("trend", queries.realtimeTrend(60));
            data.put("alerts", queries.alerts(10));
            return data;
        }
        for (String field : new String[]{"run_id", "written", "total", "speedup", "last_source_time", "last_sent_at"}) {
            data.put(field, state.path(field));
        }
        Map<String, Object> progress = jdbc.queryForMap(
                "SELECT COUNT(*) received, MAX(stat_time) business_time, MAX(processed_at) processed_at, " +
                "COALESCE(SUM(weather_matched),0) weather_matches, " +
                "TIMESTAMPDIFF(SECOND, MAX(processed_at), NOW()) age FROM replay_event WHERE run_id=?", run);
        data.putAll(progress);
        long received = ((Number)progress.get("received")).longValue();
        long pending = state.path("written").asLong() - received;
        long heartbeat = age(state, "updated_at");
        long sinceProcessing = progress.get("age") == null ? age(state, "started_at") : ((Number)progress.get("age")).longValue();
        String status = state.path("status").asText();
        if (pending < 0 || ("FINISHED".equals(status) && state.path("written").asLong() != state.path("total").asLong())) status = "INCONSISTENT";
        else if ("RUNNING".equals(status) && heartbeat > 30) status = "INTERRUPTED";
        else if (pending > 0 && !"FAILED".equals(status) && sinceProcessing > 60 && age(state, "resumed_at") > 60) status = "STALE";
        else if (pending > 0 && ("PAUSED".equals(status) || "FINISHED".equals(status))) status = "DRAINING";
        data.put("status", status);
        data.put("producer_status", state.path("status"));
        data.put("pending", pending);
        Object end = progress.get("business_time");
        String window = " WHERE k.run_id=? AND k.stat_time > DATE_SUB(?, INTERVAL 60 MINUTE) ";
        data.put("kpi", jdbc.queryForList(
                "SELECT MAX(k.stat_time) stat_time, k.airport, a.latitude, a.longitude, SUM(k.eligible) eligible, " +
                "SUM(k.departures) departures, SUM(k.cancelled) cancelled, SUM(k.delayed_flights) delayed_flights, " +
                "SUM(k.avg_dep_delay*k.eligible)/NULLIF(SUM(k.eligible),0) avg_dep_delay, " +
                "1-SUM(k.delayed_flights)/NULLIF(SUM(k.eligible),0) ontime_rate " +
                "FROM replay_kpi k LEFT JOIN dim_airport a ON a.airport_code=k.airport " + window +
                "GROUP BY k.airport,a.latitude,a.longitude ORDER BY departures DESC", run, end));
        data.put("trend", jdbc.queryForList(
                "SELECT stat_time,SUM(eligible) eligible,SUM(departures) departures,SUM(cancelled) cancelled, " +
                "SUM(delayed_flights) delayed_flights,1-SUM(delayed_flights)/NULLIF(SUM(eligible),0) ontime_rate " +
                "FROM replay_kpi k" + window + "GROUP BY stat_time ORDER BY stat_time", run, end));
        data.put("alerts", jdbc.queryForList(
                "SELECT CONCAT(airport,alert_time) id, airport,alert_time,updated_time,recovered_at,level,peak_level," +
                "samples,triggers,avg_delay,delayed_ratio FROM replay_alert WHERE run_id=? " +
                "ORDER BY recovered_at IS NULL DESC, updated_time DESC, airport LIMIT 20", run));
        return data;
    }
}
