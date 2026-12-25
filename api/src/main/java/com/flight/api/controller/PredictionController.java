package com.flight.api.controller;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.beans.factory.annotation.Value;
import java.util.List;
import java.util.Map;

import com.flight.api.common.ApiResponse;
import com.flight.api.service.QueryService;
import com.flight.api.service.ReplayService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
public class PredictionController {
    private final QueryService queryService;

    private final ReplayService replay;
    private final ObjectMapper mapper;
    private final Path status;

    public PredictionController(QueryService queryService, ReplayService replay, ObjectMapper mapper,
                                @Value("${PROJECT_DIR:.}") String project) {
        this.mapper = mapper;
        this.status = Paths.get(project, "data/models/status.json");
        this.replay = replay;
        this.queryService = queryService;
    }

    @GetMapping("/predictions/runs")
    public ApiResponse<List<Map<String, Object>>> runs() {
        return ApiResponse.ok(queryService.predictionRuns());
    }

    @GetMapping("/predictions/realtime")
    public ApiResponse<Map<String, Object>> realtime(@RequestParam(defaultValue = "false") boolean live,
            @RequestParam(required = false) String run,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "all") String outcome)
            throws IOException {
        if (page < 1 || !outcome.matches("all|miss|false|hit")) return ApiResponse.error(400, "无效筛选条件");
        if (run != null && !run.matches("[0-9a-f]{32}")) return ApiResponse.error(400, "无效批次");
        Map<String, Object> data = queryService.preflight(run != null ? run : live ? "live" : replay.predictionRun(), page, outcome);
        if (run != null) return ApiResponse.ok(data);
        if (Files.isRegularFile(status)) {
            try {
                JsonNode job = mapper.readTree(status.toFile());
                data.put("retraining", mapper.createObjectNode().put("status", job.path("status").asText())
                        .put("active", job.path("active").asText()).put("started", job.path("started").asText())
                        .put("finished", job.path("finished").asText()));
            } catch (IOException ex) {
                data.put("retraining", Collections.singletonMap("status", "UNKNOWN"));
            }
        }
        return ApiResponse.ok(data);
    }

    @GetMapping("/predictions/top")
    public ApiResponse<List<Map<String, Object>>> predictionsTop(@RequestParam(defaultValue = "20") int limit) {
        return ApiResponse.ok(queryService.predictionsTop(limit));
    }

    @GetMapping("/model/metrics")
    public ApiResponse<List<Map<String, Object>>> modelMetrics() {
        return ApiResponse.ok(queryService.modelMetrics());
    }
}
