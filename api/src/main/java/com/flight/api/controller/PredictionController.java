package com.flight.api.controller;

import java.io.IOException;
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

    public PredictionController(QueryService queryService, ReplayService replay) {
        this.replay = replay;
        this.queryService = queryService;
    }

    @GetMapping("/predictions/realtime")
    public ApiResponse<Map<String, Object>> realtime(@RequestParam(defaultValue = "false") boolean live)
            throws IOException {
        return ApiResponse.ok(queryService.preflight(live ? "live" : replay.predictionRun()));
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
