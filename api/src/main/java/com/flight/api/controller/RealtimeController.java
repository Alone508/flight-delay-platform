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
@RequestMapping("/api/realtime")
public class RealtimeController {
    private final QueryService queryService;

    private final ReplayService replay;

    public RealtimeController(QueryService queryService, ReplayService replay) {
        this.replay = replay;
        this.queryService = queryService;
    }

    @GetMapping("/snapshot")
    public ApiResponse<Map<String, Object>> snapshot() throws IOException {
        return ApiResponse.ok(replay.snapshot());
    }

    @GetMapping("/kpi")
    public ApiResponse<List<Map<String, Object>>> kpi() {
        return ApiResponse.ok(queryService.realtimeKpi());
    }

    @GetMapping("/trend")
    public ApiResponse<List<Map<String, Object>>> trend(@RequestParam(defaultValue = "60") int minutes) {
        return ApiResponse.ok(queryService.realtimeTrend(minutes));
    }
}
