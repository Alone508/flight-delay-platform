package com.flight.api.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.flight.api.common.ApiResponse;
import com.flight.api.service.ReplayService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.*;

@RestController
@RequestMapping("/api/replay")
public class ReplayController {
    private final ReplayService replay;
    private final Path root;
    private final Path logs;
    private Process worker;
    private boolean pausing;

    public ReplayController(ReplayService replay, @Value("${PROJECT_DIR:.}") String project) {
        this.replay = replay;
        root = Paths.get(project).toAbsolutePath().normalize();
        logs = root.resolve("data/logs");
    }

    private boolean running() {
        return worker != null && worker.isAlive();
    }

    @GetMapping
    public synchronized ApiResponse<Map<String, Object>> status() throws IOException {
        JsonNode state = replay.state();
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("running", running());
        data.put("pausing", running() && pausing);
        data.put("failed", worker != null && !running() && worker.exitValue() != 0);
        data.put("date", state.path("web_date").asText(""));
        data.put("canStart", !running() && (state.size() == 0 || state.path("finished").asBoolean()));
        data.put("canResume", !running() && state.has("web_date") && !state.path("finished").asBoolean());
        return ApiResponse.ok(data);
    }

    @PostMapping("/{action}")
    public synchronized ApiResponse<?> control(@PathVariable String action,
            @RequestHeader(value="X-Replay-Token", defaultValue="") String token,
            @RequestParam(defaultValue="") String date, @RequestParam(defaultValue="120") int speed) throws IOException {
        Path file = logs.resolve("replay.token");
        if (token.isEmpty() || !Files.isRegularFile(file) || !MessageDigest.isEqual(
                new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim().getBytes(StandardCharsets.UTF_8),
                token.getBytes(StandardCharsets.UTF_8))) return ApiResponse.error(403, "回放口令无效");
        if ("pause".equals(action)) {
            if (!running()) return ApiResponse.error(409, "没有运行中的网页回放");
            worker.getOutputStream().close();
            pausing = true;
            return status();
        }
        if (running()) return ApiResponse.error(409, "已有回放运行中");
        JsonNode state = replay.state();
        boolean start = "start".equals(action);
        if (!start && !"resume".equals(action)) return ApiResponse.error(400, "未知操作");
        if (start && state.size() > 0 && !state.path("finished").asBoolean())
            return ApiResponse.error(409, "已有未完成的回放");
        if (!start) {
            if (!state.has("web_date") || state.path("finished").asBoolean())
                return ApiResponse.error(409, "没有可继续的网页回放");
            date = state.path("web_date").asText();
        }
        try {
            LocalDate day = LocalDate.parse(date);
            if (day.isBefore(LocalDate.of(2023, 1, 1)) || day.isAfter(LocalDate.of(2023, 8, 31)))
                return ApiResponse.error(400, "超出预测数据范围");
        } catch (DateTimeParseException ex) {
            return ApiResponse.error(400, "日期格式无效");
        }
        if (speed < 1 || speed > 1440) return ApiResponse.error(400, "倍速应为 1 至 1440");
        List<String> args = new ArrayList<>(Arrays.asList(".venv/bin/python", "-I", "collector/flight_replay.py",
                "--web", "--predict", "--start-date", date, "--end-date", date, "--speedup",
                String.valueOf(speed), "--offset-file", replay.offsetPath().toAbsolutePath().toString()));
        if (start) args.add("--reset");
        worker = new ProcessBuilder(args).directory(root.toFile()).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(logs.resolve("web-replay.out").toFile())).start();
        pausing = false;
        return status();
    }
}
