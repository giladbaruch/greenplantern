package com.greenplantern.control;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.greenplantern.common.Models.*;
import com.greenplantern.common.Scheduler;
import io.javalin.Javalin;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

public final class ControlPlaneApplication {
    private ControlPlaneApplication() {}

    public static void main(String[] args) {
        ObjectMapper mapper = new ObjectMapper();
        AtomicReference<IngestionSpec> specRef = new AtomicReference<>();
        Set<String> workers = ConcurrentHashMap.newKeySet();

        int port = Integer.parseInt(System.getenv().getOrDefault("CONTROL_PLANE_PORT", "8080"));
        Javalin app = Javalin.create().start(port);

        app.get("/healthz", ctx -> ctx.json(Map.of("status", "ok")));
        app.get("/health", ctx -> ctx.json(Map.of("status", "ok")));

        app.post("/spec", ctx -> {
            IngestionSpec spec = mapper.readValue(ctx.body(), IngestionSpec.class);
            specRef.set(spec);
            ctx.json(Map.of("status", "accepted", "pipelineId", spec.pipelineId()));
        });

        app.get("/spec", ctx -> {
            IngestionSpec spec = specRef.get();
            if (spec == null) {
                ctx.status(404).json(Map.of("error", "ingestion spec not configured"));
            } else {
                ctx.json(spec);
            }
        });

        app.post("/workers/{id}", ctx -> {
            String id = ctx.pathParam("id");
            workers.add(id);
            ctx.json(Map.of("status", "registered", "worker", id));
        });

        app.delete("/workers/{id}", ctx -> {
            String id = ctx.pathParam("id");
            workers.remove(id);
            ctx.json(Map.of("status", "removed", "worker", id));
        });

        app.post("/assignments", ctx -> {
            IngestionSpec spec = specRef.get();
            if (spec == null) {
                ctx.status(400).json(Map.of("error", "ingestion spec not configured"));
                return;
            }
            List<PartitionLag> lag = mapper.readValue(ctx.body(), new TypeReference<>() {});
            List<String> sortedWorkers = new ArrayList<>(workers);
            Collections.sort(sortedWorkers);
            ctx.json(Scheduler.assignWorkers(spec, sortedWorkers, lag));
        });
    }
}
