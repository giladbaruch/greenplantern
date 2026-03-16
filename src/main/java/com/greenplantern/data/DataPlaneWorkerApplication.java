package com.greenplantern.data;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.greenplantern.common.Models.Assignment;
import com.greenplantern.common.Models.IngestionSpec;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import io.prometheus.client.exporter.HTTPServer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public final class DataPlaneWorkerApplication {
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final TypeReference<List<Assignment>> ASSIGNMENT_LIST_TYPE = new TypeReference<>() {};

    private static final Counter CONSUMED_RECORDS = Counter.build()
            .name("gp_worker_consumed_records_total")
            .help("Kafka records consumed by worker")
            .labelNames("topic")
            .register();

    private static final Counter FLUSHED_RECORDS = Counter.build()
            .name("gp_worker_flushed_records_total")
            .help("Records flushed to Greenplum")
            .labelNames("topic", "partition")
            .register();

    private static final Counter UPSERT_FAILURES = Counter.build()
            .name("gp_worker_upsert_failures_total")
            .help("Upsert failures when writing to Greenplum")
            .labelNames("topic")
            .register();

    private static final Counter DECODE_FAILURES = Counter.build()
            .name("gp_worker_decode_failures_total")
            .help("Payload decode failures")
            .labelNames("topic")
            .register();

    private static final Counter DLQ_PUBLISHED = Counter.build()
            .name("gp_worker_dlq_published_total")
            .help("Records published to DLQ")
            .labelNames("topic")
            .register();

    private static final Gauge ASSIGNED_TOPICS = Gauge.build()
            .name("gp_worker_assigned_topics")
            .help("Assigned topics for worker")
            .register();

    private static final Histogram FLUSH_LATENCY = Histogram.build()
            .name("gp_worker_flush_seconds")
            .help("Flush latency by topic/partition")
            .labelNames("topic", "partition")
            .register();

    private DataPlaneWorkerApplication() {}

    public static void main(String[] args) throws Exception {
        RuntimeConfig config = RuntimeConfig.fromEnv();

        ObjectMapper mapper = new ObjectMapper();
        HttpClient http = HttpClient.newHttpClient();

        registerWorker(http, config.controlPlaneUrl(), config.workerId());
        IngestionSpec spec = fetchSpec(http, mapper, config.controlPlaneUrl());

        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl(spec.greenplumJdbcUrl());
        hikariConfig.setUsername(spec.greenplumUser());
        hikariConfig.setPassword(spec.greenplumPassword());
        hikariConfig.setMaximumPoolSize(spec.maxConnections());

        try (HTTPServer ignoredMetricsServer = new HTTPServer(new InetSocketAddress(config.metricsPort()), true);
             HikariDataSource dataSource = new HikariDataSource(hikariConfig);
             KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties(spec));
             KafkaProducer<String, String> dlqProducer = new KafkaProducer<>(producerProperties(spec));
        ) {
            GreenplumUpsertService upsertService = new GreenplumUpsertService(dataSource);
            BufferState bufferState = new BufferState();

            long lastRefresh = 0;
            while (true) {
                long now = System.currentTimeMillis();
                if ((now - lastRefresh) >= (config.assignmentRefreshSeconds() * 1000L)) {
                    bufferState.assignmentsByTopic = fetchAssignments(http, mapper, config.controlPlaneUrl(), config.workerId());
                    ASSIGNED_TOPICS.set(bufferState.assignmentsByTopic.size());
                    consumer.subscribe(bufferState.assignmentsByTopic.keySet());
                    lastRefresh = now;
                }

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record, bufferState, config, mapper, upsertService, dlqProducer);
                }

                flushExpired(upsertService, bufferState, config, dlqProducer, mapper, now);
                consumer.commitSync();
            }
        }
    }

    private static void processRecord(
            ConsumerRecord<String, String> record,
            BufferState bufferState,
            RuntimeConfig config,
            ObjectMapper mapper,
            GreenplumUpsertService upsertService,
            KafkaProducer<String, String> dlqProducer
    ) {
        Assignment assignment = bufferState.assignmentsByTopic.get(record.topic());
        if (assignment == null) {
            return;
        }

        CONSUMED_RECORDS.labels(record.topic()).inc();
        try {
            Map<String, Object> payload = mapper.readValue(record.value(), MAP_TYPE);
            TopicPartitionKey key = new TopicPartitionKey(record.topic(), record.partition());

            List<Map<String, Object>> batch = bufferState.batchesByPartition.computeIfAbsent(key, ignored -> new ArrayList<>());
            batch.add(payload);
            bufferState.firstBufferedAtMs.putIfAbsent(key, System.currentTimeMillis());

            if (batch.size() >= config.batchSize()) {
                flushOnePartition(upsertService, assignment, key, batch, bufferState, config, dlqProducer, mapper, "size");
            }
        } catch (Exception parseError) {
            DECODE_FAILURES.labels(record.topic()).inc();
            publishRecordToDlq(dlqProducer, config.dlqTopic(), record, parseError, config.workerId(), mapper);
        }
    }

    private static void flushExpired(
            GreenplumUpsertService upsertService,
            BufferState bufferState,
            RuntimeConfig config,
            KafkaProducer<String, String> dlqProducer,
            ObjectMapper mapper,
            long now
    ) {
        long ttlMs = config.maxBufferSeconds() * 1000L;
        List<TopicPartitionKey> keys = new ArrayList<>(bufferState.batchesByPartition.keySet());

        for (TopicPartitionKey key : keys) {
            Long firstBuffered = bufferState.firstBufferedAtMs.get(key);
            if (firstBuffered == null || (now - firstBuffered) < ttlMs) {
                continue;
            }
            Assignment assignment = bufferState.assignmentsByTopic.get(key.topic());
            if (assignment == null) {
                bufferState.batchesByPartition.remove(key);
                bufferState.firstBufferedAtMs.remove(key);
                continue;
            }
            List<Map<String, Object>> batch = bufferState.batchesByPartition.get(key);
            if (batch == null || batch.isEmpty()) {
                bufferState.batchesByPartition.remove(key);
                bufferState.firstBufferedAtMs.remove(key);
                continue;
            }
            flushOnePartition(upsertService, assignment, key, batch, bufferState, config, dlqProducer, mapper, "ttl");
        }
    }

    private static void flushOnePartition(
            GreenplumUpsertService upsertService,
            Assignment assignment,
            TopicPartitionKey key,
            List<Map<String, Object>> batch,
            BufferState bufferState,
            RuntimeConfig config,
            KafkaProducer<String, String> dlqProducer,
            ObjectMapper mapper,
            String reason
    ) {
        String partitionLabel = Integer.toString(key.partition());
        Histogram.Timer timer = FLUSH_LATENCY.labels(key.topic(), partitionLabel).startTimer();
        try {
            upsertService.upsertBatch(assignment, batch);
            FLUSHED_RECORDS.labels(key.topic(), partitionLabel).inc(batch.size());
        } catch (Exception upsertError) {
            UPSERT_FAILURES.labels(key.topic()).inc();
            for (Map<String, Object> payload : batch) {
                publishPayloadToDlq(
                        dlqProducer,
                        config.dlqTopic(),
                        key,
                        payload,
                        upsertError,
                        config.workerId(),
                        mapper,
                        reason
                );
            }
        } finally {
            batch.clear();
            bufferState.batchesByPartition.remove(key);
            bufferState.firstBufferedAtMs.remove(key);
            timer.observeDuration();
        }
    }

    private static void publishRecordToDlq(
            KafkaProducer<String, String> producer,
            String dlqTopic,
            ConsumerRecord<String, String> record,
            Exception error,
            String workerId,
            ObjectMapper mapper
    ) {
        try {
            Map<String, Object> dlqEvent = new HashMap<>();
            dlqEvent.put("sourceTopic", record.topic());
            dlqEvent.put("sourcePartition", record.partition());
            dlqEvent.put("sourceOffset", record.offset());
            dlqEvent.put("sourceKey", record.key());
            dlqEvent.put("sourceValue", record.value());
            dlqEvent.put("workerId", workerId);
            dlqEvent.put("error", error.getMessage());
            dlqEvent.put("errorType", "decode");
            dlqEvent.put("timestamp", Instant.now().toString());

            producer.send(new ProducerRecord<>(dlqTopic, record.key(), mapper.writeValueAsString(dlqEvent)));
            DLQ_PUBLISHED.labels(record.topic()).inc();
        } catch (Exception dlqError) {
            System.err.println("failed to publish decode DLQ event for topic=" + record.topic() + " error=" + dlqError.getMessage());
        }
    }

    private static void publishPayloadToDlq(
            KafkaProducer<String, String> producer,
            String dlqTopic,
            TopicPartitionKey source,
            Map<String, Object> sourcePayload,
            Exception error,
            String workerId,
            ObjectMapper mapper,
            String flushReason
    ) {
        try {
            Map<String, Object> dlqEvent = new HashMap<>();
            dlqEvent.put("sourceTopic", source.topic());
            dlqEvent.put("sourcePartition", source.partition());
            dlqEvent.put("sourcePayload", sourcePayload);
            dlqEvent.put("workerId", workerId);
            dlqEvent.put("error", error.getMessage());
            dlqEvent.put("errorType", "upsert");
            dlqEvent.put("flushReason", flushReason);
            dlqEvent.put("timestamp", Instant.now().toString());

            producer.send(new ProducerRecord<>(dlqTopic, source.topic() + "-" + source.partition(), mapper.writeValueAsString(dlqEvent)));
            DLQ_PUBLISHED.labels(source.topic()).inc();
        } catch (Exception dlqError) {
            System.err.println("failed to publish upsert DLQ event for topic=" + source.topic() + " error=" + dlqError.getMessage());
        }
    }

    private static Properties consumerProperties(IngestionSpec spec) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, spec.kafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, spec.groupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }

    private static Properties producerProperties(IngestionSpec spec) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, spec.kafkaBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return props;
    }

    private static void registerWorker(HttpClient http, String controlPlane, String workerId) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(controlPlane + "/workers/" + workerId))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static IngestionSpec fetchSpec(HttpClient http, ObjectMapper mapper, String controlPlane) throws Exception {
        HttpRequest request = HttpRequest.newBuilder().uri(URI.create(controlPlane + "/spec")).GET().build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Spec not configured in control plane");
        }
        return mapper.readValue(response.body(), IngestionSpec.class);
    }

    private static Map<String, Assignment> fetchAssignments(HttpClient http, ObjectMapper mapper, String controlPlane, String workerId) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(controlPlane + "/assignments"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("[]"))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        List<Assignment> assignments = mapper.readValue(response.body(), ASSIGNMENT_LIST_TYPE);

        Map<String, Assignment> byTopic = new HashMap<>();
        for (Assignment assignment : assignments) {
            if (workerId.equals(assignment.workerId())) {
                byTopic.put(assignment.topic(), assignment);
            }
        }
        return byTopic;
    }

    private static int envInt(String key, int defaultValue) {
        return Integer.parseInt(System.getenv().getOrDefault(key, Integer.toString(defaultValue)));
    }

    private record RuntimeConfig(
            String controlPlaneUrl,
            String workerId,
            int batchSize,
            int assignmentRefreshSeconds,
            int maxBufferSeconds,
            int metricsPort,
            String dlqTopic
    ) {
        private static RuntimeConfig fromEnv() {
            return new RuntimeConfig(
                    System.getenv().getOrDefault("CONTROL_PLANE_URL", "http://control-plane:8080"),
                    System.getenv().getOrDefault("WORKER_ID", "worker-0"),
                    envInt("BATCH_SIZE", 500),
                    envInt("ASSIGNMENT_REFRESH_SECONDS", 15),
                    envInt("MAX_BUFFER_SECONDS", 5),
                    envInt("METRICS_PORT", 9404),
                    System.getenv().getOrDefault("DLQ_TOPIC", "greenplantern.dlq")
            );
        }
    }

    private static final class BufferState {
        private Map<String, Assignment> assignmentsByTopic = new HashMap<>();
        private final Map<TopicPartitionKey, List<Map<String, Object>>> batchesByPartition = new HashMap<>();
        private final Map<TopicPartitionKey, Long> firstBufferedAtMs = new HashMap<>();
    }

    private record TopicPartitionKey(String topic, int partition) {}
}
