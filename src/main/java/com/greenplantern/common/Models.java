package com.greenplantern.common;

import java.util.List;

public final class Models {
    private Models() {}

    public enum Priority {
        LOW(25), NORMAL(50), HIGH(75), CRITICAL(100);
        private final int value;
        Priority(int value) { this.value = value; }
        public int value() { return value; }
    }

    /**
     * Greenplum ingestion protocol.
     * COPY_MERGE_DISTRIBUTED: app COPY -> distributed staging table -> MERGE
     * GPFDIST_EXTERNAL: optional protocol placeholder for external table + gpfdist loading.
     */
    public enum LoadProtocol {
        COPY_MERGE_DISTRIBUTED,
        GPFDIST_EXTERNAL
    }

    public record TopicBinding(
            String topic,
            String table,
            Priority priority,
            int maxLagSeconds,
            String keyColumn,
            String payloadColumn,
            String distributedByColumn,
            LoadProtocol loadProtocol
    ) {}

    public record IngestionSpec(
            String pipelineId,
            String groupId,
            String kafkaBootstrapServers,
            String greenplumJdbcUrl,
            String greenplumUser,
            String greenplumPassword,
            int maxConnections,
            List<TopicBinding> bindings
    ) {}

    public record PartitionLag(String topic, int partition, int lagSeconds) {}

    public record Assignment(
            String workerId,
            String topic,
            String table,
            Priority priority,
            String keyColumn,
            String payloadColumn,
            String distributedByColumn,
            LoadProtocol loadProtocol,
            String reason
    ) {}
}
