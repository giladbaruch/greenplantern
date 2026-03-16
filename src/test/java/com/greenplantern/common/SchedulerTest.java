package com.greenplantern.common;

import com.greenplantern.common.Models.*;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SchedulerTest {
    @Test
    void prioritizesHigherPriorityBeforeLag() {
        IngestionSpec spec = new IngestionSpec(
                "p1", "g1", "kafka:9092", "jdbc:postgresql://gp/db", "u", "p", 5,
                List.of(
                        new TopicBinding("low", "public.low", Priority.LOW, 120, "id", "payload", "id", LoadProtocol.COPY_MERGE_DISTRIBUTED),
                        new TopicBinding("high", "public.high", Priority.HIGH, 120, "id", "payload", "id", LoadProtocol.COPY_MERGE_DISTRIBUTED)
                )
        );

        List<Assignment> assignments = Scheduler.assignWorkers(
                spec,
                List.of("w1"),
                List.of(new PartitionLag("low", 0, 600), new PartitionLag("high", 0, 10))
        );

        assertEquals("high", assignments.get(0).topic());
    }

    @Test
    void distributesRoundRobin() {
        IngestionSpec spec = new IngestionSpec(
                "p1", "g1", "kafka:9092", "jdbc:postgresql://gp/db", "u", "p", 5,
                List.of(
                        new TopicBinding("t1", "public.t1", Priority.NORMAL, 120, "id", "payload", "id", LoadProtocol.COPY_MERGE_DISTRIBUTED),
                        new TopicBinding("t2", "public.t2", Priority.NORMAL, 120, "id", "payload", "id", LoadProtocol.COPY_MERGE_DISTRIBUTED),
                        new TopicBinding("t3", "public.t3", Priority.NORMAL, 120, "id", "payload", "id", LoadProtocol.COPY_MERGE_DISTRIBUTED)
                )
        );

        List<Assignment> assignments = Scheduler.assignWorkers(spec, List.of("w1", "w2"), List.of());
        assertEquals("w1", assignments.get(0).workerId());
        assertEquals("w2", assignments.get(1).workerId());
        assertEquals("w1", assignments.get(2).workerId());
    }
}
