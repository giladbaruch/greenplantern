package com.greenplantern.common;

import com.greenplantern.common.Models.*;

import java.util.*;

public final class Scheduler {
    private Scheduler() {}

    public static List<Assignment> assignWorkers(IngestionSpec spec, List<String> workers, List<PartitionLag> lagReport) {
        if (workers.isEmpty()) return List.of();

        Map<String, Integer> lagByTopic = new HashMap<>();
        for (PartitionLag lag : lagReport) {
            lagByTopic.merge(lag.topic(), lag.lagSeconds(), Math::max);
        }

        List<TopicScore> scores = new ArrayList<>();
        for (TopicBinding binding : spec.bindings()) {
            int lag = lagByTopic.getOrDefault(binding.topic(), 0);
            int score = binding.priority().value() * 1000 + lag;
            scores.add(new TopicScore(binding, lag, score));
        }
        scores.sort(Comparator.comparingInt(TopicScore::score).reversed());

        List<Assignment> assignments = new ArrayList<>();
        for (int i = 0; i < scores.size(); i++) {
            TopicScore s = scores.get(i);
            String worker = workers.get(i % workers.size());
            assignments.add(new Assignment(
                    worker,
                    s.binding().topic(),
                    s.binding().table(),
                    s.binding().priority(),
                    s.binding().keyColumn(),
                    s.binding().payloadColumn(),
                    s.binding().distributedByColumn(),
                    s.binding().loadProtocol(),
                    "priority=" + s.binding().priority().value() + ",lag=" + s.lag() + ",score=" + s.score()
            ));
        }
        return assignments;
    }

    private record TopicScore(TopicBinding binding, int lag, int score) {}
}
