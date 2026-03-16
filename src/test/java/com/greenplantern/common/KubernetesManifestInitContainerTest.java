package com.greenplantern.common;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

class KubernetesManifestInitContainerTest {

    @Test
    void dataPlaneManifestIncludesInitContainersForDependencyChecks() throws IOException {
        String yaml = Files.readString(Path.of("k8s/data-plane-statefulset.yaml"));

        assertTrue(yaml.contains("initContainers:"));
        assertTrue(yaml.contains("name: wait-control-plane"));
        assertTrue(yaml.contains("http://control-plane:8080/health"));
        assertTrue(yaml.contains("name: wait-kafka"));
        assertTrue(yaml.contains("nc -z kafka 9092"));
        assertTrue(yaml.contains("name: wait-greenplum"));
        assertTrue(yaml.contains("nc -z greenplum 5432"));
    }

    @Test
    void dataPlaneManifestIncludesOperationalEnvSettings() throws IOException {
        String yaml = Files.readString(Path.of("k8s/data-plane-statefulset.yaml"));

        assertTrue(yaml.contains("name: MAX_BUFFER_SECONDS"));
        assertTrue(yaml.contains("name: METRICS_PORT"));
        assertTrue(yaml.contains("name: DLQ_TOPIC"));
        assertTrue(yaml.contains("name: JAVA_TOOL_OPTIONS"));
        assertTrue(yaml.contains("-XX:+UseG1GC"));
    }
}
