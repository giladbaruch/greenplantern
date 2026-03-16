package com.greenplantern.data;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.greenplantern.common.Models.Assignment;
import com.greenplantern.common.Models.LoadProtocol;
import com.zaxxer.hikari.HikariDataSource;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class GreenplumUpsertService {
    private final HikariDataSource dataSource;
    private final ObjectMapper mapper = new ObjectMapper();

    public GreenplumUpsertService(HikariDataSource dataSource) {
        this.dataSource = dataSource;
    }

    public void upsertBatch(Assignment assignment, List<Map<String, Object>> records) throws Exception {
        if (records.isEmpty()) return;

        if (assignment.loadProtocol() == LoadProtocol.GPFDIST_EXTERNAL) {
            throw new UnsupportedOperationException(
                    "GPFDIST_EXTERNAL requires gpfdist service + external table DDL managed by platform ops");
        }
        distributedCopyMergeUpsert(assignment, records);
    }

    private void distributedCopyMergeUpsert(Assignment assignment, List<Map<String, Object>> records) throws Exception {
        String staging = "stg_" + UUID.randomUUID().toString().replace("-", "");
        String distributionColumn = assignment.distributedByColumn() == null || assignment.distributedByColumn().isBlank()
                ? assignment.keyColumn()
                : assignment.distributedByColumn();
        String payloadColumn = assignment.payloadColumn() == null || assignment.payloadColumn().isBlank()
                ? "payload"
                : assignment.payloadColumn();

        String createStaging = "CREATE TEMP TABLE " + staging + " (" +
                assignment.keyColumn() + " text, " + payloadColumn + " jsonb) " +
                "DISTRIBUTED BY (" + distributionColumn + ") ON COMMIT DROP";

        String copySql = "COPY " + staging + " (" + assignment.keyColumn() + ", " + payloadColumn + ") FROM STDIN WITH (FORMAT csv, DELIMITER E'\\t', QUOTE E'\\b')";

        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> row : records) {
            Object keyValue = row.get(assignment.keyColumn());
            if (keyValue == null) {
                continue;
            }
            sb.append(keyValue).append('\t').append(mapper.writeValueAsString(row)).append('\n');
        }

        try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            st.execute("SET gp_enable_direct_dispatch=on");
            st.execute(createStaging);

            PGConnection pg = conn.unwrap(PGConnection.class);
            CopyManager cm = pg.getCopyAPI();
            cm.copyIn(copySql, new ByteArrayInputStream(sb.toString().getBytes(StandardCharsets.UTF_8)));

            String mergeSql = "MERGE INTO " + assignment.table() + " t USING " + staging + " s " +
                    "ON (t." + assignment.keyColumn() + " = s." + assignment.keyColumn() + ") " +
                    "WHEN MATCHED THEN UPDATE SET " + payloadColumn + " = s." + payloadColumn + " " +
                    "WHEN NOT MATCHED THEN INSERT (" + assignment.keyColumn() + ", " + payloadColumn + ") " +
                    "VALUES (s." + assignment.keyColumn() + ", s." + payloadColumn + ")";
            st.execute(mergeSql);
            conn.commit();
        }
    }
}
