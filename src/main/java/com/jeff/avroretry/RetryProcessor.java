package com.jeff.avroretry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Pulls rows from job_msg_retry in id-ordered batches, deserializes the AVRO
 * byte_message to JSON, and overwrites byte_message with the UTF-8 JSON bytes.
 *
 * Each batch runs in its own transaction so a poison row does not roll back
 * previously successful conversions.
 */
public class RetryProcessor {

    private static final Logger log = LoggerFactory.getLogger(RetryProcessor.class);

    private final DataSource ds;
    private final AvroJsonDeserializer deserializer;
    private final String schema;
    private final String table;
    private final int batchSize;
    private final String extraWhere;
    private final boolean dryRun;

    public RetryProcessor(DataSource ds, AvroJsonDeserializer deserializer, AppConfig cfg) {
        this.ds = ds;
        this.deserializer = deserializer;
        this.schema     = cfg.get("db.schema", "public");
        this.table      = cfg.get("db.table",  "job_msg_retry");
        this.batchSize  = cfg.getInt("batch.size", 500);
        this.extraWhere = cfg.get("filter.where", "");
        this.dryRun     = cfg.getBool("dry.run", false);
    }

    /** Runs to completion: keeps pulling batches until none remain. */
    public Stats run() throws SQLException {
        Stats stats = new Stats();
        long cursor = Long.MIN_VALUE;

        while (true) {
            List<Row> batch = fetchBatch(cursor);
            if (batch.isEmpty()) break;

            processBatch(batch, stats);
            cursor = batch.get(batch.size() - 1).id;

            log.info("Progress: processed={} ok={} failed={} skipped={} (lastId={})",
                    stats.processed, stats.ok, stats.failed, stats.skipped, cursor);
        }
        return stats;
    }

    private List<Row> fetchBatch(long afterId) throws SQLException {
        StringBuilder sql = new StringBuilder()
                .append("SELECT id, type, byte_message, workflow_name, connection_id, step_name ")
                .append("FROM ").append(qualifiedTable())
                .append(" WHERE id > ?");

        if (extraWhere != null && !extraWhere.isBlank()) {
            sql.append(" AND (").append(extraWhere).append(")");
        }
        sql.append(" ORDER BY id ASC LIMIT ?");

        List<Row> rows = new ArrayList<>(batchSize);
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(sql.toString())) {

            ps.setLong(1, afterId);
            ps.setInt(2, batchSize);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Row r = new Row();
                    r.id            = rs.getLong("id");
                    r.type          = rs.getString("type");
                    r.byteMessage   = rs.getBytes("byte_message");
                    r.workflowName  = rs.getString("workflow_name");
                    r.connectionId  = rs.getLong("connection_id");
                    r.stepName      = rs.getString("step_name");
                    rows.add(r);
                }
            }
            c.commit();
        }
        return rows;
    }

    private void processBatch(List<Row> batch, Stats stats) throws SQLException {
        String updateSql = "UPDATE " + qualifiedTable()
                + " SET byte_message = ? WHERE id = ?";

        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(updateSql)) {

            int queued = 0;
            for (Row r : batch) {
                stats.processed++;
                if (r.byteMessage == null || r.byteMessage.length == 0) {
                    log.warn("Row id={} has empty byte_message; skipping", r.id);
                    stats.skipped++;
                    continue;
                }

                String json;
                try {
                    json = deserializer.toJson(r.byteMessage);
                } catch (Exception e) {
                    log.error("Deserialization failed for id={} type={} workflow={} step={}: {}",
                            r.id, r.type, r.workflowName, r.stepName, e.getMessage());
                    stats.failed++;
                    continue;
                }

                if (dryRun) {
                    log.info("[dry-run] id={} -> {}", r.id,
                            json.length() > 200 ? json.substring(0, 200) + "..." : json);
                    stats.ok++;
                    continue;
                }

                ps.setBytes(1, json.getBytes(StandardCharsets.UTF_8));
                ps.setLong(2, r.id);
                ps.addBatch();
                queued++;
                stats.ok++;
            }

            if (!dryRun && queued > 0) {
                ps.executeBatch();
                c.commit();
            } else {
                c.rollback();
            }
        }
    }

    private String qualifiedTable() {
        // Quote-safe; assumes schema/table are valid identifiers from config.
        return "\"" + schema + "\".\"" + table + "\"";
    }

    /** Simple POJO for an in-flight row. */
    private static final class Row {
        long   id;
        String type;
        byte[] byteMessage;
        String workflowName;
        long   connectionId;
        String stepName;
    }

    /** Run statistics. */
    public static final class Stats {
        public long processed = 0;
        public long ok        = 0;
        public long failed    = 0;
        public long skipped   = 0;

        @Override public String toString() {
            return "Stats{processed=" + processed
                    + ", ok=" + ok
                    + ", failed=" + failed
                    + ", skipped=" + skipped + "}";
        }
    }
}
