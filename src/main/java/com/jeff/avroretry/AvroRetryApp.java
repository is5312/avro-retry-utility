package com.jeff.avroretry;

import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;

/** Entry point. */
public class AvroRetryApp {

    private static final Logger log = LoggerFactory.getLogger(AvroRetryApp.class);

    public static void main(String[] args) {
        long start = System.currentTimeMillis();
        AppConfig cfg = AppConfig.load();

        log.info("Starting AVRO retry utility (dryRun={}, batchSize={}, table={}.{}, outputDir={})",
                cfg.getBool("dry.run", false),
                cfg.getInt("batch.size", 500),
                cfg.get("db.schema", "public"),
                cfg.get("db.table", "job_msg_retry"),
                cfg.get("output.dir", "./output/retry-records"));

        DataSource ds = DataSourceFactory.create(cfg);
        try (AvroJsonDeserializer deser = new AvroJsonDeserializer(cfg)) {

            RetryProcessor processor = new RetryProcessor(ds, deser, cfg);
            RetryProcessor.Stats stats = processor.run();

            long elapsed = System.currentTimeMillis() - start;
            log.info("Done in {} ms. {}", elapsed, stats);

            // Non-zero exit if any rows failed, so cron/CI surfaces it.
            if (stats.failed > 0) System.exit(2);
        } catch (Exception e) {
            log.error("Fatal error in AVRO retry utility", e);
            System.exit(1);
        } finally {
            if (ds instanceof HikariDataSource) {
                ((HikariDataSource) ds).close();
            }
        }
    }
}
