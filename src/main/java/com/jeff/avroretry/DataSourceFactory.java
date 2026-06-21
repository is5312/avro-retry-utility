package com.jeff.avroretry;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import javax.sql.DataSource;

/** Builds a pooled Postgres DataSource from AppConfig. */
public final class DataSourceFactory {

    private DataSourceFactory() {}

    public static DataSource create(AppConfig cfg) {
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(cfg.getRequired("db.url"));
        hc.setUsername(cfg.getRequired("db.user"));
        hc.setPassword(cfg.getRequired("db.password"));
        hc.setDriverClassName("org.postgresql.Driver");

        // Modest pool: one connection reads, one writes.
        hc.setMaximumPoolSize(4);
        hc.setMinimumIdle(1);
        hc.setPoolName("avro-retry-pool");
        hc.setAutoCommit(false); // we manage transactions per batch

        return new HikariDataSource(hc);
    }
}
