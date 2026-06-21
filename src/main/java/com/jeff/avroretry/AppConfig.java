package com.jeff.avroretry;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Centralized configuration loader.
 *
 * Resolution order (later overrides earlier):
 *   1. classpath:application.properties
 *   2. file given by -Dconfig=/path/to/file
 *   3. JVM system properties (-Dkey=value)
 *   4. Environment variables (UPPER_SNAKE_CASE of the key, dots -> underscores)
 */
public final class AppConfig {

    private final Properties props = new Properties();

    private AppConfig() {}

    public static AppConfig load() {
        AppConfig cfg = new AppConfig();
        cfg.loadClasspath();
        cfg.loadExternalFileIfPresent();
        return cfg;
    }

    private void loadClasspath() {
        try (InputStream in = AppConfig.class.getResourceAsStream("/application.properties")) {
            if (in != null) {
                props.load(in);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read bundled application.properties", e);
        }
    }

    private void loadExternalFileIfPresent() {
        String external = System.getProperty("config");
        if (external == null || external.isBlank()) return;
        try (InputStream in = Files.newInputStream(Path.of(external))) {
            props.load(in);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read external config: " + external, e);
        }
    }

    /** Get a string property; sysprop -> env -> file -> default. */
    public String get(String key, String defaultValue) {
        String sys = System.getProperty(key);
        if (sys != null && !sys.isBlank()) return sys;

        String envKey = key.toUpperCase().replace('.', '_');
        String env = System.getenv(envKey);
        if (env != null && !env.isBlank()) return env;

        return props.getProperty(key, defaultValue);
    }

    public String getRequired(String key) {
        String v = get(key, null);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException("Missing required config: " + key);
        }
        return v;
    }

    public int getInt(String key, int defaultValue) {
        String v = get(key, null);
        return (v == null || v.isBlank()) ? defaultValue : Integer.parseInt(v.trim());
    }

    public boolean getBool(String key, boolean defaultValue) {
        String v = get(key, null);
        return (v == null || v.isBlank()) ? defaultValue : Boolean.parseBoolean(v.trim());
    }
}
