package com.jeff.avroretry;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.io.JsonEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

/**
 * Deserializes Confluent-wire-format AVRO bytes into JSON.
 *
 * Wire format: [0x00 magic][4-byte BE schema id][avro binary payload]
 * See: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
 */
public class AvroJsonDeserializer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AvroJsonDeserializer.class);
    private static final byte MAGIC_BYTE = 0x0;
    private static final int  ID_SIZE    = 4;

    private final SchemaRegistryClient registryClient;
    private final ObjectMapper mapper = new ObjectMapper();
    private final boolean prettyJson;

    /** Cache parsed Avro Schemas per id to avoid re-fetch/parse cost. */
    private final Map<Integer, Schema> schemaCache = new HashMap<>();

    public AvroJsonDeserializer(AppConfig cfg) {
        String url = cfg.getRequired("schema.registry.url");

        Map<String, Object> clientCfg = new HashMap<>();
        String basicAuth = cfg.get("schema.registry.basic.auth.user.info", "");
        if (!basicAuth.isBlank()) {
            clientCfg.put(AbstractKafkaAvroSerDeConfig.BASIC_AUTH_CREDENTIALS_SOURCE,
                    cfg.get("schema.registry.basic.auth.credentials.source", "USER_INFO"));
            clientCfg.put(AbstractKafkaAvroSerDeConfig.USER_INFO_CONFIG, basicAuth);
        }

        this.registryClient = new CachedSchemaRegistryClient(url, 256, clientCfg);
        this.prettyJson = cfg.getBool("json.pretty", false);
        log.info("Schema Registry client initialized: url={}, basicAuth={}",
                url, !basicAuth.isBlank());
    }

    /**
     * Deserialize one bytea payload.
     * @return JSON string representation of the Avro record.
     */
    public String toJson(byte[] payload) throws Exception {
        if (payload == null || payload.length < 1 + ID_SIZE) {
            throw new IllegalArgumentException(
                    "Payload too short to be Confluent wire format: " +
                            (payload == null ? "null" : payload.length + " bytes"));
        }

        ByteBuffer buf = ByteBuffer.wrap(payload);
        byte magic = buf.get();
        if (magic != MAGIC_BYTE) {
            throw new IllegalArgumentException(
                    "Unknown magic byte: 0x" + Integer.toHexString(magic & 0xFF));
        }

        int schemaId = buf.getInt();
        Schema schema = resolveSchema(schemaId);

        // Remaining bytes are the avro-binary-encoded record.
        int avroLen = buf.remaining();
        byte[] avroBytes = new byte[avroLen];
        buf.get(avroBytes);

        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(avroBytes, null);
        GenericRecord record = reader.read(null, decoder);

        return recordToJson(record, schema);
    }

    private Schema resolveSchema(int id) throws Exception {
        Schema cached = schemaCache.get(id);
        if (cached != null) return cached;

        // getSchemaById returns a ParsedSchema; for AVRO it wraps an org.apache.avro.Schema.
        AvroSchema parsed = (AvroSchema) registryClient.getSchemaById(id);
        Schema schema = parsed.rawSchema();
        schemaCache.put(id, schema);
        log.debug("Loaded schema id={} name={}", id, schema.getFullName());
        return schema;
    }

    private String recordToJson(GenericRecord record, Schema schema) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // Avro's JsonEncoder emits valid JSON; we round-trip through Jackson
        // for optional pretty-printing and consistent formatting.
        JsonEncoder encoder = EncoderFactory.get().jsonEncoder(schema, out, false);
        GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
        writer.write(record, encoder);
        encoder.flush();

        String raw = out.toString(java.nio.charset.StandardCharsets.UTF_8);
        if (!prettyJson) return raw;
        Object tree = mapper.readValue(raw, Object.class);
        return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(tree);
    }

    @Override
    public void close() {
        // CachedSchemaRegistryClient doesn't require explicit close in 7.x,
        // but keep the hook for forward compatibility.
        schemaCache.clear();
    }
}
