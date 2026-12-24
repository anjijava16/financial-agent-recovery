package com.finance.recovery;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/**
 * Loads the released Avro contracts and converts records.
 *
 * <p>Generic records keep the stored evidence byte-for-byte reproducible: what was signed and received
 * is what is verified again during reconciliation.
 */
public final class AvroContracts {
    private static final Map<String, Schema> CACHE = new ConcurrentHashMap<>();

    private AvroContracts() {}

    /** @param name file name without extension, e.g. {@code message.reviewed.v1} */
    public static Schema schema(String name) {
        return CACHE.computeIfAbsent(name, n -> {
            try (InputStream in = AvroContracts.class.getResourceAsStream("/avro/" + n + ".avsc")) {
                if (in == null) {
                    throw new IllegalArgumentException("Unknown contract " + n);
                }
                return new Schema.Parser().parse(in);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    public static byte[] encode(GenericRecord record) {
        try {
            var out = new ByteArrayOutputStream();
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(record.getSchema()).write(record, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static GenericRecord decode(Schema writer, byte[] payload) {
        try {
            return new GenericDatumReader<GenericRecord>(writer)
                    .read(null, DecoderFactory.get().binaryDecoder(payload, null));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
