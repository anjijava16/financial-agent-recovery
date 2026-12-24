package com.finance.recovery.integrity;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Canonical bytes for hashing and signing: every field is UTF-8 prefixed with its length, and the first
 * field names the purpose. Two different field lists can never produce the same bytes.
 *
 * <p>The Python agents implement the same format; {@code contracts/vectors/integrity.json} pins both.
 */
public final class Canonical {
    private Canonical() {}

    public static byte[] bytes(Object... fields) {
        var out = new ByteArrayOutputStream();
        for (Object field : fields) {
            byte[] value = field.toString().getBytes(StandardCharsets.UTF_8);
            out.writeBytes(ByteBuffer.allocate(4).putInt(value.length).array());
            out.writeBytes(value);
        }
        return out.toByteArray();
    }

    /** Source descriptor h = H(s, n, k, p). */
    public static String digest(String stream, long sequence, String messageKey, Payload p) {
        byte[] canonical = bytes("source.v1", stream, sequence, messageKey,
                p.debtorRef(), p.creditorRef(), p.amountMinor(), p.currency(), p.lifecycle());
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
