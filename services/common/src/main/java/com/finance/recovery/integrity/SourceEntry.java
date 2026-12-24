package com.finance.recovery.integrity;

/** One accepted source message from the journal J, with its signed descriptor. */
public record SourceEntry(String stream, long sequence, String messageKey, Payload payload, String digest,
        String manifestSignature) {

    /** The journal row still hashes to its descriptor and the intake service signed that descriptor. */
    public boolean intact(java.security.PublicKey intakeKey) {
        return Canonical.digest(stream, sequence, messageKey, payload).equals(digest)
                && Ed25519.verify(intakeKey, manifest(digest), manifestSignature);
    }

    public static byte[] manifest(String digest) {
        return Canonical.bytes("manifest.v1", digest);
    }
}
