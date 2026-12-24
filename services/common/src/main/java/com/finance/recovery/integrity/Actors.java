package com.finance.recovery.integrity;

import java.security.PublicKey;
import java.util.LinkedHashMap;
import java.util.Map;

/** Pinned identities: which key speaks for which actor, and which single role that actor may take. */
public final class Actors {
    public static final String PLANNER = "PLANNER";

    private record Identity(String role, PublicKey key) {}

    private final Map<String, Identity> identities = new LinkedHashMap<>();

    /** @param entries actor to {@code ROLE:base64PublicKey}. Removing an entry revokes the actor. */
    public Actors(Map<String, String> entries) {
        entries.forEach((actor, value) -> {
            int split = value.indexOf(':');
            if (split < 1) {
                throw new IllegalArgumentException("Actor " + actor + " must be ROLE:key");
            }
            identities.put(actor, new Identity(value.substring(0, split), Ed25519.publicKey(value.substring(split + 1))));
        });
    }

    public boolean authentic(String actor, String role, byte[] message, String signature) {
        Identity identity = identities.get(actor);
        return identity != null && identity.role().equals(role) && Ed25519.verify(identity.key(), message, signature);
    }
}
