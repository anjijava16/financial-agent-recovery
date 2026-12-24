package com.finance.recovery.integrity;

import org.apache.avro.generic.GenericRecord;

/** q_a in the paper. Every field that carries authority is covered by the signature. */
public record Review(String eventId, String taskId, String proposalEventId, String messageKey, String digest,
        int policyRevision, String role, String actor, String decision, String modelId, String decisionMode,
        String signature) {

    public static Review from(GenericRecord e) {
        return new Review(e.get("eventId").toString(), e.get("taskId").toString(),
                e.get("proposalEventId").toString(), e.get("messageKey").toString(), e.get("digest").toString(),
                (Integer) e.get("policyRevision"), e.get("role").toString(), e.get("actor").toString(),
                e.get("decision").toString(), e.get("modelId").toString(), e.get("decisionMode").toString(),
                e.get("signature").toString());
    }

    public byte[] canonical() {
        return Canonical.bytes("review.v1", eventId, taskId, proposalEventId, messageKey, digest, policyRevision,
                role, actor, decision, modelId, decisionMode);
    }
}
