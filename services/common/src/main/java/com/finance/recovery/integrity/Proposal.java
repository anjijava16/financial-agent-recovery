package com.finance.recovery.integrity;

import org.apache.avro.generic.GenericRecord;

/** P in the paper: task t, proposal event u, source descriptor h, policy revision v, writer epoch e. */
public record Proposal(String eventId, String taskId, String stream, long sequence, String messageKey,
        Payload payload, String digest, int policyRevision, long epoch, String actor, String signature) {

    public static Proposal from(GenericRecord e) {
        return new Proposal(e.get("eventId").toString(), e.get("taskId").toString(), e.get("stream").toString(),
                (Long) e.get("sequence"), e.get("messageKey").toString(), Payload.from(e), e.get("digest").toString(),
                (Integer) e.get("policyRevision"), (Long) e.get("epoch"), e.get("actor").toString(),
                e.get("signature").toString());
    }

    public byte[] canonical() {
        return Canonical.bytes("proposal.v1", eventId, taskId, stream, sequence, messageKey, digest, policyRevision,
                epoch, actor);
    }
}
