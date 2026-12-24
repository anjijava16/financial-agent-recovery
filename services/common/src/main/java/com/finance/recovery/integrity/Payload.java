package com.finance.recovery.integrity;

import org.apache.avro.generic.GenericRecord;

/** Synthetic payment-like instruction. Amounts are integers in minor units, never floating point. */
public record Payload(String debtorRef, String creditorRef, long amountMinor, String currency, String lifecycle) {
    public static Payload from(GenericRecord event) {
        return new Payload(event.get("debtorRef").toString(), event.get("creditorRef").toString(),
                (Long) event.get("amountMinor"), event.get("currency").toString(), event.get("lifecycle").toString());
    }

    public void writeTo(GenericRecord event) {
        event.put("debtorRef", debtorRef);
        event.put("creditorRef", creditorRef);
        event.put("amountMinor", amountMinor);
        event.put("currency", currency);
        event.put("lifecycle", lifecycle);
    }
}
