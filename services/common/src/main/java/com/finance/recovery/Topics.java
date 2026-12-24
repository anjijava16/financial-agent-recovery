package com.finance.recovery;

public final class Topics {
    public static final String ACCEPTED = "message.accepted";
    public static final String PROPOSED = "message.proposed";
    public static final String REVIEWED = "message.reviewed";
    public static final String OUTCOME = "message.outcome";
    public static final String EXCEPTION = "message.exception";

    private Topics() {}

    public static String deadLetter(String topic) {
        return topic + ".dlq";
    }
}
