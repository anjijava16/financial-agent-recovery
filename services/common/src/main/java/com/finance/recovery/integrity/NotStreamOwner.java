package com.finance.recovery.integrity;

/** This instance may not write to the stream now. Retrying is correct: the lease may be about to expire. */
public class NotStreamOwner extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public NotStreamOwner(String stream) {
        super("Not the current owner of stream " + stream);
    }
}
