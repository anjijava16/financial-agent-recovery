package com.finance.recovery.integrity;

/**
 * Ablation switches from the paper: D source digest, F epoch fencing, A approval binding,
 * R reconciliation. Anything but {@link #FULL} is for experiments only.
 */
public record Controls(boolean digest, boolean fencing, boolean approval, boolean reconciliation) {
    public static final Controls FULL = new Controls(true, true, true, true);

    /** @param code four characters in the order DFAR, for example {@code 1111} */
    public static Controls parse(String code, boolean experimentsAllowed) {
        if (!code.matches("[01]{4}")) {
            throw new IllegalArgumentException("Controls must be four digits in the order DFAR");
        }
        var controls = new Controls(code.charAt(0) == '1', code.charAt(1) == '1', code.charAt(2) == '1',
                code.charAt(3) == '1');
        if (!controls.equals(FULL) && !experimentsAllowed) {
            throw new IllegalArgumentException("Reduced controls need app.allow-reduced-controls=true");
        }
        return controls;
    }
}
