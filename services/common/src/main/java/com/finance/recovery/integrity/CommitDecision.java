package com.finance.recovery.integrity;

import java.util.List;
import java.util.Map;

/**
 * @param evidence IDs of the reviews that authorise the commit
 * @param rejectedEvidence review ID to the reason it was not usable
 */
public record CommitDecision(Kind kind, List<String> reasons, List<String> evidence,
        Map<String, String> rejectedEvidence) {
    public enum Kind { WAIT, COMMIT, REJECTED, DENIED }
}
