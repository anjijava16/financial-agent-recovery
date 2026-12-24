package com.finance.recovery.reconciliation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ReconciliationSchedule {
    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationSchedule.class);
    private final RecoveryService recovery;

    ReconciliationSchedule(RecoveryService recovery) {
        this.recovery = recovery;
    }

    @Scheduled(fixedDelayString = "${app.scan-ms}")
    public void scan() {
        for (String stream : recovery.streams()) {
            try {
                var report = recovery.reconcile(stream);
                if (!report.complete()) {
                    LOG.warn("stream={} through={} halted={} findings={} repairs={}", stream, report.throughSequence(),
                            report.halted(), report.findings().size(), report.repairsRequested().size());
                }
            } catch (RuntimeException e) {
                LOG.error("Reconciliation of {} failed; other streams continue", stream, e);
            }
        }
    }
}
