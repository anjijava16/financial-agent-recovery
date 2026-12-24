package com.finance.recovery.outbox;

import com.finance.recovery.AvroContracts;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes outbox rows. A crash between the broker ack and the commit re-sends the batch, so
 * delivery is at-least-once; event IDs are stable and every consumer deduplicates on them.
 */
public class OutboxRelay {
    private static final int BATCH = 200;

    private final OutboxStore store;
    private final KafkaTemplate<String, Object> kafka;
    private final TransactionTemplate tx;

    public OutboxRelay(OutboxStore store, KafkaTemplate<String, Object> kafka, TransactionTemplate tx) {
        this.store = store;
        this.kafka = kafka;
        this.tx = tx;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-ms:200}")
    public void relay() {
        int sent;
        do {
            Integer count = tx.execute(status -> publishBatch());
            sent = count == null ? 0 : count;
        } while (sent == BATCH);
    }

    @Scheduled(cron = "0 17 3 * * *")
    public void purge() {
        tx.execute(status -> store.purge(7));
    }

    private int publishBatch() {
        List<OutboxStore.Message> batch = store.lockBatch(BATCH);
        if (batch.isEmpty()) {
            return 0;
        }
        var futures = new ArrayList<CompletableFuture<?>>(batch.size());
        for (OutboxStore.Message message : batch) {
            GenericRecord value = AvroContracts.decode(AvroContracts.schema(message.contract()), message.payload());
            var record = new ProducerRecord<String, Object>(message.topic(), message.key(), value);
            if (message.traceparent() != null) {
                record.headers().add("traceparent", message.traceparent().getBytes(StandardCharsets.UTF_8));
            }
            futures.add(kafka.send(record));
        }
        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing", e);
        } catch (Exception e) {
            throw new IllegalStateException("Outbox publish failed; batch will be retried", e);
        }
        store.markSent(batch);
        return batch.size();
    }
}
