package com.finance.recovery.gateway;

import com.finance.recovery.Topics;
import com.finance.recovery.kafka.EventListeners;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class GatewayListeners implements DisposableBean {
    private final CommitService commits;
    private final OwnershipStore ownership;

    public GatewayListeners(CommitService commits, OwnershipStore ownership) {
        this.commits = commits;
        this.ownership = ownership;
    }

    @KafkaListener(topics = Topics.PROPOSED, groupId = "commit-gateway.proposed")
    public void proposed(ConsumerRecord<String, GenericRecord> record) {
        commits.onProposal(record.value(), EventListeners.traceparent(record));
    }

    @KafkaListener(topics = Topics.REVIEWED, groupId = "commit-gateway.reviewed")
    public void reviewed(ConsumerRecord<String, GenericRecord> record) {
        commits.onReview(record.value());
    }

    @Scheduled(fixedDelayString = "${app.lease-renew-ms}")
    public void renew() {
        ownership.renewAll();
    }

    /** Runs after the listener containers have stopped. */
    @Override
    public void destroy() {
        ownership.release();
    }
}
