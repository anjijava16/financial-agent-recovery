package com.finance.recovery.intake;

import com.finance.recovery.integrity.Ed25519;
import com.finance.recovery.outbox.OutboxRelay;
import com.finance.recovery.outbox.OutboxStore;
import com.finance.recovery.web.ApiKeyFilter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootApplication
@EnableScheduling
public class IntakeApplication {
    public static void main(String[] args) {
        SpringApplication.run(IntakeApplication.class, args);
    }

    @Bean
    OutboxStore outboxStore(JdbcTemplate jdbc) {
        return new OutboxStore(jdbc, "intake_outbox");
    }

    @Bean
    OutboxRelay outboxRelay(OutboxStore store, KafkaTemplate<String, Object> kafka, TransactionTemplate tx) {
        return new OutboxRelay(store, kafka, tx);
    }

    @Bean
    IntakeService intakeService(JdbcTemplate jdbc, TransactionTemplate tx, OutboxStore outbox,
            @Value("${app.intake-private-key}") String privateKey) {
        return new IntakeService(jdbc, tx, outbox, Ed25519.privateKey(privateKey));
    }

    @Bean
    ApiKeyFilter apiKeyFilter(@Value("${app.api-key}") String apiKey) {
        return new ApiKeyFilter(apiKey);
    }
}
