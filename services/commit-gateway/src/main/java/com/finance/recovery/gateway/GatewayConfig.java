package com.finance.recovery.gateway;

import com.finance.recovery.integrity.Actors;
import com.finance.recovery.integrity.CommitPolicy;
import com.finance.recovery.integrity.Controls;
import com.finance.recovery.integrity.Ed25519;
import com.finance.recovery.integrity.ReviewBinding;
import com.finance.recovery.kafka.KafkaErrorHandling;
import com.finance.recovery.outbox.OutboxRelay;
import com.finance.recovery.outbox.OutboxStore;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration
@EnableConfigurationProperties(GatewayConfig.ActorProperties.class)
public class GatewayConfig {
    /** {@code app.actors.<name>=ROLE:base64PublicKey}, normally mounted from a file. */
    @ConfigurationProperties("app")
    public record ActorProperties(Map<String, String> actors) {}

    @Bean
    OutboxStore outboxStore(JdbcTemplate jdbc) {
        return new OutboxStore(jdbc, "gateway_outbox");
    }

    @Bean
    OutboxRelay outboxRelay(OutboxStore store, KafkaTemplate<String, Object> kafka, TransactionTemplate tx) {
        return new OutboxRelay(store, kafka, tx);
    }

    /** A new identity per process: a restarted instance must win a new epoch, it cannot resume the old one. */
    @Bean
    OwnershipStore ownershipStore(JdbcTemplate jdbc, TransactionTemplate tx, @Value("${app.lease}") Duration lease) {
        return new OwnershipStore(jdbc, tx, "gateway-" + UUID.randomUUID(), lease);
    }

    @Bean
    CommitService commitService(JdbcTemplate jdbc, TransactionTemplate tx, OwnershipStore ownership,
            OutboxStore outbox, ActorProperties properties, @Value("${app.controls}") String controls,
            @Value("${app.allow-reduced-controls}") boolean experiments,
            @Value("${app.intake-public-key}") String intakeKey,
            @Value("${app.required-roles}") List<String> requiredRoles) {
        var policy = new CommitPolicy(Controls.parse(controls, experiments),
                new ReviewBinding(new Actors(properties.actors())), Ed25519.publicKey(intakeKey), requiredRoles);
        return new CommitService(jdbc, tx, ownership, policy, outbox);
    }

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafka, ProducerFactory<String, Object> factory) {
        return KafkaErrorHandling.deadLettering(kafka, factory);
    }
}
