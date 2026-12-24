package com.finance.recovery.reconciliation;

import com.finance.recovery.integrity.Actors;
import com.finance.recovery.integrity.Controls;
import com.finance.recovery.integrity.Ed25519;
import com.finance.recovery.integrity.ReviewBinding;
import com.finance.recovery.outbox.OutboxRelay;
import com.finance.recovery.outbox.OutboxStore;
import com.finance.recovery.web.ApiKeyFilter;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration
@EnableConfigurationProperties(ReconciliationConfig.ActorProperties.class)
public class ReconciliationConfig {
    @ConfigurationProperties("app")
    public record ActorProperties(Map<String, String> actors) {}

    @Bean
    OutboxStore outboxStore(JdbcTemplate jdbc) {
        return new OutboxStore(jdbc, "recovery_outbox");
    }

    @Bean
    OutboxRelay outboxRelay(OutboxStore store, KafkaTemplate<String, Object> kafka, TransactionTemplate tx) {
        return new OutboxRelay(store, kafka, tx);
    }

    @Bean
    RecoveryService recoveryService(JdbcTemplate jdbc, TransactionTemplate tx, OutboxStore outbox,
            ActorProperties properties, @Value("${app.controls}") String controls,
            @Value("${app.allow-reduced-controls}") boolean experiments,
            @Value("${app.intake-public-key}") String intakeKey,
            @Value("${app.required-roles}") List<String> requiredRoles, @Value("${app.grace}") Duration grace,
            @Value("${app.repair-interval}") Duration repairInterval, @Value("${app.max-attempts}") int maxAttempts) {
        boolean enabled = Controls.parse(controls, experiments).reconciliation();
        return new RecoveryService(jdbc, tx, new ReviewBinding(new Actors(properties.actors())),
                Ed25519.publicKey(intakeKey), outbox,
                new RecoveryService.Settings(enabled, grace, repairInterval, maxAttempts, requiredRoles));
    }

    @Bean
    ApiKeyFilter apiKeyFilter(@Value("${app.api-key}") String apiKey) {
        return new ApiKeyFilter(apiKey);
    }
}
