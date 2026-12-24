package com.finance.recovery.kafka;

import com.finance.recovery.Topics;
import com.finance.recovery.integrity.NotStreamOwner;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.NonTransientDataAccessException;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.TransactionException;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/** Bounded retries, then the dead-letter topic. Undecodable bytes are forwarded unchanged. */
public final class KafkaErrorHandling {
    private KafkaErrorHandling() {}

    public static DefaultErrorHandler deadLettering(
            KafkaTemplate<String, Object> avro, ProducerFactory<String, Object> producerFactory) {
        Map<String, Object> config = new LinkedHashMap<>(producerFactory.getConfigurationProperties());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        var raw = new KafkaTemplate<>(new DefaultKafkaProducerFactory<String, Object>(config));

        var templates = new LinkedHashMap<Class<?>, KafkaOperations<?, ?>>();
        templates.put(byte[].class, raw);
        templates.put(Object.class, avro);
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, error) -> new TopicPartition(Topics.deadLetter(record.topic()), 0));

        var backOff = new ExponentialBackOff(500L, 2.0);
        backOff.setMaxInterval(10_000L);
        backOff.setMaxElapsedTime(60_000L);
        var handler = new DefaultErrorHandler(recoverer, backOff);
        // Neither a database outage nor a pending takeover is the event's fault, so wait instead of dead-lettering.
        handler.setBackOffFunction((record, error) ->
                isInfrastructure(error) ? new FixedBackOff(2_000L, FixedBackOff.UNLIMITED_ATTEMPTS) : null);
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }

    static boolean isInfrastructure(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof NotStreamOwner || cause instanceof TransactionException
                    || (cause instanceof DataAccessException && !(cause instanceof NonTransientDataAccessException))
                    || cause instanceof DataAccessResourceFailureException) {
                return true;
            }
        }
        return false;
    }
}
