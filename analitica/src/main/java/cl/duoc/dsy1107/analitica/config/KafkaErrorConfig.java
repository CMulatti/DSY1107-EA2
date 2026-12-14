package cl.duoc.dsy1107.analitica.config;

import cl.duoc.dsy1107.analitica.exception.InvalidEventException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What happens when a listener fails:
 * - Permanent error (broken event): no retries, straight to the dead-letter topic (DLT).
 * - Temporary error (database down...): retry with growing waits, then the DLT.
 * Spring Boot picks up this error handler and applies it to every @KafkaListener.
 */
@Configuration
public class KafkaErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorConfig.class);

    @Bean
    public DefaultErrorHandler errorHandler(ProducerFactory<Object, Object> producerFactory) {

        // 1. Where an event goes when we give up on it: "<topic>.DLT".
        DeadLetterPublishingRecoverer recoverer = deadLetterRecoverer(producerFactory);

        // 2. How long to wait between retries (temporary errors only): 1 s, 2 s, 4 s, 8 s.
        //    The fixed alternative from class would be: new FixedBackOff(1000L, 3)
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(4); //At most 4 retries after the first attempt, so 5 attempts in total. After that, the message goes to the DLT
        backOff.setInitialInterval(1000L); //The first wait is 1,000 ms (1 second)
        backOff.setMultiplier(2.0); //Each wait is double the previous one
        backOff.setMaxInterval(10000L); //No single wait will be longer than 10,000 ms (10 seconds)

        // 3. The handler joins both: retry with the back-off, then give up to the DLT.
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff); //First it retries with the back-off, and when it gives up, it hands the message to the DLT."

        // 4. Permanent errors: retrying cannot fix them, so they go to the DLT at once.
        //    (Broken JSON is already treated this way by Spring Kafka.)
        handler.addNotRetryableExceptions(InvalidEventException.class);

        // 5. Log every failed attempt and every event sent to the DLT.
        handler.setRetryListeners(logListener());

        return handler;
    }

    /**
     * Publishes a failed event to the DLT. It needs two templates, because there are two kinds of failure:
     * - the event was read fine but rejected (our InvalidEventException): it is written as JSON;
     * - the event could not even be read (broken JSON): the original raw bytes are written back unchanged,
     *   so the DLT keeps exactly what arrived.
     */
    private DeadLetterPublishingRecoverer deadLetterRecoverer(ProducerFactory<Object, Object> producerFactory) {
        KafkaTemplate<Object, Object> jsonTemplate = new KafkaTemplate<>(producerFactory);
        KafkaTemplate<Object, Object> bytesTemplate = new KafkaTemplate<>(
                producerFactory, Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));

        // Spring uses the first template whose type matches the failed value, so the specific one goes first.
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        // Same partition number as the original (the DLT has the same 3 partitions).
        return new DeadLetterPublishingRecoverer(
                templates,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
    }

    /** Logging only: it does not change what the handler does. */
    private RetryListener logListener() {
        return new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                // Called after EVERY failed attempt, including the first. It does not mean a retry will follow.
                log.warn("[FAILED] Attempt {} for {}-{}@{}: {}",
                        deliveryAttempt, record.topic(), record.partition(), record.offset(), reason(ex));
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
                log.error("[DLT] {}-{}@{} sent to {}.DLT: {}",
                        record.topic(), record.partition(), record.offset(), record.topic(), reason(ex));
            }
        };
    }

    /** The real cause is wrapped inside several exceptions; show the innermost one. */
    private static String reason(Exception ex) {
        Throwable root = ex;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}