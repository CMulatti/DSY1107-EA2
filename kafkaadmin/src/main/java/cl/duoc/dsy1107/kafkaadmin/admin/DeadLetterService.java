package cl.duoc.dsy1107.kafkaadmin.admin;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads a dead-letter topic and shows each message in a human-friendly way.
 * Spring stores the details of the failure in binary headers; here we decode them.
 * It only reads: it does not consume the messages or change any consumer group.
 */
@Service
public class DeadLetterService {

    /** One failed event, ready to be read by a person. */
    public record DeadLetter(
            String originalTopic,
            Integer originalPartition,
            Long originalOffset,
            String consumerGroup,
            String exceptionType,
            String reason,
            String key,
            String value,
            Instant arrivedInDlt) {
    }

    private final String bootstrapServers;

    public DeadLetterService(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    /** Returns up to "limit" messages of the dead-letter topic, oldest first. */
    public List<DeadLetter> read(String dltTopic, int limit) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);   // we only look; we do not save a bookmark

        List<DeadLetter> result = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            // 1. Find the partitions of the topic.
            List<PartitionInfo> infos = consumer.partitionsFor(dltTopic, Duration.ofSeconds(5));
            if (infos == null || infos.isEmpty()) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Topic not found: " + dltTopic);
            }
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo info : infos) {
                partitions.add(new TopicPartition(dltTopic, info.partition()));
            }

            // 2. Read every partition from the beginning, without joining a consumer group.
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);

            // 3. Read until we reach the end of every partition, or the limit, or 5 seconds.
            long deadline = System.currentTimeMillis() + 5000;
            while (result.size() < limit
                    && System.currentTimeMillis() < deadline
                    && !reachedTheEnd(consumer, partitions, endOffsets)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                    if (result.size() < limit) {
                        result.add(toDeadLetter(record));
                    }
                }
            }
        }
        return result;
    }

    private boolean reachedTheEnd(KafkaConsumer<String, String> consumer,
                                  List<TopicPartition> partitions,
                                  Map<TopicPartition, Long> endOffsets) {
        for (TopicPartition partition : partitions) {
            if (consumer.position(partition) < endOffsets.get(partition)) {
                return false;
            }
        }
        return true;
    }

    private DeadLetter toDeadLetter(ConsumerRecord<String, String> record) {
        String stacktrace = text(record, "kafka_dlt-exception-stacktrace");
        String reason = lastCause(stacktrace);
        if (reason == null) {
            reason = text(record, "kafka_dlt-exception-message");
        }
        return new DeadLetter(
                text(record, "kafka_dlt-original-topic"),
                number(record, "kafka_dlt-original-partition") == null
                        ? null : number(record, "kafka_dlt-original-partition").intValue(),
                number(record, "kafka_dlt-original-offset"),
                text(record, "kafka_dlt-original-consumer-group"),
                text(record, "kafka_dlt-exception-fqcn"),
                reason,
                record.key(),
                record.value(),
                Instant.ofEpochMilli(record.timestamp()));
    }

    /** A header that holds text. */
    private String text(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    /** A header that holds a number written as raw bytes (4 bytes = int, 8 bytes = long). */
    private Long number(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null) {
            return null;
        }
        ByteBuffer bytes = ByteBuffer.wrap(header.value());
        return header.value().length == 4 ? (long) bytes.getInt() : bytes.getLong();
    }

    /** The real reason is in the last "Caused by:" line of the stack trace. */
    private String lastCause(String stacktrace) {
        if (stacktrace == null) {
            return null;
        }
        String cause = null;
        for (String line : stacktrace.split("\n")) {
            if (line.startsWith("Caused by: ")) {
                cause = line.substring("Caused by: ".length()).trim();
            }
        }
        return cause;
    }
}