package cl.duoc.dsy1107.kafkaadmin.admin;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.apache.kafka.common.errors.RetriableException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

/**
 * Manages Kafka topics: list, describe, create, change settings, add partitions, delete.
 *
 * How it works: every method asks Kafka to do something through the Admin client.
 * Kafka does not answer immediately. Each call returns a "future" (a promise of a result),
 * and we wait for it with await(...) at the bottom of this class.
 */
@Service
public class TopicAdminService {

    // ---------- The shapes of the data we return as JSON ----------

    /** One line per topic, for the list. */
    public record TopicSummary(String name, int partitions, int replicas) {
    }

    /** One partition: which broker leads it, which brokers hold a copy, which copies are in sync. */
    public record PartitionDetail(int partition, int leader, List<Integer> replicas, List<Integer> isr) {
    }

    /** Everything about one topic. */
    public record TopicDetail(String name, List<PartitionDetail> partitions, Map<String, String> configs) {
    }

    private final Admin admin;

    public TopicAdminService(Admin admin) {
        this.admin = admin;
    }

    // ---------- Operations (the endpoints call these) ----------

    /** Lists all topics, sorted by name. */
    public List<TopicSummary> list() {
        // 1. Ask Kafka for the topic names (internal topics such as __consumer_offsets are left out).
        Set<String> names = await(admin.listTopics().names());

        // 2. Ask Kafka to describe all of them in a single call.
        Map<String, TopicDescription> descriptions = await(admin.describeTopics(names).allTopicNames());

        // 3. Build one summary per topic.
        List<TopicSummary> summaries = new ArrayList<>();
        for (TopicDescription description : descriptions.values()) {
            int partitions = description.partitions().size();
            // All partitions of a topic have the same number of replicas, so we read the first one.
            int replicas = description.partitions().get(0).replicas().size();
            summaries.add(new TopicSummary(description.name(), partitions, replicas));
        }
        summaries.sort(Comparator.comparing(TopicSummary::name));
        return summaries;
    }

    /** Describes one topic: its partitions (leader, replicas, ISR) and its settings. */
    public TopicDetail describe(String name) {
        // The result is a map of "topic name -> description"; we asked for one topic, so we take it out by name.
        TopicDescription description = await(admin.describeTopics(List.of(name)).allTopicNames()).get(name);

        List<PartitionDetail> partitions = new ArrayList<>();
        for (TopicPartitionInfo info : description.partitions()) {
            partitions.add(toPartitionDetail(info));
        }

        return new TopicDetail(name, partitions, readConfigs(name));
    }

    /** Creates a topic. Fails with 409 if it already exists. */
    public void create(String name, int partitions, int replicas, Map<String, String> configs) {
        NewTopic topic = new NewTopic(name, partitions, (short) replicas);
        if (configs != null) {
            topic.configs(configs);
        }
        await(admin.createTopics(List.of(topic)).all());
    }

    /** Changes settings of an existing topic, e.g. retention.ms. Settings we do not mention stay as they are. */
    public void updateConfig(String name, Map<String, String> configs) {
        // Kafka identifies "what we are configuring" with a ConfigResource: here, a topic with this name.
        ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, name);

        // One SET operation per setting we want to change.
        Collection<AlterConfigOp> operations = new ArrayList<>();
        for (Map.Entry<String, String> setting : configs.entrySet()) {
            ConfigEntry entry = new ConfigEntry(setting.getKey(), setting.getValue());
            operations.add(new AlterConfigOp(entry, AlterConfigOp.OpType.SET));
        }

        await(admin.incrementalAlterConfigs(Map.of(topic, operations)).all());
    }

    /** Sets the topic's total number of partitions. Kafka can only increase it, never reduce it. */
    public void increasePartitions(String name, int totalPartitions) {
        await(admin.createPartitions(Map.of(name, NewPartitions.increaseTo(totalPartitions))).all());
    }

    /** Deletes a topic and all its messages. */
    public void delete(String name) {
        await(admin.deleteTopics(List.of(name)).all());
    }

    // ---------- Small helpers ----------

    /** Reads the settings of a topic that differ from Kafka's defaults (sorted by name). */
    private Map<String, String> readConfigs(String topicName) {
        ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        Config config = await(admin.describeConfigs(List.of(topic)).all()).get(topic);

        Map<String, String> configs = new TreeMap<>();
        for (ConfigEntry entry : config.entries()) {
            boolean isDefault = entry.source() == ConfigEntry.ConfigSource.DEFAULT_CONFIG;
            if (!isDefault) {
                configs.put(entry.name(), entry.value());
            }
        }
        return configs;
    }

    private PartitionDetail toPartitionDetail(TopicPartitionInfo info) {
        // The leader can be missing while Kafka is electing a new one; we report -1 in that case.
        int leader = (info.leader() == null) ? -1 : info.leader().id();
        return new PartitionDetail(info.partition(), leader, brokerIds(info.replicas()), brokerIds(info.isr()));
    }

    /** Turns a list of brokers into a list of their numbers (1, 2, 3). */
    private List<Integer> brokerIds(List<Node> brokers) {
        List<Integer> ids = new ArrayList<>();
        for (Node broker : brokers) {
            ids.add(broker.id());
        }
        return ids;
    }

    // ---------- Waiting for Kafka and handling errors ----------

    /**
     * Waits until Kafka answers and returns the result.
     * If Kafka reports an error, we turn it into an HTTP error with a clear status code.
     */
    private <T> T await(KafkaFuture<T> future) {
        try {
            return future.get();
        } catch (ExecutionException e) {
            // Kafka's real error is inside the ExecutionException.
            throw toHttpError(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Interrupted while waiting for Kafka");
        }
    }

    /** Chooses the HTTP status that best describes a Kafka error. */
    private ResponseStatusException toHttpError(Throwable kafkaError) {
        if (kafkaError instanceof UnknownTopicOrPartitionException) {
            return new ResponseStatusException(HttpStatus.NOT_FOUND, "Topic not found");
        }
        if (kafkaError instanceof TopicExistsException) {
            return new ResponseStatusException(HttpStatus.CONFLICT, "The topic already exists");
        }
        // The request itself was wrong: invalid name, fewer partitions, more replicas than brokers...
        if (kafkaError instanceof InvalidRequestException
                || kafkaError instanceof InvalidPartitionsException
                || kafkaError instanceof InvalidReplicationFactorException
                || kafkaError instanceof InvalidConfigurationException
                || kafkaError instanceof InvalidTopicException) {
            return new ResponseStatusException(HttpStatus.BAD_REQUEST, kafkaError.getMessage());
        }
        // Temporary problem (timeout, broker briefly unavailable): the client can try again later.
        if (kafkaError instanceof RetriableException) {
            return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka is temporarily unavailable, try again");
        }
        // Anything else: Kafka itself had a problem.
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Kafka error: " + kafkaError.getMessage());
    }
}