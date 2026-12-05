package cl.duoc.dsy1107.kafkaadmin.admin;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static cl.duoc.dsy1107.kafkaadmin.admin.KafkaCalls.await;

/**
 * Inspects consumer groups and their lag, and can rewind a group so it re-reads a topic.
 *
 * Key words:
 * - current offset: how far the group has read in a partition (its "bookmark").
 * - end offset: the position after the last message of that partition.
 * - lag = end offset - current offset: how many messages the group still has to read.
 */
@Service
public class GroupAdminService {

    /** One consumer instance that belongs to the group, with the partitions assigned to it. */
    public record MemberDetail(String clientId, String host, List<String> partitions) {
    }

    /** The reading progress of the group on one partition. */
    public record PartitionProgress(String topic, int partition, long currentOffset, long endOffset, long lag) {
    }

    public record GroupDetail(
            String groupId,
            String state,
            List<MemberDetail> members,
            List<PartitionProgress> progress,
            long totalLag) {
    }

    private final Admin admin;

    public GroupAdminService(Admin admin) {
        this.admin = admin;
    }

    /** Lists the ids of all consumer groups, sorted. */
    public List<String> list() {
        Collection<GroupListing> listings = await(admin.listGroups().all());

        List<String> ids = new ArrayList<>();
        for (GroupListing listing : listings) {
            ids.add(listing.groupId());
        }
        Collections.sort(ids);
        return ids;
    }

    /** Describes one group: its state, its consumers and its lag per partition. */
    public GroupDetail describe(String groupId) {
        ConsumerGroupDescription description = await(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);

        // Kafka answers "Dead" for a group that does not exist (or has no members and no committed offsets).
        String state = String.valueOf(description.groupState());
        if (state.equalsIgnoreCase("dead")) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Consumer group not found");
        }

        List<MemberDetail> members = new ArrayList<>();
        for (MemberDescription member : description.members()) {
            List<String> partitions = new ArrayList<>();
            for (TopicPartition tp : member.assignment().topicPartitions()) {
                partitions.add(tp.topic() + "-" + tp.partition());
            }
            Collections.sort(partitions);
            members.add(new MemberDetail(member.clientId(), member.host(), partitions));
        }

        List<PartitionProgress> progress = readProgress(groupId);
        long totalLag = 0;
        for (PartitionProgress p : progress) {
            totalLag += p.lag();
        }

        return new GroupDetail(groupId, state, members, progress, totalLag);
    }

    /**
     * Moves the group's bookmark to the start ("earliest") or the end ("latest") of a topic.
     * With "earliest" the group re-reads every message still stored in the topic (a replay).
     * Kafka only allows this while the group has no active consumers.
     */
    public GroupDetail resetOffsets(String groupId, String topic, String to) {
        OffsetSpec target;
        if (to.equalsIgnoreCase("earliest")) {
            target = OffsetSpec.earliest();
        } else if (to.equalsIgnoreCase("latest")) {
            target = OffsetSpec.latest();
        } else {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "'to' must be 'earliest' or 'latest'");
        }

        // 1. Find the partitions of the topic.
        TopicDescription description = await(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (TopicPartitionInfo info : description.partitions()) {
            request.put(new TopicPartition(topic, info.partition()), target);
        }

        // 2. Ask Kafka which offset "earliest" or "latest" is on each partition.
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> found = await(admin.listOffsets(request).all());

        // 3. Save those offsets as the group's new bookmarks.
        Map<TopicPartition, OffsetAndMetadata> newOffsets = new HashMap<>();
        for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> entry : found.entrySet()) {
            newOffsets.put(entry.getKey(), new OffsetAndMetadata(entry.getValue().offset()));
        }
        await(admin.alterConsumerGroupOffsets(groupId, newOffsets).all());

        return describe(groupId);
    }

    /** Reads the group's bookmarks and compares them with the end of each partition. */
    private List<PartitionProgress> readProgress(String groupId) {
        // Where the group is (committed offsets).
        Map<TopicPartition, OffsetAndMetadata> committed =
                await(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());

        // Where each partition ends. We ask only about the partitions the group has bookmarks for.
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (TopicPartition tp : committed.keySet()) {
            request.put(tp, OffsetSpec.latest());
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends = new HashMap<>();
        if (!request.isEmpty()) {
            ends = await(admin.listOffsets(request).all());
        }

        List<PartitionProgress> progress = new ArrayList<>();
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
            if (entry.getValue() == null) {
                continue; // this partition has no bookmark yet
            }
            TopicPartition tp = entry.getKey();
            long current = entry.getValue().offset();
            long end = ends.get(tp).offset();
            progress.add(new PartitionProgress(tp.topic(), tp.partition(), current, end, end - current));
        }
        progress.sort(Comparator.comparing(PartitionProgress::topic).thenComparingInt(PartitionProgress::partition));
        return progress;
    }
}