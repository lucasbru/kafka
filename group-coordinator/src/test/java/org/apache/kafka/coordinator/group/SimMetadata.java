/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.coordinator.group;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * The topics of the cluster in the {@link StreamsGroupSimulation}, as a KRaft metadata image that each change replaces
 * with a new version.
 */
final class SimMetadata implements SimTopology.Topics {

    record Topic(Uuid id, int partitions) { }

    /** A change of the metadata: the delta from the previous image and the new image. */
    record Update(CoordinatorMetadataDelta delta, CoordinatorMetadataImage image) { }

    private final Map<String, Topic> topics = new TreeMap<>();
    private MetadataImage image = MetadataImage.EMPTY;
    private long version;

    @Override
    public OptionalInt partitions(String topic) {
        Topic t = topics.get(topic);
        return t == null ? OptionalInt.empty() : OptionalInt.of(t.partitions());
    }

    @Override
    public Set<String> names() {
        return Set.copyOf(topics.keySet());
    }

    Uuid id(String topic) {
        return topics.get(topic).id();
    }

    boolean exists(String topic) {
        return topics.containsKey(topic);
    }

    CoordinatorMetadataImage image() {
        return new KRaftCoordinatorMetadataImage(image);
    }

    Update create(String topic, Uuid id, int partitions) {
        if (topics.containsKey(topic)) throw new IllegalStateException("Topic " + topic + " exists");
        topics.put(topic, new Topic(id, partitions));
        return apply(delta -> {
            delta.replay(new TopicRecord().setTopicId(id).setName(topic));
            addPartitions(delta, id, 0, partitions);
        });
    }

    Update addPartitions(String topic, int partitions) {
        Topic t = topics.get(topic);
        if (partitions <= t.partitions()) throw new IllegalStateException("Topic " + topic + " has " + t.partitions() + " partitions");
        topics.put(topic, new Topic(t.id(), partitions));
        return apply(delta -> addPartitions(delta, t.id(), t.partitions(), partitions));
    }

    Update delete(String topic) {
        Topic t = topics.remove(topic);
        return apply(delta -> delta.replay(new RemoveTopicRecord().setTopicId(t.id())));
    }

    /**
     * The partitions are placed as in {@code MetadataImageBuilder}.
     */
    private static void addPartitions(MetadataDelta delta, Uuid id, int from, int to) {
        for (int i = from; i < to; i++) {
            delta.replay(new PartitionRecord()
                .setTopicId(id)
                .setPartitionId(i)
                .setReplicas(List.of(i % 4, (i + 1) % 4)));
        }
    }

    private Update apply(Consumer<MetadataDelta> change) {
        MetadataDelta delta = new MetadataDelta.Builder().setImage(image).build();
        change.accept(delta);
        image = delta.apply(new MetadataProvenance(++version, 0, 0L, true));
        return new Update(new KRaftCoordinatorMetadataDelta(delta), new KRaftCoordinatorMetadataImage(image));
    }

    @Override
    public String toString() {
        Map<String, Integer> counts = new TreeMap<>();
        topics.forEach((name, t) -> counts.put(name, t.partitions()));
        return counts.toString();
    }
}
