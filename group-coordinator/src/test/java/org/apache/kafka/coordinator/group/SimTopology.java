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

import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;

/**
 * The topology of the application in the {@link StreamsGroupSimulation}: its subtopologies, the source topics that
 * the application reads and the internal topics it needs, with a model of how many tasks each subtopology has for
 * the partition counts of the topics.
 * <p>
 * The model follows the rules of KIP-1071 independently of the coordinator code: a repartition topic without a fixed
 * partition count gets the largest partition count of the source topics of the subtopologies writing to it, a
 * subtopology has as many tasks as its source topic with the most partitions, and a changelog topic has as many
 * partitions as its subtopology has tasks. Repartition topics are never co-partitioned, so co-partitioning only
 * constrains source topics.
 * <p>
 * Subtopology ids are numbers, so the subtopology of a task id is the subtopology id.
 */
final class SimTopology {

    static final String DEFAULT_SHAPE = "repartition";
    static final List<String> SHAPES = List.of(DEFAULT_SHAPE, "stateless", "stateful", "join", "fixed");

    /**
     * A subtopology. Repartition source topics with a fixed partition count are in {@code fixedPartitions}.
     */
    record Subtopology(int id, List<String> sourceTopics, List<String> repartitionSourceTopics,
                       Map<String, Integer> fixedPartitions, List<String> repartitionSinkTopics, List<String> changelogTopics,
                       List<List<String>> copartitionGroups) {
        boolean stateful() {
            return !changelogTopics.isEmpty();
        }
    }

    final String shape;
    final List<Subtopology> subtopologies;
    /** The source topics with their initial partition counts. */
    final Map<String, Integer> sourceTopics;

    private SimTopology(String shape, List<Subtopology> subtopologies, Map<String, Integer> sourceTopics) {
        this.shape = shape;
        this.subtopologies = subtopologies;
        this.sourceTopics = sourceTopics;
    }

    /**
     * The topology of the shape. The default shape has one source topic with {@code numPartitions} partitions; the
     * other shapes draw the partition counts of their source topics from {@code rng}.
     */
    static SimTopology of(String shape, int numPartitions, Random rng) {
        Map<String, Integer> sources = new LinkedHashMap<>();
        List<Subtopology> subtopologies = new ArrayList<>();
        switch (shape) {
            case DEFAULT_SHAPE:
                // Subtopology 0 reads the input topic and writes to the repartition topic, and subtopology 1 reads
                // the repartition topic and has a state store.
                sources.put(SimStreamsMember.INPUT_TOPIC, numPartitions);
                subtopologies.add(new Subtopology(0, List.of(SimStreamsMember.INPUT_TOPIC), List.of(), Map.of(),
                    List.of(SimStreamsMember.REPARTITION_TOPIC), List.of(), List.of()));
                subtopologies.add(new Subtopology(1, List.of(), List.of(SimStreamsMember.REPARTITION_TOPIC), Map.of(), List.of(),
                    List.of(SimStreamsMember.CHANGELOG_TOPIC), List.of()));
                break;
            case "stateless":
                sources.put("input", numPartitions);
                subtopologies.add(new Subtopology(0, List.of("input"), List.of(), Map.of(), List.of(), List.of(), List.of()));
                break;
            case "stateful":
                // Three stateful subtopologies, two of them reading source topics with different partition counts.
                sources.put("input", numPartitions);
                sources.put("input2", 1 + rng.nextInt(6));
                subtopologies.add(new Subtopology(0, List.of("input"), List.of(), Map.of(), List.of("app-repartition"),
                    List.of("app-store0-changelog"), List.of()));
                subtopologies.add(new Subtopology(1, List.of(), List.of("app-repartition"), Map.of(), List.of(),
                    List.of("app-store1-changelog"), List.of()));
                subtopologies.add(new Subtopology(2, List.of("input2"), List.of(), Map.of(), List.of(),
                    List.of("app-store2-changelog"), List.of()));
                break;
            case "join":
                // A join of two co-partitioned source topics, followed by a stateless subtopology after a repartition,
                // and a third source topic in its own stateless subtopology.
                sources.put("input", numPartitions);
                sources.put("input2", numPartitions);
                sources.put("input3", 1 + rng.nextInt(6));
                subtopologies.add(new Subtopology(0, List.of("input", "input2"), List.of(), Map.of(), List.of("app-repartition"),
                    List.of("app-join-this-changelog", "app-join-other-changelog"), List.of(List.of("input", "input2"))));
                subtopologies.add(new Subtopology(1, List.of(), List.of("app-repartition"), Map.of(), List.of(), List.of(), List.of()));
                subtopologies.add(new Subtopology(2, List.of("input3"), List.of(), Map.of(), List.of(), List.of(), List.of()));
                break;
            case "fixed":
                // A repartition topic whose partition count the application fixes, so that the stateful subtopology
                // reading it has a different number of tasks than the one writing it.
                sources.put("input", numPartitions);
                int fixed = 1 + rng.nextInt(6);
                subtopologies.add(new Subtopology(0, List.of("input"), List.of(), Map.of(), List.of("app-repartition"), List.of(), List.of()));
                subtopologies.add(new Subtopology(1, List.of(), List.of("app-repartition"), Map.of("app-repartition", fixed), List.of(),
                    List.of("app-store-changelog"), List.of()));
                break;
            default:
                throw new IllegalArgumentException("Unknown topology shape " + shape);
        }
        return new SimTopology(shape, subtopologies, sources);
    }

    boolean isStateful(int subtopology) {
        return subtopologies.stream().anyMatch(s -> s.id() == subtopology && s.stateful());
    }

    /** The groups of co-partitioned source topics. */
    List<List<String>> copartitionGroups() {
        List<List<String>> groups = new ArrayList<>();
        subtopologies.forEach(s -> groups.addAll(s.copartitionGroups()));
        return groups;
    }

    Set<String> internalTopics() {
        Set<String> topics = new TreeSet<>();
        for (Subtopology s : subtopologies) {
            topics.addAll(s.repartitionSourceTopics());
            topics.addAll(s.changelogTopics());
        }
        return topics;
    }

    /**
     * The partition counts that the internal topics need for the partition counts of the source topics, or empty if a
     * source topic is missing.
     */
    Optional<Map<String, Integer>> internalTopicPartitions(Function<String, OptionalInt> partitions) {
        for (String topic : sourceTopics.keySet()) {
            if (partitions.apply(topic).isEmpty()) return Optional.empty();
        }
        Map<String, Integer> repartition = new TreeMap<>();
        subtopologies.forEach(s -> repartition.putAll(s.fixedPartitions()));
        boolean progress = true;
        while (progress) {
            progress = false;
            for (Subtopology s : subtopologies) {
                for (String sink : s.repartitionSinkTopics()) {
                    if (repartition.containsKey(sink)) continue;
                    OptionalInt count = maxSourcePartitions(s, partitions, repartition);
                    if (count.isPresent()) {
                        repartition.put(sink, count.getAsInt());
                        progress = true;
                    }
                }
            }
        }
        Map<String, Integer> result = new TreeMap<>(repartition);
        for (Subtopology s : subtopologies) {
            int numTasks = maxSourcePartitions(s, partitions, repartition).orElseThrow();
            s.changelogTopics().forEach(topic -> result.put(topic, numTasks));
        }
        return Optional.of(result);
    }

    private static OptionalInt maxSourcePartitions(Subtopology s, Function<String, OptionalInt> partitions, Map<String, Integer> repartition) {
        OptionalInt max = OptionalInt.empty();
        for (String topic : s.sourceTopics()) max = max(max, partitions.apply(topic));
        for (String topic : s.repartitionSourceTopics()) {
            max = max(max, repartition.containsKey(topic) ? OptionalInt.of(repartition.get(topic)) : OptionalInt.empty());
        }
        return max;
    }

    private static OptionalInt max(OptionalInt a, OptionalInt b) {
        if (a.isEmpty()) return b;
        if (b.isEmpty()) return a;
        return OptionalInt.of(Math.max(a.getAsInt(), b.getAsInt()));
    }

    /**
     * The number of tasks of each subtopology for the partition counts of the topics, or empty if the topology is not
     * ready with them: a source topic is missing, co-partitioned source topics have different partition counts, or an
     * internal topic is missing or does not have the partition count the topology needs.
     */
    Optional<Map<Integer, Integer>> numTasks(Function<String, OptionalInt> partitions) {
        Optional<Map<String, Integer>> internal = internalTopicPartitions(partitions);
        if (internal.isEmpty()) return Optional.empty();
        for (List<String> group : copartitionGroups()) {
            if (group.stream().map(t -> partitions.apply(t).getAsInt()).distinct().count() > 1) return Optional.empty();
        }
        for (Map.Entry<String, Integer> topic : internal.get().entrySet()) {
            OptionalInt actual = partitions.apply(topic.getKey());
            if (actual.isEmpty() || actual.getAsInt() != topic.getValue()) return Optional.empty();
        }
        Map<Integer, Integer> result = new TreeMap<>();
        for (Subtopology s : subtopologies) {
            result.put(s.id(), maxSourcePartitions(s, partitions, internal.get()).orElseThrow());
        }
        return Optional.of(result);
    }

    /**
     * The topology as the members send it when they join.
     */
    StreamsGroupHeartbeatRequestData.Topology toRequest() {
        List<StreamsGroupHeartbeatRequestData.Subtopology> result = new ArrayList<>();
        for (Subtopology s : subtopologies) {
            List<StreamsGroupHeartbeatRequestData.CopartitionGroup> copartitionGroups = new ArrayList<>();
            for (List<String> group : s.copartitionGroups()) {
                copartitionGroups.add(new StreamsGroupHeartbeatRequestData.CopartitionGroup()
                    .setSourceTopics(group.stream().map(t -> (short) s.sourceTopics().indexOf(t)).toList()));
            }
            result.add(new StreamsGroupHeartbeatRequestData.Subtopology()
                .setSubtopologyId(String.valueOf(s.id()))
                .setSourceTopics(s.sourceTopics())
                .setRepartitionSinkTopics(s.repartitionSinkTopics())
                .setRepartitionSourceTopics(s.repartitionSourceTopics().stream().map(t -> new StreamsGroupHeartbeatRequestData.TopicInfo()
                    .setName(t)
                    .setPartitions(s.fixedPartitions().getOrDefault(t, 0))).toList())
                .setStateChangelogTopics(s.changelogTopics().stream().map(t -> new StreamsGroupHeartbeatRequestData.TopicInfo()
                    .setName(t)).toList())
                .setCopartitionGroups(copartitionGroups));
        }
        return new StreamsGroupHeartbeatRequestData.Topology().setEpoch(0).setSubtopologies(result);
    }

    @Override
    public String toString() {
        return shape + sourceTopics;
    }
}
