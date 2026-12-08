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
import java.util.regex.Pattern;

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
    static final List<String> SHAPES = List.of(DEFAULT_SHAPE, "stateless", "stateful", "join", "fixed", "regex", "regexjoin");

    /**
     * The topics of the cluster as the topology sees them.
     */
    interface Topics {
        /** The number of partitions of the topic, or empty if it does not exist. */
        OptionalInt partitions(String topic);

        /** The names of all topics. */
        Set<String> names();

        static Topics of(Map<String, Integer> partitions) {
            return new Topics() {
                @Override
                public OptionalInt partitions(String topic) {
                    Integer count = partitions.get(topic);
                    return count == null ? OptionalInt.empty() : OptionalInt.of(count);
                }

                @Override
                public Set<String> names() {
                    return partitions.keySet();
                }
            };
        }
    }

    /**
     * A subtopology. Repartition source topics with a fixed partition count are in {@code fixedPartitions}.
     */
    record Subtopology(int id, List<String> sourceTopics, List<String> repartitionSourceTopics,
                       Map<String, Integer> fixedPartitions, List<String> repartitionSinkTopics, List<String> changelogTopics,
                       List<List<String>> copartitionGroups, List<String> sourceTopicRegexes) {
        Subtopology(int id, List<String> sourceTopics, List<String> repartitionSourceTopics, Map<String, Integer> fixedPartitions,
                    List<String> repartitionSinkTopics, List<String> changelogTopics, List<List<String>> copartitionGroups) {
            this(id, sourceTopics, repartitionSourceTopics, fixedPartitions, repartitionSinkTopics, changelogTopics, copartitionGroups, List.of());
        }

        boolean stateful() {
            return !changelogTopics.isEmpty();
        }
    }

    final String shape;
    final List<Subtopology> subtopologies;
    /** The source topics that the topology names, with their initial partition counts. */
    final Map<String, Integer> sourceTopics;
    /**
     * The topics that the simulation creates and deletes over time, with the partition counts they start with. The
     * topology reads those that match one of its regular expressions.
     */
    final Map<String, Integer> candidateTopics;

    private SimTopology(String shape, List<Subtopology> subtopologies, Map<String, Integer> sourceTopics,
                        Map<String, Integer> candidateTopics) {
        this.shape = shape;
        this.subtopologies = subtopologies;
        this.sourceTopics = sourceTopics;
        this.candidateTopics = candidateTopics;
    }

    /**
     * The topology of the shape. The default shape has one source topic with {@code numPartitions} partitions; the
     * other shapes draw the partition counts of their source topics from {@code rng}.
     */
    static SimTopology of(String shape, int numPartitions, Random rng) {
        Map<String, Integer> sources = new LinkedHashMap<>();
        Map<String, Integer> candidates = new LinkedHashMap<>();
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
            case "regex":
                // The source topics of the first subtopology are identified by a regular expression. Topics that match
                // it have different partition counts, and some topics do not match it.
                for (int i = 0; i < 4; i++) candidates.put("in-" + i, 1 + rng.nextInt(6));
                candidates.put("other-0", 1 + rng.nextInt(6));
                subtopologies.add(new Subtopology(0, List.of(), List.of(), Map.of(), List.of("app-repartition"), List.of(),
                    List.of(), List.of("in-.*")));
                subtopologies.add(new Subtopology(1, List.of(), List.of("app-repartition"), Map.of(), List.of(),
                    List.of("app-store-changelog"), List.of()));
                break;
            case "regexjoin":
                // A join of a source topic that the topology names and the topics that a regular expression
                // identifies, which must have the same number of partitions. A second subtopology reads a topic that
                // the regular expression of the first one does not match.
                sources.put("input", numPartitions);
                sources.put("input2", 1 + rng.nextInt(6));
                for (int i = 0; i < 3; i++) candidates.put("side-" + i, numPartitions);
                candidates.put("other-0", 1 + rng.nextInt(6));
                subtopologies.add(new Subtopology(0, List.of("input"), List.of(), Map.of(), List.of(),
                    List.of("app-join-changelog"), List.of(List.of("input", "side-.*")), List.of("side-.*")));
                subtopologies.add(new Subtopology(1, List.of("input2"), List.of(), Map.of(), List.of(), List.of(), List.of()));
                break;
            default:
                throw new IllegalArgumentException("Unknown topology shape " + shape);
        }
        return new SimTopology(shape, subtopologies, sources, candidates);
    }

    boolean hasRegexes() {
        return subtopologies.stream().anyMatch(s -> !s.sourceTopicRegexes().isEmpty());
    }

    /**
     * The topics that the subtopology reads from the topics that exist: the ones it names, if they exist, and the
     * existing topics that match one of its regular expressions, except the internal topics of the topology.
     */
    Set<String> sources(Subtopology s, Topics topics) {
        Set<String> result = new TreeSet<>();
        s.sourceTopics().stream().filter(t -> topics.partitions(t).isPresent()).forEach(result::add);
        result.addAll(regexMatches(s, topics));
        return result;
    }

    private Set<String> regexMatches(Subtopology s, Topics topics) {
        Set<String> internal = internalTopics();
        Set<String> result = new TreeSet<>();
        for (String regex : s.sourceTopicRegexes()) {
            Pattern pattern = Pattern.compile(regex);
            for (String topic : topics.names()) {
                if (!internal.contains(topic) && pattern.matcher(topic).matches()) result.add(topic);
            }
        }
        return result;
    }

    /** Whether the topic matches one of the regular expressions of the topology. */
    boolean isCandidateForRegex(String topic) {
        return subtopologies.stream().flatMap(s -> s.sourceTopicRegexes().stream()).anyMatch(regex -> Pattern.matches(regex, topic));
    }

    /**
     * The topics that the regular expressions of the topology resolve to, by subtopology id.
     */
    Map<Integer, Set<String>> resolvedRegexTopics(Topics topics) {
        Map<Integer, Set<String>> result = new TreeMap<>();
        for (Subtopology s : subtopologies) {
            if (!s.sourceTopicRegexes().isEmpty()) result.put(s.id(), regexMatches(s, topics));
        }
        return result;
    }

    boolean isStateful(int subtopology) {
        return subtopologies.stream().anyMatch(s -> s.id() == subtopology && s.stateful());
    }

    /**
     * The groups of co-partitioned source topics that exist: the entries of a group that are regular expressions are
     * replaced by the topics they match.
     */
    List<List<String>> copartitionGroups(Topics topics) {
        List<List<String>> groups = new ArrayList<>();
        for (Subtopology s : subtopologies) {
            for (List<String> group : s.copartitionGroups()) {
                Set<String> members = new TreeSet<>();
                for (String entry : group) {
                    if (s.sourceTopicRegexes().contains(entry)) {
                        members.addAll(regexMatches(new Subtopology(s.id(), List.of(), List.of(), Map.of(), List.of(), List.of(), List.of(),
                            List.of(entry)), topics));
                    } else {
                        members.add(entry);
                    }
                }
                groups.add(new ArrayList<>(members));
            }
        }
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
    Optional<Map<String, Integer>> internalTopicPartitions(Topics partitions) {
        for (String topic : sourceTopics.keySet()) {
            if (partitions.partitions(topic).isEmpty()) return Optional.empty();
        }
        for (Subtopology s : subtopologies) {
            for (String regex : s.sourceTopicRegexes()) {
                if (regexMatches(new Subtopology(s.id(), List.of(), List.of(), Map.of(), List.of(), List.of(), List.of(), List.of(regex)),
                    partitions).isEmpty()) {
                    return Optional.empty();
                }
            }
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

    private OptionalInt maxSourcePartitions(Subtopology s, Topics partitions, Map<String, Integer> repartition) {
        OptionalInt max = OptionalInt.empty();
        for (String topic : sources(s, partitions)) max = max(max, partitions.partitions(topic));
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
    Optional<Map<Integer, Integer>> numTasks(Topics partitions) {
        Optional<Map<String, Integer>> internal = internalTopicPartitions(partitions);
        if (internal.isEmpty()) return Optional.empty();
        for (List<String> group : copartitionGroups(partitions)) {
            if (group.stream().map(t -> partitions.partitions(t).getAsInt()).distinct().count() > 1) return Optional.empty();
        }
        for (Map.Entry<String, Integer> topic : internal.get().entrySet()) {
            OptionalInt actual = partitions.partitions(topic.getKey());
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
                    .setSourceTopics(group.stream().filter(t -> !s.sourceTopicRegexes().contains(t))
                        .map(t -> (short) s.sourceTopics().indexOf(t)).toList())
                    .setSourceTopicRegex(group.stream().filter(t -> s.sourceTopicRegexes().contains(t))
                        .map(t -> (short) s.sourceTopicRegexes().indexOf(t)).toList()));
            }
            result.add(new StreamsGroupHeartbeatRequestData.Subtopology()
                .setSubtopologyId(String.valueOf(s.id()))
                .setSourceTopics(s.sourceTopics())
                .setSourceTopicRegex(s.sourceTopicRegexes())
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
