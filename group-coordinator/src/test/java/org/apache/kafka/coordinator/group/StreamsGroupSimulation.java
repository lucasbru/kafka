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
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.group.SimStreamsMember.TaskId;
import org.apache.kafka.coordinator.group.streams.AssignmentRefinerImpl;
import org.apache.kafka.coordinator.group.streams.MemberState;
import org.apache.kafka.coordinator.group.streams.MemberTaskOffsets;
import org.apache.kafka.coordinator.group.streams.NoOpAssignmentRefiner;
import org.apache.kafka.coordinator.group.streams.StreamsGroup;
import org.apache.kafka.coordinator.group.streams.StreamsGroupMember;
import org.apache.kafka.coordinator.group.streams.TasksTupleWithEpochs;
import org.apache.kafka.coordinator.group.streams.topics.ConfiguredTopology;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * A deterministic simulation of a Kafka Streams application in a streams group (KIP-1071). The instances of the
 * application run threads that use the streams group protocol ({@link SimNativeStreamsMember}), and the coordinator
 * is the real shard ({@link StreamsSimCoordinator}). The simulation owns the clock, the network, the workload and
 * the faults, and checks invariants after every step.
 * <p>
 * The application runs one of a few topology shapes ({@link SimTopology}) on topics that the simulation keeps in a
 * metadata image ({@link SimMetadata}) and pushes to the coordinator on every change. The internal topics exist from
 * the start or are created when the coordinator asks for them.
 * <p>
 * The workload starts every instance and then bounces and crashes instances, while the faults lose and delay
 * requests and responses, fail appends, slow down replication, move the coordinator and change the topics: a source
 * topic is missing at the start, co-partitioned source topics start with different partition counts, partitions are
 * added to a source topic, a source topic is deleted and recreated, or an internal topic is deleted. An operator
 * repairs the topics a while after each change and during the settle phase. After the faulty phase, the simulation
 * lets the group settle and checks that it converged to the tasks that the topics give the topology.
 * <p>
 * A run is determined by its seed, which draws the {@link Params}, the workload and the faults. Scripted scenarios
 * ({@link #scripted(Params)}) start the instances and place faults themselves.
 * <p>
 * Subclasses can add members that use other protocols and override the workload and the checks through the methods
 * that are not private.
 */
public class StreamsGroupSimulation {

    static final String GROUP_ID = "app";
    static final int NUM_BROKERS = 3;

    /**
     * The parameters of a run, drawn from the seed.
     */
    public static class Params {
        String profile;
        int numPartitions;
        int numInstances;
        int numThreads;
        double staticProbability;
        boolean warmupRefiner;
        int numWarmupReplicas;
        int numStandbyReplicas;
        long acceptableRecoveryLag;

        // Clients. Each instance uses heartbeat version 0 with version0Probability, and has a rack id if rackIds is
        // set. An instance has a value for each tag key of rackAwareTags, except with missingClientTagProbability.
        double version0Probability;
        boolean rackIds;
        List<String> rackAwareTags = List.of();
        double missingClientTagProbability;
        int rebalanceTimeoutMs;
        int streamsSessionTimeoutMs;
        int streamsHeartbeatIntervalMs;
        int requestTimeoutMs;
        long chaosMs;
        long settleMs;

        // Assignment scheduling of the coordinator. Scripted scenarios run every offloaded assignor run for
        // maxAssignorDelayMs.
        boolean assignorOffload;
        int maxAssignorDelayMs;
        int assignmentIntervalMs;
        int initialRebalanceDelayMs;

        // Workload during the faulty phase.
        double bouncePerSecond;
        double crashPerSecond;
        int maxDowntimeMs;

        // Faults during the faulty phase.
        double lostRequest;
        double lostResponse;
        double slowNetwork;
        double verySlowNetwork;
        double failoverPerSecond;
        double appendFailure;
        double slowReplication;

        // Topology and topics. Topic faults are repaired after a while and at the end of the faulty phase.
        String topologyShape;
        boolean internalTopicsCreated;
        boolean missingSourceTopic;
        boolean copartitionMismatch;
        double topicChangePerSecond;

        static final List<String> PROFILES = List.of("quiet", "workload", "network", "coordinator", "topics", "chaos");

        static Params random(Random rng, Optional<String> profile, Set<String> disabled) {
            Params p = new Params();
            p.draw(rng, profile);
            disabled.forEach(p::disable);
            return p;
        }

        /**
         * Parameters for scripted scenarios: fixed timeouts and no random faults or workload.
         */
        static Params scripted(int numPartitions) {
            Params p = new Params();
            p.setScripted(numPartitions);
            return p;
        }

        /**
         * Draws the parameters of a run from the random generator of its seed.
         */
        void draw(Random rng, Optional<String> profile) {
            this.profile = profile.orElseGet(() -> PROFILES.get(rng.nextInt(PROFILES.size())));
            numPartitions = 1 + rng.nextInt(6);
            numInstances = 1 + rng.nextInt(4);
            numThreads = 1 + rng.nextInt(2);
            staticProbability = rng.nextInt(3) == 0 ? 0.5 : 0.0;
            warmupRefiner = rng.nextBoolean();
            numWarmupReplicas = rng.nextInt(3);
            numStandbyReplicas = List.of(0, 0, 1, 2).get(rng.nextInt(4));
            acceptableRecoveryLag = List.of(0L, 100L, 1000L, 10_000L).get(rng.nextInt(4));
            version0Probability = rng.nextBoolean() ? 0 : 0.2 + rng.nextDouble() * 0.4;
            rackIds = rng.nextBoolean();
            rackAwareTags = List.of(List.<String>of(), List.of("zone"), List.of("zone", "host")).get(rng.nextInt(3));
            missingClientTagProbability = rng.nextInt(4) == 0 ? 0.2 : 0;
            rebalanceTimeoutMs = 10_000 + rng.nextInt(3) * 5000;
            streamsSessionTimeoutMs = 6000 + rng.nextInt(5) * 1000;
            streamsHeartbeatIntervalMs = 500 + rng.nextInt(3) * 500;
            requestTimeoutMs = 5000;
            chaosMs = 60_000 + rng.nextInt(90_000);
            settleMs = 60_000;
            assignorOffload = rng.nextInt(4) != 0;
            maxAssignorDelayMs = rng.nextBoolean() ? 50 : 3000;
            assignmentIntervalMs = List.of(0, 100, 1000, 3000).get(rng.nextInt(4));
            initialRebalanceDelayMs = List.of(0, 500, 3000).get(rng.nextInt(3));
            List<String> shapes = Optional.ofNullable(System.getProperty("streams.sim.shapes")).filter(v -> !v.isEmpty())
                .map(v -> List.of(v.split(","))).orElse(SimTopology.SHAPES);
            topologyShape = shapes.get(rng.nextInt(shapes.size()));
            internalTopicsCreated = rng.nextBoolean();
            if (!this.profile.equals("quiet")) {
                missingSourceTopic = rng.nextInt(5) == 0;
                copartitionMismatch = (topologyShape.equals("join") || topologyShape.equals("regexjoin")) && rng.nextInt(3) == 0;
            }
            if (this.profile.equals("topics") || this.profile.equals("chaos")) {
                topicChangePerSecond = rng.nextDouble() * 0.05;
            }
            bouncePerSecond = 0.05 + rng.nextDouble() * 0.15;
            maxDowntimeMs = 1 + rng.nextInt(4000);
            if (!this.profile.equals("quiet")) {
                crashPerSecond = rng.nextDouble() * 0.03;
            }
            if (this.profile.equals("network") || this.profile.equals("chaos")) {
                lostRequest = rng.nextDouble() * 0.01;
                lostResponse = rng.nextDouble() * 0.01;
                slowNetwork = rng.nextDouble() * 0.1;
                verySlowNetwork = rng.nextDouble() * 0.01;
            }
            if (this.profile.equals("coordinator") || this.profile.equals("chaos")) {
                failoverPerSecond = rng.nextDouble() * 0.02;
                appendFailure = rng.nextDouble() * 0.03;
                slowReplication = rng.nextDouble() * 0.05;
            }
        }

        void setScripted(int numPartitions) {
            profile = "scripted";
            this.numPartitions = numPartitions;
            rebalanceTimeoutMs = 10_000;
            streamsSessionTimeoutMs = 6000;
            streamsHeartbeatIntervalMs = 500;
            requestTimeoutMs = 5000;
            maxAssignorDelayMs = 1;
            acceptableRecoveryLag = 100;
            topologyShape = SimTopology.DEFAULT_SHAPE;
            internalTopicsCreated = true;
        }

        /**
         * Turns off a kind of fault or workload.
         */
        void disable(String name) {
            switch (name) {
                case "crash":
                    crashPerSecond = 0;
                    break;
                case "static":
                    staticProbability = 0;
                    break;
                case "network":
                    lostRequest = 0;
                    lostResponse = 0;
                    slowNetwork = 0;
                    verySlowNetwork = 0;
                    break;
                case "failover":
                    failoverPerSecond = 0;
                    break;
                case "appendFailure":
                    appendFailure = 0;
                    break;
                case "slowReplication":
                    slowReplication = 0;
                    break;
                case "warmups":
                    warmupRefiner = false;
                    break;
                case "standbys":
                    numStandbyReplicas = 0;
                    break;
                case "offload":
                    assignorOffload = false;
                    break;
                case "assignmentInterval":
                    assignmentIntervalMs = 0;
                    break;
                case "initialDelay":
                    initialRebalanceDelayMs = 0;
                    break;
                case "version0":
                    version0Probability = 0;
                    break;
                case "racks":
                    rackIds = false;
                    rackAwareTags = List.of();
                    missingClientTagProbability = 0;
                    break;
                case "topologies":
                    topologyShape = SimTopology.DEFAULT_SHAPE;
                    break;
                case "topics":
                    internalTopicsCreated = true;
                    missingSourceTopic = false;
                    copartitionMismatch = false;
                    topicChangePerSecond = 0;
                    break;
                default:
                    throw new IllegalArgumentException("Unknown fault or workload " + name);
            }
        }

        @Override
        public String toString() {
            return "profile=" + profile + " partitions=" + numPartitions + " instances=" + numInstances + "x" + numThreads +
                " static=" + staticProbability + " refiner=" + (warmupRefiner ? "warmup" : "noop") + " warmups=" + numWarmupReplicas +
                " standbys=" + numStandbyReplicas + " lag=" + acceptableRecoveryLag + " version0=" +
                String.format("%.2f", version0Probability) + " racks=" + rackIds + " tags=" + rackAwareTags +
                (missingClientTagProbability > 0 ? " missingTags" : "") + " streamsSession=" + streamsSessionTimeoutMs + " streamsHb=" +
                streamsHeartbeatIntervalMs + " bounce=" + String.format("%.2f", bouncePerSecond) + " crash=" +
                String.format("%.3f", crashPerSecond) + " chaos=" + chaosMs + " offload=" +
                (assignorOffload ? maxAssignorDelayMs : "off") + " interval=" + assignmentIntervalMs + " initialDelay=" +
                initialRebalanceDelayMs + " topology=" + topologyShape + " internalTopics=" + (internalTopicsCreated ? "created" : "missing") +
                (missingSourceTopic ? " missingSource" : "") + (copartitionMismatch ? " copartitionMismatch" : "") +
                " topicChanges=" + String.format("%.3f", topicChangePerSecond);
        }
    }

    /**
     * The outcome of a run: the violations, the end of the trace and counters of what happened.
     */
    public record Result(long seed, Params params, List<String> violations, List<String> trace, Map<String, Integer> stats) { }

    /**
     * Creates the coordinator of a simulation.
     */
    interface CoordinatorFactory {
        StreamsSimCoordinator create(String groupId, Time time, StreamsSimCoordinator.Hooks hooks, Map<String, Object> configs,
                                     CoordinatorMetadataImage image);
    }

    /** A run stops after this many violations. */
    private static final int MAX_VIOLATIONS = 20;
    private static final int TRACE_SIZE = 4000;

    private record Event(long timeMs, long seq, String description, Runnable action) { }

    private final long seed;
    final Random rng;
    private final Random uuidRng;
    final Params params;
    final boolean scripted;
    private final MockTime time;
    private final long startMs;
    private final PriorityQueue<Event> events = new PriorityQueue<>(
        Comparator.comparingLong(Event::timeMs).thenComparingLong(Event::seq));
    private long seq;
    private boolean chaos = true;
    private boolean verbose;
    private String currentRequest = "";

    final StreamsSimCoordinator coordinator;
    final SimTopology topology;
    final SimMetadata metadata = new SimMetadata();
    private final Set<String> pendingTopicCreations = new HashSet<>();
    private final Optional<String> initiallyMissingTopic;
    final List<Instance> instances = new ArrayList<>();
    final List<SimStreamsMember> members = new ArrayList<>();
    private final Map<SimStreamsMember, Connection> connections = new HashMap<>();
    private final Map<SimStreamsMember, List<Connection>> allConnections = new HashMap<>();
    final Env env = new Env();

    // Scripted faults.
    private final List<RequestRule> requestRules = new ArrayList<>();
    private final List<Predicate<String>> appendFailures = new ArrayList<>();
    private final Map<Integer, List<Runnable>> writeActions = new HashMap<>();
    private int writeCount;
    private final Map<String, Integer> requestCounts = new HashMap<>();

    final Set<String> failedLeaves = new HashSet<>();
    private final Set<SimStreamsMember> staleRequestMembers = new HashSet<>();
    /** The end of the effects of the latest fault, see {@link #fault}. */
    private long faultEffectsEndMs;
    /** Since when each task of the configured topology is held by no running member. */
    private final Map<TaskId, Long> unheldSinceMs = new TreeMap<>(SimStreamsMember.TASK_ORDER);
    /** The active tasks that the coordinator assigned to each member at the previous step, without those pending revocation. */
    private Map<String, Set<TaskId>> previousAssignedActive = Map.of();
    /** The standby and warm-up tasks that the coordinator assigned to each member at the previous step. */
    private Map<String, Set<TaskId>> previousCopies = Map.of();
    /**
     * The processes that held a caught-up standby or warm-up copy of each stateful task while the task was assigned to
     * its current active owner, as reported to the coordinator.
     */
    private final Map<TaskId, Set<String>> caughtUpProcesses = new TreeMap<>(SimStreamsMember.TASK_ORDER);
    private final Map<TaskId, String> activeOwners = new TreeMap<>(SimStreamsMember.TASK_ORDER);
    /** The assignment epochs at which the configured topology was not ready at some step. */
    private final Set<Integer> assignmentEpochsWithUnreadyTopology = new HashSet<>();
    /** The stateful tasks whose current active owner reported at some step that it restores the task. */
    private final Set<TaskId> restoredByOwner = new TreeSet<>(SimStreamsMember.TASK_ORDER);
    private final List<String> violations = new ArrayList<>();
    private final Set<String> reportedViolations = new HashSet<>();
    private final Deque<String> trace = new ArrayDeque<>();
    private final Map<String, Integer> stats = new TreeMap<>();

    /**
     * A simulation with random parameters, workload and faults drawn from the seed.
     */
    public StreamsGroupSimulation(long seed, Optional<String> profile, Set<String> disabled) {
        this(seed, new Random(seed), profile, disabled);
    }

    private StreamsGroupSimulation(long seed, Random rng, Optional<String> profile, Set<String> disabled) {
        this(seed, rng, Params.random(rng, profile, disabled), false, StreamsSimCoordinator::new);
    }

    /**
     * A simulation for a scripted scenario: the test starts the instances and runs the simulation up to the points
     * it wants to check.
     */
    static StreamsGroupSimulation scripted(Params params) {
        StreamsGroupSimulation simulation = new StreamsGroupSimulation(0, new Random(0), params, true, StreamsSimCoordinator::new);
        simulation.startScripted();
        return simulation;
    }

    StreamsGroupSimulation(long seed, Random rng, Params params, boolean scripted, CoordinatorFactory coordinatorFactory) {
        this.seed = seed;
        this.rng = rng;
        // A different sequence than the one of the member ids that the members using the streams protocol draw.
        this.uuidRng = new Random(seed ^ 0x5DEECE66DL);
        this.params = params;
        this.scripted = scripted;
        this.time = new MockTime(0, 1_000_000L, 0L);
        this.startMs = time.milliseconds();

        this.topology = SimTopology.of(params.topologyShape, params.numPartitions, rng);
        Map<String, Integer> sourcePartitions = new HashMap<>(topology.sourceTopics);
        // The topics that the regular expressions of the topology match exist initially with a probability, but at
        // least one of them, unless the source topics are missing initially. Topics that do not match exist as well.
        Set<String> initialCandidates = new TreeSet<>();
        if (topology.hasRegexes()) {
            List<String> matching = new ArrayList<>();
            for (String candidate : topology.candidateTopics.keySet()) {
                if (topology.isCandidateForRegex(candidate)) matching.add(candidate);
                else initialCandidates.add(candidate);
            }
            if (!params.missingSourceTopic) {
                matching.forEach(topic -> {
                    if (rng.nextInt(5) < 3) initialCandidates.add(topic);
                });
                if (matching.stream().noneMatch(initialCandidates::contains)) initialCandidates.add(matching.get(rng.nextInt(matching.size())));
            }
        }
        initialCandidates.forEach(topic -> sourcePartitions.put(topic, topology.candidateTopics.get(topic)));
        if (params.copartitionMismatch) {
            for (List<String> group : topology.copartitionGroups(SimTopology.Topics.of(sourcePartitions))) {
                if (group.isEmpty()) continue;
                String topic = group.get(rng.nextInt(group.size()));
                sourcePartitions.put(topic, sourcePartitions.get(topic) + 1 + rng.nextInt(3));
            }
        }
        List<String> sources = new ArrayList<>(topology.sourceTopics.keySet());
        this.initiallyMissingTopic = params.missingSourceTopic && !sources.isEmpty() ?
            Optional.of(sources.get(rng.nextInt(sources.size()))) : Optional.empty();
        for (String topic : sourcePartitions.keySet().stream().sorted().toList()) {
            if (initiallyMissingTopic.equals(Optional.of(topic))) continue;
            metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), sourcePartitions.get(topic));
        }
        if (params.internalTopicsCreated) {
            // The internal topics have the partition counts that the topology needs when all candidate topics exist.
            Map<String, Integer> all = new HashMap<>(sourcePartitions);
            topology.candidateTopics.forEach(all::putIfAbsent);
            topology.internalTopicPartitions(SimTopology.Topics.of(all)).orElseThrow().forEach((topic, partitions) ->
                metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), partitions));
        }

        Map<String, Object> configs = new HashMap<>();
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, params.assignorOffload);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, params.assignmentIntervalMs);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, params.initialRebalanceDelayMs);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_SESSION_TIMEOUT_MS_CONFIG, params.streamsSessionTimeoutMs);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG, 1000);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_HEARTBEAT_INTERVAL_MS_CONFIG, params.streamsHeartbeatIntervalMs);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_MIN_HEARTBEAT_INTERVAL_MS_CONFIG, 100);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_NUM_WARMUP_REPLICAS_CONFIG, params.numWarmupReplicas);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_NUM_STANDBY_REPLICAS_CONFIG, params.numStandbyReplicas);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_ACCEPTABLE_RECOVERY_LAG_CONFIG, params.acceptableRecoveryLag);
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_RACK_AWARE_ASSIGNMENT_TAGS_CONFIG, String.join(",", params.rackAwareTags));
        configs.put(GroupCoordinatorConfig.STREAMS_GROUP_ASSIGNMENT_REFINER_CLASS_CONFIG,
            params.warmupRefiner ? AssignmentRefinerImpl.class.getName() : NoOpAssignmentRefiner.class.getName());
        configs.put(GroupCoordinatorConfig.GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, 0);
        configs.put(GroupCoordinatorConfig.GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG, 1000);
        configs.put(GroupCoordinatorConfig.OFFSET_COMMIT_TIMEOUT_MS_CONFIG, 5000);
        this.coordinator = coordinatorFactory.create(GROUP_ID, time, new CoordinatorHooks(), configs, metadata.image());
    }

    /**
     * Turns off the random workload and faults and elects the coordinator, for a scripted scenario.
     */
    void startScripted() {
        chaos = false;
        coordinator.elect(0, 0);
    }

    public StreamsGroupSimulation verbose(boolean verbose) {
        this.verbose = verbose;
        return this;
    }

    /**
     * Sets the level of the loggers. The coordinator logs at debug level in the tests of this module, which slows
     * the simulation down by orders of magnitude.
     */
    static void setLogLevel(Level level) {
        Configurator.setRootLevel(level);
        Configurator.setLevel("org.apache.kafka", level);
    }

    /**
     * Restores the levels of the loggers from the configuration file.
     */
    static void resetLogLevel() {
        Configurator.reconfigure();
    }

    // ---------------------------------------------------------------------------------------------
    // Scheduler, trace and violations.
    // ---------------------------------------------------------------------------------------------

    void schedule(long delayMs, String description, Runnable action) {
        events.add(new Event(time.milliseconds() + Math.max(0, delayMs), seq++, description, action));
    }

    private long now() {
        return time.milliseconds() - startMs;
    }

    void trace(String line) {
        String entry = String.format("%7d %s", now(), line);
        if (verbose) System.out.println(entry);
        trace.addLast(entry);
        if (trace.size() > TRACE_SIZE) trace.removeFirst();
    }

    void count(String stat) {
        stats.merge(stat, 1, Integer::sum);
    }

    /**
     * A fault whose effects last for the given time, e.g. a lost request until the member's request times out. The
     * bound on how long a task may be held by no member counts from the end of the effects of the latest fault.
     */
    void fault(long effectsMs) {
        faultEffectsEndMs = Math.max(faultEffectsEndMs, time.milliseconds() + effectsMs);
    }

    void violation(String kind, String detail) {
        count("violation:" + kind);
        if (reportedViolations.add(kind + ":" + detail)) {
            String entry = String.format("[%d ms] %s: %s", now(), kind, detail);
            violations.add(entry);
            trace("VIOLATION " + entry);
        }
    }

    private static String stackTrace(Throwable t) {
        StringWriter writer = new StringWriter();
        t.printStackTrace(new PrintWriter(writer));
        String[] lines = writer.toString().split("\n");
        return String.join("\n", Arrays.copyOf(lines, Math.min(lines.length, 15)));
    }

    private void runEvent(Event event) {
        if (event.timeMs() > time.milliseconds()) time.sleep(event.timeMs() - time.milliseconds());
        currentRequest = event.description();
        try {
            event.action().run();
        } catch (Throwable t) {
            violation("exception", event.description() + ": " + stackTrace(t));
        }
        currentRequest = "";
        check();
    }

    /**
     * Runs the action with {@link UUID#randomUUID()} drawing from the random generator of the run, so that the ids
     * that the coordinator generates, e.g. the member ids of classic members, are reproducible: the order of the
     * member ids decides how ties are broken. The mock only applies to the calling thread.
     */
    private void withDeterministicUuids(Runnable action) {
        try (MockedStatic<UUID> uuids = Mockito.mockStatic(UUID.class, Mockito.CALLS_REAL_METHODS)) {
            uuids.when(UUID::randomUUID).thenAnswer(invocation -> new UUID(uuidRng.nextLong(), uuidRng.nextLong()));
            action.run();
        }
    }

    public Result run() {
        withDeterministicUuids(this::runToEnd);
        return new Result(seed, params, violations, new ArrayList<>(trace), stats);
    }

    private void runToEnd() {
        coordinator.elect(rng.nextInt(NUM_BROKERS), 0);
        for (int i = 0; i < params.numInstances; i++) {
            Instance instance = newInstance(i, new UUID(rng.nextLong(), rng.nextLong()), rng.nextDouble() < params.staticProbability);
            instances.add(instance);
            long delay = rng.nextInt(2000);
            schedule(delay, "start instance " + i, () -> startInitially(instance));
        }
        initiallyMissingTopic.ifPresent(topic -> schedule(1000 + rng.nextInt((int) params.chaosMs / 2), "create missing source topic",
            this::repairTopics));
        schedule(5000, "chaos tick", this::chaosTick);
        schedule(params.chaosMs, "end of chaos", this::endChaos);
        long endMs = time.milliseconds() + params.chaosMs + params.settleMs;
        while (!events.isEmpty() && violations.size() < MAX_VIOLATIONS) {
            Event event = events.poll();
            if (event.timeMs() > endMs) break;
            runEvent(event);
        }
        if (violations.size() < MAX_VIOLATIONS) checkConvergence();
    }

    boolean chaos() {
        return chaos;
    }

    // ---------------------------------------------------------------------------------------------
    // Scripted scenarios.
    // ---------------------------------------------------------------------------------------------

    /**
     * A one-shot rule for the next request of a member of the instance with the api key: the request is lost, or it
     * is processed and its response is lost, or it arrives after the delay.
     */
    private record RequestRule(int instance, ApiKeys apiKey, Predicate<Object> matches, long delayMs, boolean loseResponse) { }

    /** Adds an instance that is started by {@link #startInstance(int)}. */
    void addInstance(boolean isStatic) {
        instances.add(newInstance(instances.size(), new UUID(instances.size() + 1, 1), isStatic));
        params.numInstances = instances.size();
        params.numThreads = Math.max(params.numThreads, 1);
    }

    void startInstance(int index) {
        startInstance(instances.get(index));
    }

    /** Bounces the instance: it is closed or crashes, and starts again after the downtime. */
    void bounceInstance(int index, boolean crash, long downtimeMs) {
        bounce(instances.get(index), crash, downtimeMs);
    }

    void runUntil(long timeMs) {
        long endMs = startMs + timeMs;
        withDeterministicUuids(() -> {
            while (!events.isEmpty() && events.peek().timeMs() <= endMs) {
                runEvent(events.poll());
            }
        });
        if (time.milliseconds() < endMs) time.sleep(endMs - time.milliseconds());
    }

    void at(long timeMs, String description, Runnable action) {
        schedule(startMs + timeMs - time.milliseconds(), description, action);
    }

    void loseRequest(int instance, ApiKeys apiKey, Predicate<Object> matches) {
        requestRules.add(new RequestRule(instance, apiKey, matches, -1, false));
    }

    void delayRequest(int instance, ApiKeys apiKey, Predicate<Object> matches, long delayMs) {
        requestRules.add(new RequestRule(instance, apiKey, matches, delayMs, false));
    }

    void loseResponse(int instance, ApiKeys apiKey, Predicate<Object> matches) {
        requestRules.add(new RequestRule(instance, apiKey, matches, 0, true));
    }

    /** The append of the next write whose operation matches fails. */
    void failAppend(Predicate<String> operation) {
        appendFailures.add(operation);
    }

    /** Runs the action after the coordinator wrote the given number of batches. */
    void afterWrite(int count, Runnable action) {
        writeActions.computeIfAbsent(count, __ -> new ArrayList<>()).add(action);
    }

    int writeCount() {
        return writeCount;
    }

    /** The number of requests with the api key that the members of the instance sent. */
    int requestCount(int instance, ApiKeys apiKey) {
        return requestCounts.getOrDefault(instance + ":" + apiKey, 0);
    }

    /** The coordinator moves now; the new leader keeps the uncommitted batches or not. */
    void failover(int node, long electionDelayMs, boolean keepUncommitted) {
        if (coordinator.status() == StreamsSimCoordinator.Status.NONE) return;
        fault(0);
        coordinator.resign(candidates -> keepUncommitted ? candidates.get(candidates.size() - 1) : candidates.get(0));
        trace("coordinator resigns " + (keepUncommitted ? "keeping" : "dropping") + " the uncommitted batches; node " +
            node + " elected in " + electionDelayMs + " ms");
        schedule(electionDelayMs, "elect", () -> coordinator.elect(node, 0));
    }

    void deleteTopic(String topic) {
        updateMetadata(metadata.delete(topic), "deleted " + topic);
    }

    void createTopic(String topic, int partitions) {
        updateMetadata(metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), partitions), "created " + topic);
    }

    void checkConvergenceNow() {
        checkConvergence();
    }

    List<String> violations() {
        return violations;
    }

    List<String> trace() {
        return new ArrayList<>(trace);
    }

    Map<String, Integer> stats() {
        return stats;
    }

    StreamsSimCoordinator coordinator() {
        return coordinator;
    }

    // ---------------------------------------------------------------------------------------------
    // Instances and workload.
    // ---------------------------------------------------------------------------------------------

    /**
     * An instance of the application: a process with a fixed process id that runs its threads. A restart creates new
     * members with the same process id and, for static members, the same instance ids.
     */
    class Instance {
        final int index;
        final UUID processId;
        final boolean isStatic;
        boolean bouncing;
        int incarnation;
        final List<SimStreamsMember> threads = new ArrayList<>();
        /** The changelog offsets of the tasks whose state the instance has on disk. */
        final Map<TaskId, Long> stateDirectory = new HashMap<>();
        final SimNativeStreamsMember.Client client;

        Instance(int index, UUID processId, boolean isStatic) {
            this.index = index;
            this.processId = processId;
            this.isStatic = isStatic;
            // Clients that read topics by regular expression use version 2, as the older versions cannot receive the
            // resolved topics and clients that do not know of regular expressions cannot join such a group.
            short version = topology.hasRegexes() ? (short) 2 : (short) (rng.nextDouble() < params.version0Probability ? 0 : 1 + rng.nextInt(2));
            String rackId = params.rackIds ? "rack" + rng.nextInt(3) : null;
            Map<String, String> clientTags = new TreeMap<>();
            for (String key : params.rackAwareTags) {
                if (rng.nextDouble() >= params.missingClientTagProbability) {
                    clientTags.put(key, key.equals("host") ? "host" + index : key + rng.nextInt(2));
                }
            }
            this.client = new SimNativeStreamsMember.Client(version, rackId, clientTags);
        }

        boolean running() {
            return threads.stream().anyMatch(SimStreamsMember::isRunning);
        }
    }

    Instance newInstance(int index, UUID processId, boolean isStatic) {
        return new Instance(index, processId, isStatic);
    }

    /**
     * Starts an instance of the random workload for the first time.
     */
    void startInitially(Instance instance) {
        startInstance(instance);
    }

    /**
     * Starts a new incarnation of the instance with one member per thread.
     */
    void startInstance(Instance instance) {
        instance.incarnation++;
        instance.threads.clear();
        count("start");
        for (int t = 0; t < Math.max(1, params.numThreads); t++) {
            String instanceId = instance.isStatic ? "instance-" + instance.index + "-" + t : null;
            String endpoint = "host-" + instance.index + ":8080";
            SimStreamsMember member = newMember(instance, t, instanceId, endpoint);
            instance.threads.add(member);
            members.add(member);
            member.start();
        }
    }

    /**
     * The member of a thread of a new incarnation of the instance.
     */
    SimStreamsMember newMember(Instance instance, int thread, String instanceId, String endpoint) {
        return new SimNativeStreamsMember(env, memberName("N", instance, thread), new Uuid(rng.nextLong(), rng.nextLong()).toString(),
            instance.processId, instanceId, endpoint, params.rebalanceTimeoutMs, params.requestTimeoutMs, topology,
            instance.stateDirectory, instance.client);
    }

    static String memberName(String prefix, Instance instance, int thread) {
        return prefix + instance.index + "." + thread + "#" + instance.incarnation;
    }

    /**
     * Closes the instance, or crashes it, and starts it again after the downtime.
     */
    void bounce(Instance instance, boolean crash, long downtimeMs) {
        trace("bounce instance " + instance.index + (crash ? " (crash)" : "") + " in " + downtimeMs + " ms");
        count("bounce" + (crash ? ":crash" : ""));
        stopInstance(instance, crash);
        long delay = downtimeMs;
        if (crash && instance.isStatic) {
            // A static member cannot take over the instance id of a static member that crashed before that member's
            // session times out: the join fails with UNRELEASED_INSTANCE_ID.
            delay = Math.max(delay, params.streamsSessionTimeoutMs + 1000L);
        }
        restartAfter(instance, delay, () -> startInstance(instance));
    }

    /**
     * Closes the members of the instance, or crashes them. The instance counts as bouncing until it is restarted.
     */
    void stopInstance(Instance instance, boolean crash) {
        instance.bouncing = true;
        for (SimStreamsMember member : instance.threads) {
            if (crash) {
                member.crash();
            } else {
                member.close(leavesOnClose(member));
            }
        }
    }

    /**
     * Whether the member leaves the group when it is closed. Kafka Streams leaves the group when a thread using the
     * streams protocol shuts down.
     */
    boolean leavesOnClose(SimStreamsMember member) {
        return true;
    }

    void restartAfter(Instance instance, long delayMs, Runnable start) {
        schedule(delayMs, "restart instance " + instance.index, () -> {
            start.run();
            instance.bouncing = false;
        });
    }

    /**
     * Every second of the faulty phase, draws the workload and the faults of that second.
     */
    private void chaosTick() {
        if (!chaos) return;
        workloadTick();
        if (coordinator.status() != StreamsSimCoordinator.Status.NONE && rng.nextDouble() < params.failoverPerSecond) {
            count("fault:failover");
            fault(0);
            coordinator.resign(candidates -> candidates.get(rng.nextInt(candidates.size())));
            long electionDelay = rng.nextInt(2000);
            int node = rng.nextInt(NUM_BROKERS);
            long loadDuration = rng.nextInt(2000);
            trace("coordinator resigns; log kept up to " + coordinator.logEndOffset() + "; node " + node + " elected in " +
                electionDelay + " ms, loads in " + loadDuration + " ms");
            schedule(electionDelay, "elect", () -> coordinator.elect(node, loadDuration));
        }
        if (rng.nextDouble() < params.topicChangePerSecond) changeTopics();
        schedule(1000, "chaos tick", this::chaosTick);
    }

    /**
     * The workload of a second of the faulty phase: an instance is bounced or crashes.
     */
    void workloadTick() {
        if (rng.nextDouble() < params.bouncePerSecond) {
            List<Instance> candidates = instances.stream().filter(i -> !i.bouncing).toList();
            if (!candidates.isEmpty()) {
                Instance instance = candidates.get(rng.nextInt(candidates.size()));
                bounce(instance, rng.nextInt(4) == 0 && params.crashPerSecond > 0, rng.nextInt(params.maxDowntimeMs));
            }
        }
        if (rng.nextDouble() < params.crashPerSecond) {
            List<Instance> candidates = instances.stream().filter(i -> !i.bouncing).toList();
            if (!candidates.isEmpty()) {
                Instance instance = candidates.get(rng.nextInt(candidates.size()));
                bounce(instance, true, rng.nextInt(params.maxDowntimeMs));
            }
        }
    }

    private void endChaos() {
        chaos = false;
        trace("end of chaos");
        repairTopicsPeriodically();
        for (SimStreamsMember member : members) {
            if (member.isRunning()) trace("state " + member);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Topics.
    // ---------------------------------------------------------------------------------------------

    void updateMetadata(SimMetadata.Update update, String description) {
        count("topic:" + description.substring(0, description.indexOf(' ')));
        fault(0);
        trace("metadata: " + description + ", topics now " + metadata);
        coordinator.onMetadataUpdate(update.delta(), update.image());
    }

    /**
     * A change of the topics during the faulty phase: partitions are added to a source topic, a source topic is
     * deleted and recreated, or an internal topic is deleted. The operator repairs the topics after a while.
     */
    private void changeTopics() {
        List<String> sources = Stream.concat(topology.sourceTopics.keySet().stream(), topology.candidateTopics.keySet().stream())
            .filter(metadata::exists).toList();
        List<String> internal = topology.internalTopics().stream().filter(metadata::exists).toList();
        int kind = rng.nextInt(topology.hasRegexes() ? 5 : 3);
        if (kind == 0 && !sources.isEmpty()) {
            String topic = sources.get(rng.nextInt(sources.size()));
            int partitions = metadata.partitions(topic).getAsInt() + 1 + rng.nextInt(3);
            updateMetadata(metadata.addPartitions(topic, partitions), "added partitions to " + topic);
        } else if (kind == 1 && !sources.isEmpty()) {
            String topic = sources.get(rng.nextInt(sources.size()));
            int old = metadata.partitions(topic).getAsInt();
            int partitions = rng.nextInt(4) == 0 ? Math.max(1, old - 1 - rng.nextInt(2)) : old + rng.nextInt(3);
            updateMetadata(metadata.delete(topic), "deleted " + topic);
            schedule(500 + rng.nextInt(10_000), "recreate " + topic, () -> {
                if (!metadata.exists(topic)) {
                    updateMetadata(metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), partitions), "recreated " + topic);
                }
            });
        } else if (kind == 2 && !internal.isEmpty()) {
            String topic = internal.get(rng.nextInt(internal.size()));
            updateMetadata(metadata.delete(topic), "deleted " + topic);
        } else if (kind == 3) {
            // A topic that the application did not know of is created, which may match a regular expression.
            List<String> missing = topology.candidateTopics.keySet().stream().filter(t -> !metadata.exists(t)).toList();
            if (missing.isEmpty()) return;
            String topic = missing.get(rng.nextInt(missing.size()));
            updateMetadata(metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), topology.candidateTopics.get(topic)),
                "created " + topic);
        } else if (kind == 4) {
            // A topic is deleted for good, until the operator repairs the topics.
            List<String> existing = topology.candidateTopics.keySet().stream().filter(metadata::exists).toList();
            if (existing.isEmpty()) return;
            String topic = existing.get(rng.nextInt(existing.size()));
            updateMetadata(metadata.delete(topic), "deleted " + topic);
        } else {
            return;
        }
        schedule(1000 + rng.nextInt(20_000), "repair topics", this::repairTopics);
    }

    /**
     * The operator repairs the topics: it creates the missing source topics with their initial partition counts and,
     * if a regular expression of the topology matches no topic, a topic that it matches, adds partitions to
     * co-partitioned source topics up to the largest partition count of their group, and deletes the internal topics
     * that do not have the partition count that the topology needs, so that the coordinator asks for them again.
     */
    void repairTopics() {
        topology.sourceTopics.forEach((topic, partitions) -> {
            if (!metadata.exists(topic)) {
                updateMetadata(metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), partitions), "created " + topic);
            }
        });
        topology.subtopologies.forEach(s -> s.sourceTopicRegexes().forEach(regex -> {
            boolean matched = topology.candidateTopics.keySet().stream()
                .anyMatch(t -> metadata.exists(t) && Pattern.matches(regex, t));
            if (!matched) {
                String topic = topology.candidateTopics.keySet().stream().filter(t -> Pattern.matches(regex, t)).findFirst().orElseThrow();
                updateMetadata(metadata.create(topic, new Uuid(rng.nextLong(), rng.nextLong()), topology.candidateTopics.get(topic)),
                    "created " + topic);
            }
        }));
        for (List<String> group : topology.copartitionGroups(metadata)) {
            int max = group.stream().mapToInt(t -> metadata.partitions(t).getAsInt()).max().orElse(0);
            for (String topic : group) {
                if (metadata.partitions(topic).getAsInt() < max) {
                    updateMetadata(metadata.addPartitions(topic, max), "added partitions to " + topic);
                }
            }
        }
        topology.internalTopicPartitions(metadata).orElseThrow().forEach((topic, partitions) -> {
            if (metadata.exists(topic) && metadata.partitions(topic).getAsInt() != partitions) {
                updateMetadata(metadata.delete(topic), "deleted " + topic);
            }
        });
    }

    /**
     * After the faulty phase, the operator repairs the topics every few seconds, e.g. internal topics that the
     * coordinator asked for before the last repair and that were created with a partition count that the topology no
     * longer needs.
     */
    private void repairTopicsPeriodically() {
        repairTopics();
        schedule(5000, "repair topics", this::repairTopicsPeriodically);
    }

    /**
     * The broker creates the internal topics that the coordinator asks for, unless they exist or their creation is in
     * flight.
     */
    private void createTopics(Map<String, CreatableTopic> topics) {
        new TreeMap<>(topics).forEach((name, topic) -> {
            if (metadata.exists(name) || !pendingTopicCreations.add(name)) return;
            long delayMs = scripted ? 1 : 10 + rng.nextInt(500);
            schedule(delayMs, "create topic " + name, () -> {
                pendingTopicCreations.remove(name);
                if (!metadata.exists(name)) {
                    updateMetadata(metadata.create(name, new Uuid(rng.nextLong(), rng.nextLong()), topic.numPartitions()), "created " + name);
                }
            });
        });
    }

    // ---------------------------------------------------------------------------------------------
    // Environment of the members and network.
    // ---------------------------------------------------------------------------------------------

    final class Env implements SimStreamsMember.Env {
        @Override
        public long nowMs() {
            return time.milliseconds();
        }

        @Override
        public Random rng() {
            return rng;
        }

        @Override
        public void schedule(long delayMs, String description, Runnable action) {
            StreamsGroupSimulation.this.schedule(delayMs, description, action);
        }

        @Override
        public void trace(String line) {
            StreamsGroupSimulation.this.trace(line);
        }

        @Override
        public void violation(String kind, String detail) {
            StreamsGroupSimulation.this.violation(kind, detail);
        }

        @Override
        public int findCoordinator() {
            return coordinator.status() == StreamsSimCoordinator.Status.NONE ? -1 : coordinator.coordinatorNodeId();
        }

        @Override
        public <R> void send(SimStreamsMember member, SimStreamsMember.Request<R> request) {
            Connection connection = connections.get(member);
            if (connection == null || connection.closed) {
                connection = new Connection(member);
                connections.put(member, connection);
                allConnections.computeIfAbsent(member, __ -> new ArrayList<>()).add(connection);
            }
            connection.send(new InFlight<>(request, connection, member.coordinatorNode));
        }

        @Override
        public long changelogEndOffset() {
            return now() / 10;
        }

        @Override
        public int numPartitions() {
            return params.numPartitions;
        }

        @Override
        public void disconnect(SimStreamsMember member) {
            allConnections.getOrDefault(member, List.of()).forEach(Connection::reset);
        }

        @Override
        public void count(String stat) {
            StreamsGroupSimulation.this.count(stat);
        }
    }

    private static final class InFlight<R> {
        final SimStreamsMember.Request<R> request;
        final Connection connection;
        final int node;
        boolean done;
        boolean loseResponse;

        InFlight(SimStreamsMember.Request<R> request, Connection connection, int node) {
            this.request = request;
            this.connection = connection;
            this.node = node;
        }
    }

    private int instanceOf(SimStreamsMember member) {
        for (Instance instance : instances) {
            if (instance.threads.contains(member)) return instance.index;
        }
        return -1;
    }

    /**
     * A connection from a member to a broker. The requests arrive in order, and the broker reads the next request only
     * once it sent the response to the previous one. A request that times out closes the connection, which fails the
     * other requests in flight on it.
     */
    private final class Connection {
        final SimStreamsMember member;
        final Deque<InFlight<?>> arrived = new ArrayDeque<>();
        final List<InFlight<?>> inFlight = new ArrayList<>();
        boolean busy;
        boolean closed;
        boolean reset;
        long lastArrivalMs;
        long lastResponseMs;

        Connection(SimStreamsMember member) {
            this.member = member;
        }

        <R> void send(InFlight<R> f) {
            inFlight.add(f);
            requestCounts.merge(instanceOf(member) + ":" + f.request.apiKey(), 1, Integer::sum);
            schedule(f.request.timeoutMs(), member.name + " request timeout", () -> {
                if (f.done || closed) return;
                trace(f.request.description() + " timed out");
                close();
            });
            long delayMs = networkDelayMs();
            for (Iterator<RequestRule> it = requestRules.iterator(); it.hasNext(); ) {
                RequestRule rule = it.next();
                if (rule.instance() == instanceOf(member) && rule.apiKey() == f.request.apiKey() && rule.matches().test(f.request)) {
                    it.remove();
                    fault(Math.max(rule.delayMs(), params.requestTimeoutMs));
                    if (rule.loseResponse()) {
                        trace(f.request.description() + " will lose its response");
                        f.loseResponse = true;
                        break;
                    }
                    if (rule.delayMs() < 0) {
                        trace(f.request.description() + " is lost");
                        return;
                    }
                    trace(f.request.description() + " is delayed by " + rule.delayMs() + " ms");
                    // A delayed request does not hold back the next ones of the connection.
                    schedule(rule.delayMs(), member.name + " request arrives", () -> {
                        if (reset) {
                            trace(f.request.description() + " lost with its connection");
                            return;
                        }
                        arrived.add(f);
                        maybeProcess();
                    });
                    return;
                }
            }
            if (chaos && !scripted) {
                if (rng.nextDouble() < params.lostRequest) {
                    count("fault:lost-request");
                    fault(params.requestTimeoutMs);
                    trace(f.request.description() + " is lost");
                    return;
                }
                if (rng.nextDouble() < params.lostResponse) {
                    count("fault:lost-response");
                    fault(params.requestTimeoutMs);
                    f.loseResponse = true;
                }
            }
            long arrival = Math.max(lastArrivalMs, time.milliseconds() + delayMs);
            lastArrivalMs = arrival;
            schedule(arrival - time.milliseconds(), member.name + " request arrives", () -> {
                if (reset || closed && rng.nextBoolean()) {
                    trace(f.request.description() + " lost with its connection");
                    return;
                }
                arrived.add(f);
                maybeProcess();
            });
        }

        /**
         * The process of the member died: the requests that did not arrive yet are lost.
         */
        void reset() {
            reset = true;
            closed = true;
        }

        void close() {
            if (closed) return;
            closed = true;
            List<InFlight<?>> failed = new ArrayList<>(inFlight);
            inFlight.clear();
            for (InFlight<?> f : failed) {
                if (f.done) continue;
                f.done = true;
                if (!member.closed) f.request.onFailure().run();
            }
        }

        void maybeProcess() {
            if (busy || arrived.isEmpty()) return;
            busy = true;
            InFlight<?> f = arrived.poll();
            process(f);
        }

        private <R> void process(InFlight<R> f) {
            String previous = currentRequest;
            currentRequest = f.request.description();
            boolean abandoned = (f.done || closed) && !member.closed && f.request.apiKey() == ApiKeys.STREAMS_GROUP_HEARTBEAT;
            Set<TaskId> before = abandoned ? attributedActive(member) : Set.of();
            f.request.dispatch().run(coordinator, f.node, response -> {
                busy = false;
                long delivery = Math.max(lastResponseMs, time.milliseconds() + networkDelayMs());
                lastResponseMs = delivery;
                schedule(delivery - time.milliseconds(), member.name + " response arrives", () -> deliver(f, response));
                // The response may be completed inside a write operation of the coordinator, e.g. by the request of
                // another member, so the next request is read in a new event.
                schedule(0, member.name + " next request", this::maybeProcess);
            });
            if (abandoned && !before.equals(attributedActive(member))) {
                // The heartbeat that the member gave up on, e.g. after a request timeout, changed its assignment, but
                // the member does not get the response, so the member is not checked until it rejoins.
                staleRequestMembers.add(member);
                violation("stale-request-processed", f.request.description() + " was processed after " + member.name +
                    " gave up on it and changed its tasks from " + before + " to " + attributedActive(member));
            }
            currentRequest = previous;
        }

        private <R> void deliver(InFlight<R> f, R response) {
            if (f.done || closed) return;
            if (member.closed) {
                f.done = true;
                return;
            }
            if (f.loseResponse) {
                trace(f.request.description() + " response is lost");
                return;
            }
            f.done = true;
            inFlight.remove(f);
            f.request.onResponse().accept(response);
        }
    }

    private long networkDelayMs() {
        if (scripted) return 1;
        if (chaos) {
            if (rng.nextDouble() < params.verySlowNetwork) {
                long delayMs = params.requestTimeoutMs + rng.nextInt(10_000);
                fault(delayMs);
                return delayMs;
            }
            if (rng.nextDouble() < params.slowNetwork) {
                long delayMs = 50 + rng.nextInt(1000);
                fault(delayMs);
                return delayMs;
            }
        }
        return 1 + rng.nextInt(3);
    }

    // ---------------------------------------------------------------------------------------------
    // Coordinator hooks.
    // ---------------------------------------------------------------------------------------------

    private final class CoordinatorHooks implements StreamsSimCoordinator.Hooks {
        @Override
        public void schedule(long delayMs, String description, Runnable action) {
            StreamsGroupSimulation.this.schedule(delayMs, description, action);
        }

        @Override
        public long replicationDelayMs() {
            if (scripted) return 1;
            if (chaos && rng.nextDouble() < params.slowReplication) {
                long delayMs = 1000 + rng.nextInt(8000);
                fault(delayMs);
                return delayMs;
            }
            return 1 + rng.nextInt(10);
        }

        @Override
        public long assignorDelayMs() {
            count("assignor-offloaded");
            long delayMs = scripted ? params.maxAssignorDelayMs : rng.nextInt(params.maxAssignorDelayMs + 1);
            trace("offloaded assignor run completes in " + delayMs + " ms");
            return delayMs;
        }

        @Override
        public boolean failAppend(String operation, Object request) {
            String description = currentRequest.isEmpty() ? operation : currentRequest;
            boolean fail = false;
            if (scripted) {
                for (Iterator<Predicate<String>> it = appendFailures.iterator(); it.hasNext(); ) {
                    if (it.next().test(description)) {
                        it.remove();
                        fail = true;
                        break;
                    }
                }
            } else {
                fail = chaos && rng.nextDouble() < params.appendFailure;
                if (fail) count("fault:append-failure");
                if (fail) fault(0);
            }
            if (fail) {
                trace("coordinator append fails for " + description);
                markFailedLeave(request);
            }
            return fail;
        }

        @Override
        public void createTopics(Map<String, CreatableTopic> topics) {
            StreamsGroupSimulation.this.createTopics(topics);
        }

        @Override
        public void onInternalError(String description, Throwable error) {
            violation("coordinator-error", description + ": " + stackTrace(error));
        }

        @Override
        public void onWriteApplied(String operation) {
            writeCount++;
            List<Runnable> actions = writeActions.remove(writeCount);
            if (actions != null) actions.forEach(action -> StreamsGroupSimulation.this.schedule(0, "after write " + writeCount, action));
        }

        @Override
        public void onGroupChanged(String operation, Object request, StreamsSimCoordinator.GroupSnapshot before,
                                   StreamsSimCoordinator.GroupSnapshot after) {
            String context = operation + " (" + (currentRequest.isEmpty() ? "timer" : currentRequest) + ")";
            if (!before.type().equals(after.type())) {
                trace("group " + before.type() + " -> " + after.type() + " by " + context + ", epoch " + before.epoch() +
                    " -> " + after.epoch() + ", members " + describeMembers(before) + " -> " + describeMembers(after));
                count("conversion:" + before.type() + "->" + after.type());
                checkGroupTypeChange(request, context, before, after);
            }
            if (!before.empty() && !after.type().equals("NONE") && after.epoch() < before.epoch()) {
                violation("epoch-regression", "group epoch " + before.epoch() + " (" + before.type() + ") -> " + after.epoch() +
                    " (" + after.type() + ") by " + context);
            }
        }
    }

    /**
     * Records the member whose leave request failed to be written. Such a member stays in the group without a session
     * timeout (KAFKA-21279), so the group cannot converge while it is a member.
     */
    void markFailedLeave(Object request) {
        if (request instanceof StreamsGroupHeartbeatRequestData heartbeat && heartbeat.memberEpoch() < 0) {
            failedLeaves.add(heartbeat.memberId());
        }
    }

    String describeMembers(StreamsSimCoordinator.GroupSnapshot snapshot) {
        List<String> result = new ArrayList<>();
        snapshot.members().values().forEach(m -> result.add(nameOf(m.memberId()) + (m.classic() ? "(classic " : "(streams ") + m.epoch() + ")"));
        return result.toString();
    }

    /**
     * Checks a change of the type of the group. Without other protocols, the only change is the creation of the
     * streams group.
     */
    void checkGroupTypeChange(Object request, String context, StreamsSimCoordinator.GroupSnapshot before,
                              StreamsSimCoordinator.GroupSnapshot after) {
        if (!before.type().equals("NONE") || !after.type().equals("STREAMS")) {
            violation("unexpected-conversion", "group " + before.type() + " to " + after.type() + " by " + context);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Invariants.
    // ---------------------------------------------------------------------------------------------

    List<SimStreamsMember> running() {
        return members.stream().filter(SimStreamsMember::isRunning).toList();
    }

    static Set<TaskId> tasks(Map<String, ? extends Iterable<Integer>> bySubtopology) {
        Set<TaskId> tasks = new TreeSet<>(SimStreamsMember.TASK_ORDER);
        bySubtopology.forEach((subtopology, partitions) ->
            partitions.forEach(p -> tasks.add(SimStreamsMember.task(Integer.parseInt(subtopology), p))));
        return tasks;
    }

    static Set<TaskId> allTasks(Map<Integer, Integer> numTasks) {
        Set<TaskId> tasks = new TreeSet<>(SimStreamsMember.TASK_ORDER);
        numTasks.forEach((subtopology, n) -> {
            for (int p = 0; p < n; p++) tasks.add(SimStreamsMember.task(subtopology, p));
        });
        return tasks;
    }

    /**
     * The number of tasks of each subtopology in the configured topology of the group, if the topology is ready and
     * was configured for the metadata hash of the group. A heartbeat that fails after configuring the topology leaves
     * a configured topology for a newer metadata hash than the one of the group.
     */
    static Optional<Map<Integer, Integer>> configuredTasks(StreamsGroup group) {
        return group.configuredTopology()
            .filter(topology -> topology.isReady() && topology.metadataHash() == group.metadataHash())
            .flatMap(ConfiguredTopology::subtopologies)
            .map(subtopologies -> {
                Map<Integer, Integer> numTasks = new TreeMap<>();
                subtopologies.forEach((id, subtopology) -> numTasks.put(Integer.parseInt(id), subtopology.numberOfTasks()));
                return numTasks;
            });
    }

    static Set<TaskId> activeTasks(TasksTupleWithEpochs tuple) {
        return tasks(tuple.activeTasks());
    }

    static Set<TaskId> attributedActive(StreamsGroupMember member) {
        Set<TaskId> tasks = activeTasks(member.assignedTasks());
        tasks.addAll(activeTasks(member.tasksPendingRevocation()));
        return tasks;
    }

    /**
     * The active tasks that the streams group attributes to the member, assigned or pending revocation.
     */
    Set<TaskId> attributedActive(SimStreamsMember member) {
        return coordinator.streamsGroup()
            .map(group -> group.members().get(member.memberId()))
            .map(StreamsGroupSimulation::attributedActive)
            .orElse(Set.of());
    }

    String nameOf(String memberId) {
        for (SimStreamsMember member : members) {
            if (member.memberId().equals(memberId)) return member.name;
        }
        return SimStreamsMember.shortId(memberId);
    }

    /**
     * Checks the invariants after a step of the simulation.
     */
    private void check() {
        Optional<Group> group = coordinator.group();
        group.ifPresent(this::checkGroup);
        checkClients(group);
        checkTasksHeld(group);
    }

    /**
     * Checks the coordinator view of the group.
     */
    void checkGroup(Group group) {
        if (group instanceof StreamsGroup streamsGroup) checkStreamsGroup(streamsGroup);
    }

    /**
     * Coordinator view of a streams group: no task is assigned or pending revocation on two members, every task is
     * assigned or pending revocation on a member of a stable group, and a process does not get two roles for one task.
     */
    private void checkStreamsGroup(StreamsGroup group) {
        Map<TaskId, String> owners = new TreeMap<>(SimStreamsMember.TASK_ORDER);
        Map<String, Set<TaskId>> activeByProcess = new TreeMap<>();
        Map<String, Set<TaskId>> otherRolesByProcess = new TreeMap<>();
        for (StreamsGroupMember member : group.members().values()) {
            for (TaskId task : attributedActive(member)) {
                String previous = owners.put(task, member.memberId());
                if (previous != null) {
                    violation("coordinator-double-active", task + " is active on " + nameOf(previous) + " and " + nameOf(member.memberId()));
                }
            }
            checkStreamsGroupMember(member);
            activeByProcess.computeIfAbsent(member.processId(), __ -> new TreeSet<>(SimStreamsMember.TASK_ORDER))
                .addAll(activeTasks(member.assignedTasks()));
            Set<TaskId> others = otherRolesByProcess.computeIfAbsent(member.processId(), __ -> new TreeSet<>(SimStreamsMember.TASK_ORDER));
            others.addAll(tasks(member.assignedTasks().standbyTasks()));
            others.addAll(tasks(member.assignedTasks().warmupTasks()));
        }
        Optional<Set<TaskId>> configured = configuredTasks(group).map(StreamsGroupSimulation::allTasks);
        if (group.state() == StreamsGroup.StreamsGroupState.STABLE && configured.isPresent()) {
            for (TaskId task : configured.get()) {
                if (!owners.containsKey(task)) {
                    violation("stable-unassigned", task + " is assigned to no member of the stable group at assignment epoch " +
                        group.assignmentEpoch());
                }
            }
        }
        if (group.assignmentEpoch() == group.groupEpoch() && configured.isPresent()) {
            group.targetAssignment().forEach((memberId, target) -> {
                Set<TaskId> unknown = new TreeSet<>(SimStreamsMember.TASK_ORDER);
                unknown.addAll(tasks(target.activeTasks()));
                unknown.addAll(tasks(target.standbyTasks()));
                unknown.addAll(tasks(target.warmupTasks()));
                unknown.removeAll(configured.get());
                if (!unknown.isEmpty()) {
                    violation("target-unknown-task", "the target assignment of " + nameOf(memberId) + " at epoch " +
                        group.assignmentEpoch() + " has " + unknown + ", which the configured topology does not have");
                }
            });
        }
        checkTaskMovements(group);
        activeByProcess.forEach((process, active) -> {
            Set<TaskId> both = new TreeSet<>(SimStreamsMember.TASK_ORDER);
            both.addAll(active);
            both.retainAll(otherRolesByProcess.getOrDefault(process, Set.of()));
            if (!both.isEmpty()) {
                violation("process-double-role", "process " + process.substring(0, 4) + " has " + both + " both as active and as standby or warm-up");
            }
        });
    }

    /**
     * Whether the member reported to the coordinator that it restored the task to within the acceptable recovery lag.
     */
    private boolean reportedCaughtUp(StreamsGroup group, String memberId, TaskId task) {
        MemberTaskOffsets offsets = group.taskOffsets(memberId);
        Long offset = offsets.taskOffsets().getOrDefault(String.valueOf(task.subtopology()), Map.of()).get(task.partition());
        Long end = offsets.taskEndOffsets().getOrDefault(String.valueOf(task.subtopology()), Map.of()).get(task.partition());
        return offset != null && end != null && end - offset <= params.acceptableRecoveryLag;
    }

    /**
     * Whether the member reported to the coordinator that it restores the active task, and is not caught up yet.
     */
    private boolean reportedRestoring(StreamsGroup group, String memberId, TaskId task) {
        MemberTaskOffsets offsets = group.taskOffsets(memberId);
        return offsets.taskOffsets().getOrDefault(String.valueOf(task.subtopology()), Map.of()).containsKey(task.partition()) &&
            !reportedCaughtUp(group, memberId, task);
    }

    /**
     * With warm-up tasks, a stateful active task that its owner runs is taken away from it only for a member whose
     * process has caught up on the task's state. The coordinator starts to take a task away from its owner by moving
     * it to the owner's tasks pending revocation, for the owner in the target assignment. The documented exceptions
     * are moves within a process, a new owner that does not report its restore progress (heartbeat version 0), and
     * an owner that has not restored the task yet. A cold move towards the target assignment of an assignment epoch
     * at which the topology was not ready is the known issue cold-migration-unready-topology. Since the coordinator decides the move before the owner learns of
     * it, a caught-up copy counts, and the owner counts as restoring, if it was reported at any step since the owner
     * got the task.
     */
    private void checkTaskMovements(StreamsGroup group) {
        Map<String, Set<TaskId>> assignedActive = new HashMap<>();
        group.members().values().forEach(m -> assignedActive.put(m.memberId(), activeTasks(m.assignedTasks())));
        assignedActive.forEach((memberId, tasks) -> tasks.forEach(task -> {
            if (!memberId.equals(activeOwners.put(task, memberId))) {
                caughtUpProcesses.remove(task);
                restoredByOwner.remove(task);
            }
            if (reportedRestoring(group, memberId, task)) restoredByOwner.add(task);
        }));
        // A member reports that its copy caught up in the heartbeat in which it may lose the copy, e.g. when its
        // warm-up task becomes the active task of a member of the same process, so the copies of the previous step
        // count too.
        Map<String, Set<TaskId>> currentCopies = new HashMap<>();
        for (StreamsGroupMember member : group.members().values()) {
            Set<TaskId> copies = tasks(member.assignedTasks().standbyTasks());
            copies.addAll(tasks(member.assignedTasks().warmupTasks()));
            currentCopies.put(member.memberId(), new HashSet<>(copies));
            copies.addAll(previousCopies.getOrDefault(member.memberId(), Set.of()));
            for (TaskId task : copies) {
                if (topology.isStateful(task.subtopology()) && reportedCaughtUp(group, member.memberId(), task)) {
                    caughtUpProcesses.computeIfAbsent(task, __ -> new TreeSet<>()).add(member.processId());
                }
            }
        }
        if (!group.configuredTopology().map(ConfiguredTopology::isReady).orElse(false)) {
            assignmentEpochsWithUnreadyTopology.add(group.assignmentEpoch());
        }
        if (params.warmupRefiner && params.numWarmupReplicas > 0) {
            Map<TaskId, String> targetOwners = new TreeMap<>(SimStreamsMember.TASK_ORDER);
            group.targetAssignment().forEach((memberId, target) -> tasks(target.activeTasks()).forEach(task -> targetOwners.put(task, memberId)));
            for (StreamsGroupMember owner : group.members().values()) {
                Set<TaskId> revoking = activeTasks(owner.tasksPendingRevocation());
                revoking.retainAll(previousAssignedActive.getOrDefault(owner.memberId(), Set.of()));
                for (TaskId task : revoking) {
                    if (!topology.isStateful(task.subtopology())) continue;
                    StreamsGroupMember newOwner = Optional.ofNullable(targetOwners.get(task)).map(id -> group.members().get(id)).orElse(null);
                    if (newOwner == null || restoredByOwner.contains(task) || reportedRestoring(group, owner.memberId(), task)) continue;
                    if (newOwner.processId().equals(owner.processId())) {
                        count("migration:same-process");
                    } else if (group.heartbeatVersions().getOrDefault(newOwner.memberId(), 1) == 0) {
                        count("migration:version-0");
                    } else if (caughtUpProcesses.getOrDefault(task, Set.of()).contains(newOwner.processId())) {
                        count("migration:warm");
                    } else {
                        violation(assignmentEpochsWithUnreadyTopology.contains(group.assignmentEpoch()) ?
                            "cold-migration-unready-topology" : "cold-migration", task + " is taken away from " + nameOf(owner.memberId()) + ", which runs it, for " +
                            nameOf(newOwner.memberId()) + ", whose process did not report a caught-up copy; caught up on " +
                            caughtUpProcesses.getOrDefault(task, Set.of()) + " at group epoch " + group.groupEpoch());
                    }
                }
            }
        }
        previousAssignedActive = assignedActive;
        previousCopies = currentCopies;
    }

    /**
     * The longest time a task of the configured topology may be held by no running member after the effects of the
     * latest fault ended: a session timeout for a member that is gone, the rebalance timeout of the owner revoking it,
     * the downtime of a static member, the delays of the assignment, and a few heartbeats.
     */
    long unheldBoundMs() {
        return params.streamsSessionTimeoutMs + params.rebalanceTimeoutMs + 2L * params.requestTimeoutMs + params.maxDowntimeMs +
            params.assignmentIntervalMs + (params.assignorOffload ? params.maxAssignorDelayMs : 0) + params.initialRebalanceDelayMs +
            3L * params.streamsHeartbeatIntervalMs + 5000;
    }

    /**
     * Every task of the configured topology of the streams group is held by a running member within
     * {@link #unheldBoundMs()} after the effects of the latest fault ended. The time while the coordinator is not
     * active, the topology is not ready, no member runs, or the group has a member whose leave failed counts as a
     * fault.
     */
    private void checkTasksHeld(Optional<Group> group) {
        Optional<Set<TaskId>> configured = group.filter(g -> g instanceof StreamsGroup)
            .flatMap(g -> configuredTasks((StreamsGroup) g)).map(StreamsGroupSimulation::allTasks);
        List<SimStreamsMember> running = running();
        // A member whose leave failed to be written keeps its tasks until the end (failed-leave-ghost).
        boolean ghost = group.isPresent() && failedLeaves.stream().anyMatch(id -> hasMember(group.get(), id));
        if (coordinator.status() != StreamsSimCoordinator.Status.ACTIVE || configured.isEmpty() || running.isEmpty() || ghost) {
            fault(0);
            unheldSinceMs.clear();
            return;
        }
        Set<TaskId> held = new TreeSet<>(SimStreamsMember.TASK_ORDER);
        running.forEach(m -> held.addAll(m.ownedActive));
        unheldSinceMs.keySet().retainAll(configured.get());
        unheldSinceMs.keySet().removeAll(held);
        long nowMs = time.milliseconds();
        for (TaskId task : configured.get()) {
            if (held.contains(task)) continue;
            long sinceMs = Math.max(unheldSinceMs.computeIfAbsent(task, __ -> nowMs), faultEffectsEndMs);
            if (nowMs - sinceMs > unheldBoundMs()) {
                violation("task-unheld", task + " is held by no running member since " + (sinceMs - startMs) + " ms");
                unheldSinceMs.put(task, nowMs);
            }
        }
    }

    /**
     * Checks a member of a streams group in the coordinator view, beyond the checks of the whole group.
     */
    void checkStreamsGroupMember(StreamsGroupMember member) { }

    /**
     * A running member is in good standing if the group knows its member id: a streams group then attributes the tasks
     * the member holds to it, until the member is fenced or removed.
     */
    boolean inGoodStanding(SimStreamsMember member, Optional<Group> group) {
        if (group.isEmpty() || member.memberId().isEmpty()) return false;
        return group.get() instanceof StreamsGroup streamsGroup && streamsGroup.members().containsKey(member.memberId());
    }

    /**
     * Whether the client view of the running member is left unchecked in this step, e.g. because it holds tasks of a
     * membership that it does not know it lost.
     */
    boolean skipClientCheck(SimStreamsMember member, Optional<Group> group) {
        return false;
    }

    /**
     * Client view: no task is active on two running members in good standing, and a running member of a streams
     * group in good standing only holds active tasks that the coordinator assigns to it or is revoking from it.
     */
    private void checkClients(Optional<Group> group) {
        Map<TaskId, List<SimStreamsMember>> holders = new TreeMap<>(SimStreamsMember.TASK_ORDER);
        for (SimStreamsMember member : running()) {
            if (skipClientCheck(member, group)) continue;
            if (staleRequestMembers.contains(member)) {
                if (member.epoch() > 0) continue;
                staleRequestMembers.remove(member);
            }
            if (!inGoodStanding(member, group)) continue;
            for (TaskId task : member.ownedActive) {
                holders.computeIfAbsent(task, __ -> new ArrayList<>()).add(member);
            }
            if (group.get() instanceof StreamsGroup streamsGroup) {
                StreamsGroupMember m = streamsGroup.members().get(member.memberId());
                Set<TaskId> attributed = attributedActive(m);
                for (TaskId task : member.ownedActive) {
                    if (!attributed.contains(task)) {
                        violation("held-not-assigned", task + " held by " + member + " but the coordinator has epoch " +
                            m.memberEpoch() + "/" + m.previousMemberEpoch() + " " + m.state() + " assigned " +
                            activeTasks(m.assignedTasks()) + " pending revocation " + activeTasks(m.tasksPendingRevocation()));
                    }
                }
            }
        }
        holders.forEach((task, list) -> {
            if (list.size() > 1) violation("double-active", task + " active on " + list);
        });
    }

    /**
     * Whether the group has a member with the member id.
     */
    boolean hasMember(Group group, String memberId) {
        return group instanceof StreamsGroup streamsGroup && streamsGroup.hasMember(memberId);
    }

    /**
     * After the faulty phase and the settle time, every running member is stable at the group epoch with its
     * assignment, and every task is active on exactly one running member.
     */
    private void checkConvergence() {
        List<SimStreamsMember> running = running();
        if (running.isEmpty()) return;
        Optional<Group> groupOpt = coordinator.group();
        if (groupOpt.isEmpty()) {
            violation("convergence", "no group at the end");
            return;
        }
        Group group = groupOpt.get();
        Set<String> ghosts = new TreeSet<>();
        for (String memberId : failedLeaves) {
            if (hasMember(group, memberId)) ghosts.add(nameOf(memberId));
        }
        if (!ghosts.isEmpty()) {
            violation("failed-leave-ghost", ghosts + " left the group but the write failed, so they stay without session timeout");
            return;
        }
        Set<String> expectedMembers = new TreeSet<>();
        running.forEach(m -> expectedMembers.add(m.memberId()));
        Optional<Map<Integer, Integer>> numTasks = topology.numTasks(metadata);
        if (numTasks.isEmpty()) {
            violation("convergence", "the topology is not ready with the topics " + metadata);
            return;
        }
        Map<TaskId, List<String>> holders = new TreeMap<>(SimStreamsMember.TASK_ORDER);
        running.forEach(m -> m.ownedActive.forEach(task -> holders.computeIfAbsent(task, __ -> new ArrayList<>()).add(m.name)));
        for (TaskId task : allTasks(numTasks.get())) {
            List<String> list = holders.getOrDefault(task, List.of());
            if (list.size() != 1) violation("convergence", task + " is active on " + list);
        }
        checkGroupConvergence(group, running, expectedMembers);
    }

    /**
     * Checks that the group converged to the running members.
     */
    void checkGroupConvergence(Group group, List<SimStreamsMember> running, Set<String> expectedMembers) {
        if (group instanceof StreamsGroup streamsGroup) {
            checkStreamsGroupConvergence(streamsGroup, running, expectedMembers);
        } else {
            violation("convergence", "group of type " + group.type());
        }
    }

    void checkStreamsGroupConvergence(StreamsGroup streamsGroup, List<SimStreamsMember> running, Set<String> expectedMembers) {
        Optional<Map<Integer, Integer>> configured = configuredTasks(streamsGroup);
        Optional<Map<Integer, Integer>> needed = topology.numTasks(metadata);
        if (!configured.equals(needed)) {
            violation("convergence", "the configured topology has tasks " + configured + " but the topics " + metadata +
                " need " + needed);
        }
        Map<String, String> targets = new TreeMap<>();
        streamsGroup.targetAssignment().forEach((memberId, target) -> targets.put(nameOf(memberId), String.valueOf(target)));
        trace("target assignment at epoch " + streamsGroup.assignmentEpoch() + ": " + targets);
        Set<String> actual = new TreeSet<>(streamsGroup.members().keySet());
        if (!actual.equals(expectedMembers)) {
            violation("convergence", "members " + names(actual) + " but running members " + names(expectedMembers));
        }
        if (streamsGroup.groupEpoch() != streamsGroup.assignmentEpoch()) {
            violation("convergence", "group epoch " + streamsGroup.groupEpoch() + " but assignment epoch " + streamsGroup.assignmentEpoch());
        }
        int violationsBefore = violations.size();
        for (SimStreamsMember member : running) {
            StreamsGroupMember m = streamsGroup.members().get(member.memberId());
            if (m == null) continue;
            Set<TaskId> assigned = activeTasks(m.assignedTasks());
            boolean stable = m.state() == MemberState.STABLE && m.memberEpoch() == streamsGroup.groupEpoch() &&
                m.tasksPendingRevocation().isEmpty() && member.epoch() == m.memberEpoch() &&
                member.ownedActive.equals(assigned) && isReconciled(member, m);
            if (!stable) {
                violation("convergence", member + " but the coordinator has " + m.state() + " epoch " + m.memberEpoch() +
                    " assigned " + m.assignedTasks() + " pending revocation " + m.tasksPendingRevocation() + " target " +
                    streamsGroup.targetAssignment().get(m.memberId()) + " group epoch " + streamsGroup.groupEpoch());
            }
        }
        if (violations.size() == violationsBefore) {
            checkStandbyPlacement(streamsGroup);
            if (topology.hasRegexes()) checkResolution(streamsGroup, running);
        }
    }

    /**
     * After convergence, the group has resolved the regular expressions of the topology to the topics that exist, and
     * every member knows the IDs of the topics that the regular expressions matched.
     */
    private void checkResolution(StreamsGroup group, List<SimStreamsMember> running) {
        count("resolution-checked");
        Map<Integer, Set<Uuid>> expected = new TreeMap<>();
        Set<String> expectedMatches = new TreeSet<>();
        for (SimTopology.Subtopology s : topology.subtopologies) {
            if (s.sourceTopicRegexes().isEmpty()) continue;
            Set<Uuid> regexTopics = new HashSet<>();
            topology.sources(s, metadata).stream().filter(topic -> !s.sourceTopics().contains(topic))
                .forEach(topic -> regexTopics.add(metadata.id(topic)));
            expected.put(s.id(), regexTopics);
        }
        topology.resolvedRegexTopics(metadata).values().forEach(expectedMatches::addAll);
        Set<String> resolved = new TreeSet<>();
        group.resolvedRegularExpressions().values().forEach(r -> r.topics().stream().filter(metadata::exists).forEach(resolved::add));
        if (!resolved.containsAll(expectedMatches)) {
            violation("resolution-stale", "the group resolved the regular expressions to " + resolved + " but the topics " + metadata +
                " match " + expectedMatches);
        }
        for (SimStreamsMember member : running) {
            if (member instanceof SimNativeStreamsMember nativeMember && !nativeMember.resolvedSourceTopics.equals(expected)) {
                violation("resolution-mismatch", member + " knows the source topics " + nativeMember.resolvedSourceTopics +
                    " but the topics " + metadata + " give " + expected);
            }
        }
    }

    /**
     * After convergence, every stateful active task has {@code num.standby.replicas} standby tasks, or one on every
     * other process if there are fewer, on processes other than the one of the active task and of each other.
     */
    private void checkStandbyPlacement(StreamsGroup group) {
        Set<String> processes = new TreeSet<>();
        group.members().values().forEach(m -> processes.add(m.processId()));
        int expected = Math.min(params.numStandbyReplicas, processes.size() - 1);
        if (expected > 0) count("standby-placement-checked");
        Map<TaskId, String> activeProcess = new TreeMap<>(SimStreamsMember.TASK_ORDER);
        Map<TaskId, List<String>> standbyProcesses = new TreeMap<>(SimStreamsMember.TASK_ORDER);
        for (StreamsGroupMember m : group.members().values()) {
            activeTasks(m.assignedTasks()).forEach(task -> activeProcess.put(task, m.processId()));
            tasks(m.assignedTasks().standbyTasks()).forEach(task ->
                standbyProcesses.computeIfAbsent(task, __ -> new ArrayList<>()).add(m.processId()));
        }
        activeProcess.forEach((task, process) -> {
            if (!topology.isStateful(task.subtopology())) return;
            List<String> standbys = standbyProcesses.getOrDefault(task, List.of());
            Set<String> distinct = new TreeSet<>(standbys);
            distinct.remove(process);
            if (distinct.size() < expected || standbys.size() != new TreeSet<>(standbys).size() || standbys.contains(process)) {
                violation("standby-placement", task + " is active on process " + process.substring(0, 4) + " with standby tasks on " +
                    standbys.stream().map(p -> p.substring(0, 4)).toList() + ", but needs " + expected + " on other processes");
            }
        });
    }

    /**
     * Whether the member holds the assignment that the streams group has for it, beyond its active tasks.
     */
    boolean isReconciled(SimStreamsMember member, StreamsGroupMember m) {
        if (member instanceof SimNativeStreamsMember nativeMember) {
            return !nativeMember.reconciling &&
                nativeMember.ownedStandby.equals(tasks(m.assignedTasks().standbyTasks())) &&
                nativeMember.ownedWarmup.equals(tasks(m.assignedTasks().warmupTasks()));
        }
        return true;
    }

    Set<String> names(Set<String> memberIds) {
        Set<String> result = new TreeSet<>();
        memberIds.forEach(id -> result.add(nameOf(id)));
        return result;
    }
}
