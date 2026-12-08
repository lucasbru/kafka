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

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Runs the streams group simulation over a range of seeds. A run fails on a violation that is not in
 * {@link #KNOWN_ISSUES}.
 * <p>
 * The following system properties change the runs. Gradle sets them from the project properties of the same name,
 * e.g. {@code -Pstreams.sim.seeds=2000}.
 * <ul>
 *   <li>{@code streams.sim.seeds} and {@code streams.sim.firstSeed}: the seeds to run.</li>
 *   <li>{@code streams.sim.threads}: the number of seeds that run in parallel.</li>
 *   <li>{@code streams.sim.profile}: quiet, workload, network, coordinator, topics or chaos. Drawn from the seed by
 *       default.</li>
 *   <li>{@code streams.sim.disable}: the kinds of faults and workload to turn off, separated by commas, e.g.
 *       {@code failover,network}. Besides faults, {@code offload}, {@code assignmentInterval} and {@code initialDelay}
 *       turn off the offloading of the assignor, the assignment interval and the initial rebalance delay,
 *       {@code topologies} runs the default topology only, {@code topics} turns off the topic faults,
 *       {@code version0} lets every member use heartbeat version 1, and {@code racks} turns off rack ids and client
 *       tags.</li>
 *   <li>{@code streams.sim.shapes}: the topology shapes to draw from, separated by commas, e.g. {@code regex,regexjoin}.
 *       All shapes by default.</li>
 *   <li>{@code streams.sim.verbose}: prints the trace of every run with a violation.</li>
 *   <li>{@code streams.sim.logLevel}: the level of the coordinator loggers, off by default.</li>
 * </ul>
 */
public class StreamsGroupSimulationTest {

    /**
     * The kinds of violations of known issues, reported without failing the run:
     * <ul>
     *   <li>{@code failed-leave-ghost}: a member whose leave request fails to be written stays in the group without
     *       a session timeout (KAFKA-21279).</li>
     *   <li>{@code stale-request-processed}: a streams group heartbeat that the member gave up on, e.g. after a request
     *       timeout, is processed later and changes the member's tasks from the owned tasks it reports.</li>
     *   <li>{@code owned-task-rejected}: after a source topic is recreated with fewer partitions, the coordinator
     *       rejects the heartbeat of a member that still owns a task of a removed partition with INVALID_REQUEST
     *       instead of revoking the task ({@link StreamsGroupScenariosTest#testSourceTopicRecreatedWithFewerPartitions}).</li>
     *   <li>{@code cold-migration-unready-topology}: a target assignment computed while the topology was ready is
     *       reconciled while it is not, and the coordinator then applies it without warm-up tasks, so stateful tasks
     *       move cold ({@link StreamsGroupScenariosTest#testTargetAssignmentForReadyTopologyAppliedWithoutWarmups}).</li>
     * </ul>
     */
    static final Set<String> KNOWN_ISSUES = Set.of("failed-leave-ghost", "stale-request-processed", "owned-task-rejected",
        "cold-migration-unready-topology");

    @BeforeAll
    public static void setUpLogging() {
        StreamsGroupSimulation.setLogLevel(Level.toLevel(property("streams.sim.logLevel").orElse("OFF")));
    }

    @AfterAll
    public static void resetLogging() {
        StreamsGroupSimulation.resetLogLevel();
    }

    @Test
    public void testSimulation() throws Exception {
        int seeds = property("streams.sim.seeds").map(Integer::parseInt).orElse(40);
        long firstSeed = property("streams.sim.firstSeed").map(Long::parseLong).orElse(1L);
        int threads = property("streams.sim.threads").map(Integer::parseInt).orElse(4);
        Optional<String> profile = property("streams.sim.profile");
        Set<String> disabled = property("streams.sim.disable").map(value -> Set.of(value.split(","))).orElse(Set.of());
        boolean verbose = Boolean.getBoolean("streams.sim.verbose");

        ExecutorService executor = Executors.newFixedThreadPool(threads);
        List<Future<StreamsGroupSimulation.Result>> futures = new ArrayList<>();
        for (long seed = firstSeed; seed < firstSeed + seeds; seed++) {
            long s = seed;
            futures.add(executor.submit(() -> new StreamsGroupSimulation(s, profile, disabled).run()));
        }
        Map<String, Integer> totals = new TreeMap<>();
        Map<String, Set<Long>> seedsByViolation = new TreeMap<>();
        List<String> failures = new ArrayList<>();
        try {
            for (Future<StreamsGroupSimulation.Result> future : futures) {
                StreamsGroupSimulation.Result result = future.get();
                result.stats().forEach((stat, count) -> totals.merge(stat, count, Integer::sum));
                result.violations().forEach(violation ->
                    seedsByViolation.computeIfAbsent(kindOf(violation), kind -> new TreeSet<>()).add(result.seed()));
                boolean unknown = result.violations().stream().anyMatch(v -> !KNOWN_ISSUES.contains(kindOf(v)));
                if (unknown || (verbose && !result.violations().isEmpty())) {
                    System.out.println(describe(result, verbose || seeds == 1));
                }
                if (unknown) failures.add("seed " + result.seed() + " (" + result.params() + ")");
            }
        } finally {
            executor.shutdownNow();
        }
        System.out.println("Totals: " + totals);
        seedsByViolation.forEach((kind, s) ->
            System.out.println(kind + ": " + s.size() + " seeds, e.g. " + s.stream().limit(20).toList()));
        assertEquals(List.of(), failures);
    }

    @Test
    public void testRunIsDeterministic() {
        for (long seed = 1; seed <= SEEDS_CHECKED_FOR_DETERMINISM; seed++) {
            StreamsGroupSimulation.Result first = new StreamsGroupSimulation(seed, Optional.of("chaos"), Set.of()).run();
            StreamsGroupSimulation.Result second = new StreamsGroupSimulation(seed, Optional.of("chaos"), Set.of()).run();
            assertEquals(first.trace(), second.trace(), "seed " + seed);
            assertEquals(first.violations(), second.violations(), "seed " + seed);
        }
    }

    private static final int SEEDS_CHECKED_FOR_DETERMINISM = 3;

    static String describe(StreamsGroupSimulation.Result result, boolean withTrace) {
        StringBuilder out = new StringBuilder();
        out.append("=== seed ").append(result.seed()).append(" (").append(result.params()).append(")\n");
        result.violations().forEach(violation -> out.append(violation).append("\n"));
        if (withTrace) {
            out.append("--- trace\n");
            result.trace().forEach(line -> out.append(line).append("\n"));
        }
        return out.toString();
    }

    static String kindOf(String violation) {
        int start = violation.indexOf(']') + 2;
        return violation.substring(start, violation.indexOf(':', start));
    }

    static Optional<String> property(String name) {
        return Optional.ofNullable(System.getProperty(name)).filter(value -> !value.isEmpty());
    }
}
