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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.protocol.ApiKeys;

import java.util.Comparator;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * A thread of a Kafka Streams instance in the {@link StreamsGroupSimulation}, as a model of the group protocol it
 * speaks, e.g. the streams protocol ({@link SimNativeStreamsMember}). The members of one instance share a process id.
 * A member models one incarnation of a thread: a restart of the instance creates new members.
 * <p>
 * The application runs a {@link SimTopology}. The topic helpers of this class are for the default shape: subtopology 0
 * reads the input topic and writes to the repartition topic, and subtopology 1 reads the repartition topic and has a
 * state store with a changelog topic. All three topics have the same number of partitions, so task {@code s_p} reads
 * partition {@code p} of the source topic of subtopology {@code s}.
 */
public abstract class SimStreamsMember {

    static final String INPUT_TOPIC = "input";
    static final String REPARTITION_TOPIC = "app-repartition";
    static final String CHANGELOG_TOPIC = "app-store-changelog";

    /**
     * A task of the topology: the subtopology and the partition of its source topic.
     */
    record TaskId(int subtopology, int partition) {
        @Override
        public String toString() {
            return subtopology + "_" + partition;
        }
    }

    static final Comparator<TaskId> TASK_ORDER = Comparator.comparingInt(TaskId::subtopology).thenComparingInt(TaskId::partition);

    /**
     * What the simulation provides to its members.
     */
    interface Env {
        long nowMs();

        Random rng();

        void schedule(long delayMs, String description, Runnable action);

        void trace(String line);

        /** A violation found by a member, e.g. an unexpected error. */
        void violation(String kind, String detail);

        /** The result of a FindCoordinator request: the broker that leads the coordinator partition, or -1. */
        int findCoordinator();

        /**
         * Sends a request of the member to the broker it believes is the coordinator. Exactly one of the response
         * handler and the failure handler runs, unless the member is closed: the failure handler runs when the request
         * times out, which also fails the other requests of the member that are in flight on the same connection.
         */
        <R> void send(SimStreamsMember member, Request<R> request);

        /**
         * The end offset of the changelog partitions of the stateful tasks, which grows with the time since the start
         * of the simulation.
         */
        long changelogEndOffset();

        /** The number of partitions of the input topic of the default topology. */
        int numPartitions();

        /**
         * The member closed its connections, or its process died: the requests that did not reach the broker yet are
         * lost. Without this, a request of a previous incarnation of a static member that arrives late could fence the
         * next incarnation, which the group protocols allow.
         */
        void disconnect(SimStreamsMember member);

        void count(String stat);
    }

    /**
     * Dispatches a request to the coordinator of the broker {@code nodeId}.
     */
    interface Dispatch<R> {
        void run(StreamsSimCoordinator coordinator, int nodeId, Consumer<R> respond);
    }

    /**
     * A request: its api key, a description for the trace, its timeout, how the coordinator handles it, and what the
     * member does with the response or the failure.
     */
    record Request<R>(ApiKeys apiKey, String description, long timeoutMs, Dispatch<R> dispatch, Consumer<R> onResponse,
                      Runnable onFailure) { }

    final Env env;
    final String name;
    final UUID processId;
    final String instanceId;
    final String userEndpoint;
    int coordinatorNode = -1;
    boolean closed;
    /** The active tasks the member processes. */
    final Set<TaskId> ownedActive = new TreeSet<>(TASK_ORDER);

    SimStreamsMember(Env env, String name, UUID processId, String instanceId, String userEndpoint) {
        this.env = env;
        this.name = name;
        this.processId = processId;
        this.instanceId = instanceId;
        this.userEndpoint = userEndpoint;
    }

    abstract void start();

    /**
     * The thread shuts down. A member that leaves sends its leave request before it is closed.
     */
    abstract void close(boolean leave);

    /**
     * The process dies: the member sends nothing more.
     */
    void crash() {
        env.trace(name + " crashes");
        closed = true;
        ownedActive.clear();
        env.disconnect(this);
    }

    abstract String memberId();

    /**
     * The member epoch of a member using the streams protocol, or the generation of a member using the classic
     * protocol.
     */
    abstract int epoch();

    /**
     * Whether the member is done, e.g. after a fatal error.
     */
    boolean isRunning() {
        return !closed;
    }

    /**
     * Runs the action once the member knows the coordinator, after looking it up if needed.
     */
    void withCoordinator(Runnable action) {
        if (closed) return;
        if (coordinatorNode >= 0) {
            action.run();
            return;
        }
        env.schedule(1 + env.rng().nextInt(5), name + " find coordinator", () -> {
            if (closed) return;
            int node = env.findCoordinator();
            if (node < 0) {
                env.schedule(100, name + " find coordinator backoff", () -> withCoordinator(action));
            } else {
                coordinatorNode = node;
                action.run();
            }
        });
    }

    /**
     * Sends a request of a member that is closed, e.g. its leave request, looking up the coordinator first if needed.
     */
    <R> void sendWhenClosed(Request<R> request) {
        if (coordinatorNode >= 0) {
            env.send(this, request);
            return;
        }
        env.schedule(1 + env.rng().nextInt(5), name + " find coordinator", () -> {
            int node = env.findCoordinator();
            if (node >= 0) {
                coordinatorNode = node;
                env.send(this, request);
            }
        });
    }

    void markCoordinatorUnknown() {
        coordinatorNode = -1;
    }

    static TaskId task(int subtopology, int partition) {
        return new TaskId(subtopology, partition);
    }

    static TopicPartition sourcePartition(TaskId task) {
        return new TopicPartition(task.subtopology() == 0 ? INPUT_TOPIC : REPARTITION_TOPIC, task.partition());
    }

    static TaskId taskOf(TopicPartition partition) {
        return task(partition.topic().equals(INPUT_TOPIC) ? 0 : 1, partition.partition());
    }

    static Set<TaskId> allTasks(int numPartitions) {
        Set<TaskId> tasks = new TreeSet<>(TASK_ORDER);
        for (int s = 0; s < 2; s++) {
            for (int p = 0; p < numPartitions; p++) tasks.add(task(s, p));
        }
        return tasks;
    }

    /**
     * The last characters of a member id, for the trace.
     */
    static String shortId(String memberId) {
        return memberId.isEmpty() ? "-" : memberId.substring(Math.max(0, memberId.length() - 4));
    }

    @Override
    public String toString() {
        return name;
    }
}
