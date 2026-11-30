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
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

/**
 * A model of a thread of a Kafka Streams instance using the streams group protocol (KIP-1071), following
 * {@code StreamsGroupHeartbeatRequestManager} and {@code StreamsMembershipManager}: the member heartbeats with its
 * owned active, standby and warm-up tasks, reconciles to the assignment of the heartbeat responses by first revoking
 * the tasks it no longer gets and then adding the new ones, and acknowledges the reconciliation with a heartbeat. It
 * loses its tasks and rejoins at epoch 0 when it is fenced, and leaves the group when it is closed. It sometimes
 * reports the changelog offsets of its tasks, and the offsets of its standby and warm-up tasks grow at each report, so
 * that warm-up tasks catch up.
 */
public class SimNativeStreamsMember extends SimStreamsMember {

    /** The heartbeat version, which is the one that supports warm-up tasks. */
    static final short HEARTBEAT_VERSION = 1;
    static final long END_OFFSET = 1000;

    final String memberId;
    final int rebalanceTimeoutMs;
    final long requestTimeoutMs;
    final StreamsGroupHeartbeatRequestData.Topology topology;

    int memberEpoch;
    int heartbeatIntervalMs;
    boolean heartbeatInFlight;
    long heartbeatTimerId;
    boolean fatal;
    final Set<TaskId> ownedStandby = new TreeSet<>(TASK_ORDER);
    final Set<TaskId> ownedWarmup = new TreeSet<>(TASK_ORDER);
    /** The assignment of the last heartbeat response that had one, which the member reconciles towards. */
    Set<TaskId> targetActive = new TreeSet<>(TASK_ORDER);
    Set<TaskId> targetStandby = new TreeSet<>(TASK_ORDER);
    Set<TaskId> targetWarmup = new TreeSet<>(TASK_ORDER);
    long reconciliationId;
    boolean reconciling;
    /** The changelog offsets of the stateful tasks whose state the member has. */
    final Map<TaskId, Long> offsets = new HashMap<>();

    SimNativeStreamsMember(
        Env env,
        String name,
        String memberId,
        UUID processId,
        String instanceId,
        String userEndpoint,
        int rebalanceTimeoutMs,
        long requestTimeoutMs,
        StreamsGroupHeartbeatRequestData.Topology topology
    ) {
        super(env, name, processId, instanceId, userEndpoint);
        this.memberId = memberId;
        this.rebalanceTimeoutMs = rebalanceTimeoutMs;
        this.requestTimeoutMs = requestTimeoutMs;
        this.topology = topology;
    }

    /**
     * The topology of the application with the given number of partitions.
     */
    static StreamsGroupHeartbeatRequestData.Topology topology() {
        return new StreamsGroupHeartbeatRequestData.Topology()
            .setEpoch(0)
            .setSubtopologies(List.of(
                new StreamsGroupHeartbeatRequestData.Subtopology()
                    .setSubtopologyId("0")
                    .setSourceTopics(List.of(INPUT_TOPIC))
                    .setRepartitionSinkTopics(List.of(REPARTITION_TOPIC)),
                new StreamsGroupHeartbeatRequestData.Subtopology()
                    .setSubtopologyId("1")
                    .setRepartitionSourceTopics(List.of(new StreamsGroupHeartbeatRequestData.TopicInfo()
                        .setName(REPARTITION_TOPIC)))
                    .setStateChangelogTopics(List.of(new StreamsGroupHeartbeatRequestData.TopicInfo()
                        .setName(CHANGELOG_TOPIC)))
            ));
    }

    @Override
    String memberId() {
        return memberId;
    }

    @Override
    int epoch() {
        return memberEpoch;
    }

    @Override
    boolean isRunning() {
        return !closed && !fatal;
    }

    @Override
    void start() {
        env.trace(name + " starts with the streams protocol as " + shortId(memberId) + ", process " +
            processId.toString().substring(0, 4) + (instanceId != null ? ", instance " + instanceId : ""));
        scheduleHeartbeat(0);
    }

    @Override
    void close(boolean leave) {
        if (closed) return;
        closed = true;
        env.trace(name + " closes and leaves the group at epoch " + memberEpoch);
        ownedActive.clear();
        ownedStandby.clear();
        ownedWarmup.clear();
        env.disconnect(this);
        // Kafka Streams leaves the group when a thread using the streams protocol shuts down, even if its join is
        // in flight.
        if (fatal) return;
        StreamsGroupHeartbeatRequestData request = new StreamsGroupHeartbeatRequestData()
            .setGroupId(StreamsGroupSimulation.GROUP_ID)
            .setMemberId(memberId)
            .setInstanceId(instanceId)
            .setMemberEpoch(instanceId != null ?
                StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH :
                StreamsGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH);
        sendWhenClosed(new Request<StreamsGroupHeartbeatResponseData>(
            ApiKeys.STREAMS_GROUP_HEARTBEAT,
            name + " StreamsGroupHeartbeat epoch " + request.memberEpoch(),
            requestTimeoutMs,
            (coordinator, node, respond) -> coordinator.streamsGroupHeartbeat(node, HEARTBEAT_VERSION, name, request, respond),
            response -> { },
            () -> { }
        ));
    }

    private void scheduleHeartbeat(long delayMs) {
        long id = ++heartbeatTimerId;
        env.schedule(delayMs, name + " heartbeat timer", () -> {
            if (id == heartbeatTimerId) heartbeat();
        });
    }

    private void heartbeat() {
        if (!isRunning()) return;
        if (heartbeatInFlight) {
            scheduleHeartbeat(heartbeatIntervalMs);
            return;
        }
        heartbeatInFlight = true;
        withCoordinator(this::sendHeartbeat);
    }

    private static List<StreamsGroupHeartbeatRequestData.TaskIds> taskIds(Set<TaskId> tasks) {
        Map<Integer, List<Integer>> bySubtopology = new TreeMap<>();
        tasks.forEach(task -> bySubtopology.computeIfAbsent(task.subtopology(), __ -> new ArrayList<>()).add(task.partition()));
        List<StreamsGroupHeartbeatRequestData.TaskIds> result = new ArrayList<>();
        bySubtopology.forEach((subtopology, partitions) -> result.add(new StreamsGroupHeartbeatRequestData.TaskIds()
            .setSubtopologyId(String.valueOf(subtopology))
            .setPartitions(partitions)));
        return result;
    }

    private static Set<TaskId> tasks(List<StreamsGroupHeartbeatResponseData.TaskIds> taskIds) {
        Set<TaskId> tasks = new TreeSet<>(TASK_ORDER);
        taskIds.forEach(ids -> ids.partitions().forEach(p -> tasks.add(task(Integer.parseInt(ids.subtopologyId()), p))));
        return tasks;
    }

    private void sendHeartbeat() {
        if (!isRunning()) {
            heartbeatInFlight = false;
            return;
        }
        int sentEpoch = memberEpoch;
        StreamsGroupHeartbeatRequestData request = new StreamsGroupHeartbeatRequestData()
            .setGroupId(StreamsGroupSimulation.GROUP_ID)
            .setMemberId(memberId)
            .setMemberEpoch(memberEpoch)
            .setInstanceId(instanceId)
            .setRebalanceTimeoutMs(rebalanceTimeoutMs)
            .setProcessId(processId.toString())
            .setUserEndpoint(new StreamsGroupHeartbeatRequestData.Endpoint()
                .setHost(userEndpoint.substring(0, userEndpoint.indexOf(':')))
                .setPort(Integer.parseInt(userEndpoint.substring(userEndpoint.indexOf(':') + 1))))
            .setClientTags(List.of())
            .setActiveTasks(taskIds(ownedActive))
            .setStandbyTasks(taskIds(ownedStandby))
            .setWarmupTasks(taskIds(ownedWarmup));
        if (memberEpoch == 0) request.setTopology(topology);
        if (env.rng().nextInt(3) == 0) reportOffsets(request);
        env.send(this, new Request<StreamsGroupHeartbeatResponseData>(
            ApiKeys.STREAMS_GROUP_HEARTBEAT,
            name + " StreamsGroupHeartbeat epoch " + sentEpoch + " active " + ownedActive +
                (ownedStandby.isEmpty() ? "" : " standby " + ownedStandby) + (ownedWarmup.isEmpty() ? "" : " warmup " + ownedWarmup),
            requestTimeoutMs,
            (coordinator, node, respond) -> coordinator.streamsGroupHeartbeat(node, HEARTBEAT_VERSION, name, request, respond),
            response -> onHeartbeatResponse(response, sentEpoch),
            () -> {
                heartbeatInFlight = false;
                markCoordinatorUnknown();
                scheduleHeartbeat(100);
            }
        ));
    }

    /**
     * Adds the changelog offsets of the stateful tasks of the member and the end offsets of its active stateful
     * tasks. The state of standby and warm-up tasks catches up at each report.
     */
    private void reportOffsets(StreamsGroupHeartbeatRequestData request) {
        List<StreamsGroupHeartbeatRequestData.TaskOffset> taskOffsets = new ArrayList<>();
        List<StreamsGroupHeartbeatRequestData.TaskOffset> endOffsets = new ArrayList<>();
        for (TaskId task : ownedActive) {
            if (task.subtopology() == 1) offsets.put(task, END_OFFSET);
        }
        for (TaskId task : union(ownedStandby, ownedWarmup)) {
            if (task.subtopology() == 1) offsets.merge(task, 400L, (a, b) -> Math.min(END_OFFSET, a + b));
        }
        Map<TaskId, Long> sorted = new TreeMap<>(TASK_ORDER);
        sorted.putAll(offsets);
        sorted.forEach((task, offset) -> {
            taskOffsets.add(new StreamsGroupHeartbeatRequestData.TaskOffset()
                .setSubtopologyId(String.valueOf(task.subtopology()))
                .setPartition(task.partition())
                .setOffset(offset));
            if (ownedActive.contains(task)) {
                endOffsets.add(new StreamsGroupHeartbeatRequestData.TaskOffset()
                    .setSubtopologyId(String.valueOf(task.subtopology()))
                    .setPartition(task.partition())
                    .setOffset(END_OFFSET));
            }
        });
        request.setTaskOffsets(taskOffsets).setTaskEndOffsets(endOffsets);
    }

    private static Set<TaskId> union(Set<TaskId> a, Set<TaskId> b) {
        Set<TaskId> result = new TreeSet<>(TASK_ORDER);
        result.addAll(a);
        result.addAll(b);
        return result;
    }

    private void onHeartbeatResponse(StreamsGroupHeartbeatResponseData response, int sentEpoch) {
        heartbeatInFlight = false;
        if (!isRunning()) return;
        Errors error = Errors.forCode(response.errorCode());
        switch (error) {
            case NONE:
                if (sentEpoch != memberEpoch) {
                    // The member was fenced while the heartbeat was in flight.
                    scheduleHeartbeat(0);
                    return;
                }
                if (response.memberEpoch() != memberEpoch) {
                    env.trace(name + " epoch " + memberEpoch + " -> " + response.memberEpoch());
                }
                memberEpoch = response.memberEpoch();
                heartbeatIntervalMs = response.heartbeatIntervalMs();
                if (response.activeTasks() != null) {
                    Set<TaskId> active = tasks(response.activeTasks());
                    Set<TaskId> standby = tasks(response.standbyTasks());
                    Set<TaskId> warmup = tasks(response.warmupTasks());
                    boolean changed = !active.equals(targetActive) || !standby.equals(targetStandby) || !warmup.equals(targetWarmup);
                    targetActive = active;
                    targetStandby = standby;
                    targetWarmup = warmup;
                    if (changed) env.trace(name + " gets assignment at epoch " + memberEpoch + ": active " + targetActive +
                        (targetStandby.isEmpty() ? "" : " standby " + targetStandby) +
                        (targetWarmup.isEmpty() ? "" : " warmup " + targetWarmup));
                    boolean reconciled = ownedActive.equals(targetActive) && ownedStandby.equals(targetStandby) &&
                        ownedWarmup.equals(targetWarmup);
                    if (changed || (!reconciling && !reconciled)) reconcile();
                }
                scheduleHeartbeat(heartbeatIntervalMs);
                return;
            case FENCED_MEMBER_EPOCH:
            case UNKNOWN_MEMBER_ID:
                onFenced(error);
                return;
            case NOT_COORDINATOR:
            case COORDINATOR_NOT_AVAILABLE:
                markCoordinatorUnknown();
                scheduleHeartbeat(0);
                return;
            case COORDINATOR_LOAD_IN_PROGRESS:
                scheduleHeartbeat(100);
                return;
            case UNRELEASED_INSTANCE_ID:
                // The previous static member with this instance id did not leave, e.g. its process crashed. The real
                // client fails; an operator would restart the instance, which this models by retrying until the
                // session of the previous member expired.
                env.trace(name + " join failed with " + error + ", retries");
                env.count("unreleased-instance-id");
                scheduleHeartbeat(1000);
                return;
            default:
                env.violation("native-fatal-error", name + " StreamsGroupHeartbeat at epoch " + sentEpoch + " failed with " +
                    error + ": " + response.errorMessage());
                fatal = true;
                ownedActive.clear();
                ownedStandby.clear();
                ownedWarmup.clear();
        }
    }

    /**
     * StreamsMembershipManager#onFenced: the member releases its tasks and rejoins with epoch 0.
     */
    private void onFenced(Errors error) {
        env.trace(name + " fenced at epoch " + memberEpoch + " (" + error + "), loses active " + ownedActive);
        reconciliationId++;
        reconciling = false;
        ownedActive.clear();
        ownedStandby.clear();
        ownedWarmup.clear();
        targetActive = new TreeSet<>(TASK_ORDER);
        targetStandby = new TreeSet<>(TASK_ORDER);
        targetWarmup = new TreeSet<>(TASK_ORDER);
        memberEpoch = 0;
        scheduleHeartbeat(0);
    }

    /**
     * Reconciles the owned tasks with the target in two steps, each after a delay for the rebalance callbacks: the
     * member first revokes the tasks it no longer gets, then adds the new ones, then acknowledges the new assignment
     * with a heartbeat. A newer target restarts the reconciliation.
     */
    private void reconcile() {
        long id = ++reconciliationId;
        reconciling = true;
        env.schedule(env.rng().nextInt(200), name + " revocation", () -> {
            if (id != reconciliationId || !isRunning()) return;
            ownedActive.retainAll(targetActive);
            ownedStandby.retainAll(targetStandby);
            ownedWarmup.retainAll(targetWarmup);
            env.schedule(env.rng().nextInt(200), name + " assignment", () -> {
                if (id != reconciliationId || !isRunning()) return;
                boolean changed = !ownedActive.equals(targetActive) || !ownedStandby.equals(targetStandby) ||
                    !ownedWarmup.equals(targetWarmup);
                ownedActive.clear();
                ownedActive.addAll(targetActive);
                ownedStandby.clear();
                ownedStandby.addAll(targetStandby);
                ownedWarmup.clear();
                ownedWarmup.addAll(targetWarmup);
                reconciling = false;
                if (changed) scheduleHeartbeat(0);
            });
        });
    }

    @Override
    public String toString() {
        return name + "(native " + shortId(memberId) + " epoch " + memberEpoch + " active " + ownedActive +
            (ownedStandby.isEmpty() ? "" : " standby " + ownedStandby) + (ownedWarmup.isEmpty() ? "" : " warmup " + ownedWarmup) +
            (reconciling ? " reconciling" : "") + ")";
    }
}
