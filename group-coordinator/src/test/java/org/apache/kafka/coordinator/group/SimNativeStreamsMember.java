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
 * loses its tasks and rejoins at epoch 0 when it is fenced, and leaves the group when it is closed.
 * <p>
 * The member sometimes reports changelog offsets as {@code TaskManager} and {@code DefaultStateUpdater} do: the offsets
 * of every task whose state its process has on disk, except the active tasks it is running, and the end offsets of the
 * tasks it restores, i.e. its standby and warm-up tasks and the active tasks it has not restored yet. The state
 * directory belongs to the process, so it is shared with the other threads of the instance and survives restarts. The
 * changelogs grow over time ({@link Env#changelogEndOffset()}); a task restores {@link #RESTORE_PER_REPORT} offsets
 * per report, and an active task runs once it restored up to the end offset.
 */
public class SimNativeStreamsMember extends SimStreamsMember {

    /**
     * What the member sends about its client: the heartbeat version, its rack id (null if none) and its client tags.
     * Version 0 is the version of clients that do not support warm-up tasks and do not report their task offsets.
     */
    record Client(short heartbeatVersion, String rackId, Map<String, String> clientTags) {
        static final Client DEFAULT = new Client((short) 2, null, Map.of());
    }

    /** The status code that only version 1 of the heartbeat supports. */
    private static final short MISSING_CLIENT_TAGS = 6;
    /** How far a restoring task catches up between two reports of its offsets. */
    static final long RESTORE_PER_REPORT = 4000;

    final String memberId;
    final int rebalanceTimeoutMs;
    final long requestTimeoutMs;
    final SimTopology topology;
    final Client client;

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
    /** The changelog offsets of the stateful tasks whose state the process of the member has on disk. */
    final Map<TaskId, Long> stateDirectory;
    /** The stateful active tasks that the member has not restored yet. */
    final Set<TaskId> restoringActive = new TreeSet<>(TASK_ORDER);
    /**
     * The hash of the resolved source topics that the member received last, or 0 if it has none. The member echoes it
     * in every heartbeat.
     */
    long resolvedSourceTopicsHash;
    /** The source topics of the subtopologies that use regular expressions with their partition counts, as last received. */
    Map<Integer, Map<String, Integer>> resolvedSourceTopics = new TreeMap<>();

    SimNativeStreamsMember(
        Env env,
        String name,
        String memberId,
        UUID processId,
        String instanceId,
        String userEndpoint,
        int rebalanceTimeoutMs,
        long requestTimeoutMs,
        SimTopology topology,
        Map<TaskId, Long> stateDirectory,
        Client client
    ) {
        super(env, name, processId, instanceId, userEndpoint);
        this.memberId = memberId;
        this.rebalanceTimeoutMs = rebalanceTimeoutMs;
        this.requestTimeoutMs = requestTimeoutMs;
        this.topology = topology;
        this.stateDirectory = stateDirectory;
        this.client = client;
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
            processId.toString().substring(0, 4) + (instanceId != null ? ", instance " + instanceId : "") +
            (client.equals(Client.DEFAULT) ? "" : ", " + client));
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
            (coordinator, node, respond) -> coordinator.streamsGroupHeartbeat(node, client.heartbeatVersion(), name, request, respond),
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
            .setRackId(client.rackId())
            .setClientTags(new TreeMap<>(client.clientTags()).entrySet().stream()
                .map(tag -> new StreamsGroupHeartbeatRequestData.KeyValue().setKey(tag.getKey()).setValue(tag.getValue()))
                .toList())
            .setActiveTasks(taskIds(ownedActive))
            .setStandbyTasks(taskIds(ownedStandby))
            .setWarmupTasks(taskIds(ownedWarmup));
        if (memberEpoch == 0) request.setTopology(topology.toRequest());
        if (client.heartbeatVersion() >= 2) request.setResolvedSourceTopicsHash(resolvedSourceTopicsHash);
        // The client reports its offsets when they change and at an interval, so a member that restores a task
        // reports at every heartbeat, and the others now and then.
        if (client.heartbeatVersion() >= 1 && (restoresTasks() || env.rng().nextInt(3) == 0)) reportOffsets(request);
        env.send(this, new Request<StreamsGroupHeartbeatResponseData>(
            ApiKeys.STREAMS_GROUP_HEARTBEAT,
            name + " StreamsGroupHeartbeat epoch " + sentEpoch + " active " + ownedActive +
                (ownedStandby.isEmpty() ? "" : " standby " + ownedStandby) + (ownedWarmup.isEmpty() ? "" : " warmup " + ownedWarmup),
            requestTimeoutMs,
            (coordinator, node, respond) -> coordinator.streamsGroupHeartbeat(node, client.heartbeatVersion(), name, request, respond),
            response -> onHeartbeatResponse(response, sentEpoch),
            () -> {
                heartbeatInFlight = false;
                markCoordinatorUnknown();
                scheduleHeartbeat(100);
            }
        ));
    }

    /**
     * Restores the stateful tasks the member restores by one step, and adds the offsets of the state directory and the
     * end offsets of the restoring tasks to the request.
     */
    private void reportOffsets(StreamsGroupHeartbeatRequestData request) {
        long end = env.changelogEndOffset();
        Set<TaskId> restoring = new TreeSet<>(TASK_ORDER);
        restoring.addAll(restoringActive);
        restoring.addAll(ownedStandby);
        restoring.addAll(ownedWarmup);
        restoring.removeIf(task -> !topology.isStateful(task.subtopology()));
        for (TaskId task : restoring) {
            stateDirectory.put(task, Math.min(end, stateDirectory.getOrDefault(task, 0L) + RESTORE_PER_REPORT));
        }
        Set<TaskId> running = new TreeSet<>(TASK_ORDER);
        for (TaskId task : ownedActive) {
            if (!topology.isStateful(task.subtopology())) continue;
            if (restoringActive.contains(task) && stateDirectory.get(task) >= end) {
                restoringActive.remove(task);
                restoring.remove(task);
            }
            if (!restoringActive.contains(task)) {
                stateDirectory.put(task, end);
                running.add(task);
            }
        }
        List<StreamsGroupHeartbeatRequestData.TaskOffset> taskOffsets = new ArrayList<>();
        List<StreamsGroupHeartbeatRequestData.TaskOffset> endOffsets = new ArrayList<>();
        Map<TaskId, Long> sorted = new TreeMap<>(TASK_ORDER);
        sorted.putAll(stateDirectory);
        sorted.forEach((task, offset) -> {
            if (running.contains(task)) return;
            taskOffsets.add(taskOffset(task, offset));
            if (restoring.contains(task)) endOffsets.add(taskOffset(task, end));
        });
        request.setTaskOffsets(taskOffsets).setTaskEndOffsets(endOffsets);
    }

    private boolean restoresTasks() {
        return !restoringActive.isEmpty() || ownedStandby.stream().anyMatch(task -> topology.isStateful(task.subtopology())) ||
            ownedWarmup.stream().anyMatch(task -> topology.isStateful(task.subtopology()));
    }

    private static StreamsGroupHeartbeatRequestData.TaskOffset taskOffset(TaskId task, long offset) {
        return new StreamsGroupHeartbeatRequestData.TaskOffset()
            .setSubtopologyId(String.valueOf(task.subtopology()))
            .setPartition(task.partition())
            .setOffset(offset);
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
                checkSupported(response);
                receiveResolvedSourceTopics(response);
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
                // The coordinator rejects a heartbeat whose owned tasks are not in the configured topology, e.g.
                // after a source topic was recreated with fewer partitions.
                boolean ownedTaskRejected = error == Errors.INVALID_REQUEST && response.errorMessage() != null &&
                    response.errorMessage().contains("is invalid. Number of tasks for this subtopology");
                env.violation(ownedTaskRejected ? "owned-task-rejected" : "native-fatal-error", name +
                    " StreamsGroupHeartbeat at epoch " + sentEpoch + " failed with " + error + ": " + response.errorMessage());
                fatal = true;
                ownedActive.clear();
                ownedStandby.clear();
                ownedWarmup.clear();
        }
    }

    /**
     * A member using version 0 of the heartbeat does not get warm-up tasks or the statuses of version 1.
     */
    private void checkSupported(StreamsGroupHeartbeatResponseData response) {
        if (client.heartbeatVersion() >= 1) return;
        if (response.warmupTasks() != null && !response.warmupTasks().isEmpty()) {
            env.violation("unsupported-warmup", name + " uses heartbeat version 0 but gets warm-up tasks " + tasks(response.warmupTasks()));
        }
        if (response.status() != null && response.status().stream().anyMatch(status -> status.statusCode() == MISSING_CLIENT_TAGS)) {
            env.violation("unsupported-status", name + " uses heartbeat version 0 but gets status MISSING_CLIENT_TAGS");
        }
    }

    /**
     * Keeps the resolved source topics of the response. The coordinator sends them when the hash that the member
     * echoed differs from the one of the group, so a response with a hash that the member does not hold must carry
     * the topics.
     */
    private void receiveResolvedSourceTopics(StreamsGroupHeartbeatResponseData response) {
        if (client.heartbeatVersion() < 2) {
            if (response.resolvedSourceTopics() != null || response.resolvedSourceTopicsHash() != 0) {
                env.violation("unsupported-resolution", name + " uses heartbeat version " + client.heartbeatVersion() +
                    " but gets resolved source topics");
            }
            return;
        }
        if (response.resolvedSourceTopics() != null) {
            Map<Integer, Map<String, Integer>> topics = new TreeMap<>();
            response.resolvedSourceTopics().forEach(subtopology -> {
                Map<String, Integer> partitions = new TreeMap<>();
                subtopology.topics().forEach(topic -> partitions.put(topic.topic(), topic.numPartitions()));
                topics.put(Integer.parseInt(subtopology.subtopologyId()), partitions);
            });
            if (!topics.equals(resolvedSourceTopics)) {
                env.trace(name + " gets resolved source topics " + topics);
                env.count("resolution-changed");
            }
            resolvedSourceTopics = topics;
            resolvedSourceTopicsHash = response.resolvedSourceTopicsHash();
        } else if (response.resolvedSourceTopicsHash() != 0 && response.resolvedSourceTopicsHash() != resolvedSourceTopicsHash) {
            env.violation("resolution-not-delivered", name + " holds the resolved source topics with hash " + resolvedSourceTopicsHash +
                " but the response has hash " + response.resolvedSourceTopicsHash() + " without the topics");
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
        restoringActive.clear();
        ownedStandby.clear();
        ownedWarmup.clear();
        targetActive = new TreeSet<>(TASK_ORDER);
        targetStandby = new TreeSet<>(TASK_ORDER);
        targetWarmup = new TreeSet<>(TASK_ORDER);
        memberEpoch = 0;
        resolvedSourceTopicsHash = 0;
        resolvedSourceTopics = new TreeMap<>();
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
            restoringActive.retainAll(targetActive);
            ownedStandby.retainAll(targetStandby);
            ownedWarmup.retainAll(targetWarmup);
            env.schedule(env.rng().nextInt(200), name + " assignment", () -> {
                if (id != reconciliationId || !isRunning()) return;
                boolean changed = !ownedActive.equals(targetActive) || !ownedStandby.equals(targetStandby) ||
                    !ownedWarmup.equals(targetWarmup);
                for (TaskId task : targetActive) {
                    if (!ownedActive.contains(task) && topology.isStateful(task.subtopology())) restoringActive.add(task);
                }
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
