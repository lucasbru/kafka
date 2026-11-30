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
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.errors.CoordinatorLoadInProgressException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.NotCoordinatorException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorExecutorImpl;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorShardScheduler;
import org.apache.kafka.coordinator.common.runtime.CoordinatorTimerImpl;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetricsShard;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfig;
import org.apache.kafka.coordinator.group.streams.StreamsGroup;
import org.apache.kafka.coordinator.group.streams.StreamsGroupHeartbeatResult;
import org.apache.kafka.coordinator.group.streams.StreamsGroupMember;
import org.apache.kafka.server.util.timer.Timer;
import org.apache.kafka.server.util.timer.TimerTask;
import org.apache.kafka.server.util.timer.TimerTaskEntry;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.common.runtime.CoordinatorOperationExceptionHelper.handleOperationException;

/**
 * The group coordinator of the {@link StreamsGroupSimulation}: a real {@link GroupCoordinatorShard} (with the real
 * {@link CoordinatorTimerImpl}) driven by a model of the coordinator runtime and of the request handling of
 * {@code KafkaApis} and {@link GroupCoordinatorService} for the streams group heartbeat. Subclasses add other
 * requests on top of {@link #write}.
 * <p>
 * The runtime model has a linger of zero, so every write operation is its own batch; operations complete when the
 * high watermark passes their batch; failed appends revert the state to the start of the batch; writes time out; and a
 * failover truncates the log to a point between the high watermark and the log end before the new leader replays it.
 * The append future of a result is completed with the operation, as {@code CoordinatorRuntime} does.
 * <p>
 * Offloaded assignor runs go through the real {@link CoordinatorExecutorImpl}, whose thread pool runs each job on the
 * simulation clock after {@link Hooks#assignorDelayMs()}. The result is written by a write operation of the leader
 * that scheduled the job, so a result that arrives after a failover fails with NOT_COORDINATOR, and the leader cancels
 * its jobs when it resigns.
 * <p>
 * The coordinator starts with the metadata image it is created with and follows {@link #onMetadataUpdate}. No topology
 * description plugin is configured.
 */
public class StreamsSimCoordinator {

    protected static final Logger LOG = LoggerFactory.getLogger(StreamsSimCoordinator.class);

    public static final TopicPartition COORDINATOR_PARTITION = new TopicPartition("__consumer_offsets", 0);

    /**
     * The type and the members of the group, as seen before and after a write operation.
     */
    public record GroupSnapshot(String type, int epoch, boolean empty, Map<String, MemberSnapshot> members) {
        static final GroupSnapshot NONE = new GroupSnapshot("NONE", -1, true, Map.of());

        long numStreamsProtocolMembers() {
            return members.values().stream().filter(m -> !m.classic()).count();
        }
    }

    /**
     * A member of the group: its instance id (null if dynamic), whether it uses the classic protocol, and its
     * generation (classic group) or member epoch (streams group).
     */
    public record MemberSnapshot(String memberId, String instanceId, boolean classic, int epoch) { }

    /**
     * Hooks into the simulation.
     */
    public interface Hooks {
        /** Runs the action on the simulation clock. */
        void schedule(long delayMs, String description, Runnable action);

        /** The time until a written batch is committed. */
        long replicationDelayMs();

        /** The time from the submission of an offloaded assignor run until the run completes. */
        default long assignorDelayMs() {
            return 0;
        }

        /** Whether the append of the batch of the operation fails. The request is null for operations of the timer. */
        boolean failAppend(String operation, Object request);

        /**
         * The broker creates the internal topics that a streams group heartbeat asks for, as {@code KafkaApis} does
         * through the auto topic creation manager.
         */
        default void createTopics(Map<String, CreatableTopic> topics) { }

        /** An error that the real coordinator would log as unexpected. */
        void onInternalError(String description, Throwable error);

        /** A write operation applied its records to the state. */
        void onWriteApplied(String operation);

        /**
         * A write operation changed the state of the group. The request is null for operations of the timer.
         */
        void onGroupChanged(String operation, Object request, GroupSnapshot before, GroupSnapshot after);
    }

    enum Status {
        ACTIVE, LOADING, NONE
    }

    private record Batch(long baseOffset, List<CoordinatorRecord> records) {
        long endOffset() {
            return baseOffset + records.size();
        }
    }

    private static final class Deferred {
        final Consumer<Throwable> completion;
        boolean done;

        Deferred(Consumer<Throwable> completion) {
            this.completion = completion;
        }

        void complete(Throwable error) {
            if (done) return;
            done = true;
            completion.accept(error);
        }
    }

    /**
     * The coordinator loaded by one leader of the partition.
     */
    final class Incarnation implements CoordinatorShardScheduler<CoordinatorRecord> {
        final int generation;
        final SnapshotRegistry snapshotRegistry;
        final GroupMetadataManager groupMetadataManager;
        final GroupCoordinatorShard shard;
        final CoordinatorTimerImpl<CoordinatorRecord> timer;
        final CoordinatorExecutorImpl<CoordinatorRecord> executor;
        final TreeMap<Long, List<Deferred>> deferred = new TreeMap<>();
        long lastWrittenOffset;
        long lastCommittedOffset;
        boolean active;

        Incarnation(int generation) {
            this.generation = generation;
            LogContext logContext = new LogContext("[Coordinator " + generation + "] ");
            this.snapshotRegistry = new SnapshotRegistry(logContext);
            this.timer = new CoordinatorTimerImpl<>(logContext, new SimTimer(this), this);
            this.executor = new CoordinatorExecutorImpl<>(logContext, new SimExecutorService(), this);
            // GroupCoordinatorShard.Builder#build, keeping the group metadata manager.
            GroupCoordinatorMetricsShard metricsShard = metrics.newMetricsShard(snapshotRegistry, COORDINATOR_PARTITION);
            this.groupMetadataManager = new GroupMetadataManager.Builder()
                .withLogContext(logContext)
                .withSnapshotRegistry(snapshotRegistry)
                .withTime(time)
                .withTimer(timer)
                .withExecutor(executor)
                .withConfig(config)
                .withGroupConfigManager(groupConfigManager)
                .withGroupCoordinatorMetricsShard(metricsShard)
                .withShareGroupAssignor(config.shareGroupAssignors().get(0))
                .withStreamsGroupAssignors(config.streamsGroupAssignors())
                .withStreamsGroupAssignmentRefiner(config.streamsGroupAssignmentRefiner())
                .withAuthorizerPlugin(Optional.empty())
                .build();
            OffsetMetadataManager offsetMetadataManager = new OffsetMetadataManager.Builder()
                .withLogContext(logContext)
                .withSnapshotRegistry(snapshotRegistry)
                .withTime(time)
                .withGroupMetadataManager(groupMetadataManager)
                .withGroupCoordinatorConfig(config)
                .withGroupCoordinatorMetricsShard(metricsShard)
                .build();
            this.shard = new GroupCoordinatorShard(
                logContext,
                groupMetadataManager,
                offsetMetadataManager,
                time,
                timer,
                config,
                metrics,
                metricsShard
            );
            // SnapshottableCoordinator
            snapshotRegistry.idempotentCreateSnapshot(0);
        }

        void updateLastWrittenOffset(long offset) {
            lastWrittenOffset = offset;
            snapshotRegistry.idempotentCreateSnapshot(offset);
        }

        void revertLastWrittenOffset(long offset) {
            lastWrittenOffset = offset;
            snapshotRegistry.revertToSnapshot(offset);
        }

        void updateLastCommittedOffset(long offset) {
            lastCommittedOffset = offset;
            snapshotRegistry.deleteSnapshotsUpTo(offset);
            // The completions may start new writes, so they run after the events are removed.
            List<Deferred> completed = new ArrayList<>();
            Iterator<Map.Entry<Long, List<Deferred>>> it = deferred.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, List<Deferred>> entry = it.next();
                if (entry.getKey() > offset) break;
                it.remove();
                completed.addAll(entry.getValue());
            }
            completed.forEach(event -> event.complete(null));
        }

        void defer(long offset, Consumer<Throwable> completion) {
            Deferred event = new Deferred(completion);
            deferred.computeIfAbsent(offset, __ -> new ArrayList<>()).add(event);
            hooks.schedule(config.offsetCommitTimeoutMs(), "write timeout", () -> {
                if (!event.done) {
                    // OperationTimeout of the runtime: the batch stays in the log.
                    event.complete(new TimeoutException("Write timed out"));
                }
            });
        }

        @Override
        public CompletableFuture<Void> scheduleWriteOperation(String operationName, WriteOperation<CoordinatorRecord> operation) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            write(this, operationName, null, shard -> operation.generate(), (response, error) -> {
                if (error != null) future.completeExceptionally(error);
                else future.complete(null);
            });
            return future;
        }
    }

    /**
     * A {@link Timer} on the simulation clock for the {@link CoordinatorTimerImpl}.
     */
    private final class SimTimer implements Timer {
        private final Incarnation incarnation;

        SimTimer(Incarnation incarnation) {
            this.incarnation = incarnation;
        }

        @Override
        public void add(TimerTask timerTask) {
            TimerTaskEntry entry = new TimerTaskEntry(timerTask, time.milliseconds() + timerTask.delayMs);
            hooks.schedule(timerTask.delayMs, "coordinator timer", () -> {
                if (!entry.cancelled() && incarnation.active) {
                    timerTask.run();
                }
            });
        }

        @Override
        public boolean advanceClock(long timeoutMs) {
            return false;
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public void close() { }
    }

    /**
     * The thread pool of the {@link CoordinatorExecutorImpl}, on the simulation clock.
     */
    private final class SimExecutorService extends AbstractExecutorService {
        @Override
        public void execute(Runnable command) {
            hooks.schedule(hooks.assignorDelayMs(), "assignor run", command);
        }

        @Override
        public void shutdown() { }

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return false;
        }
    }

    private final String groupId;
    private final Time time;
    protected final Hooks hooks;
    protected final GroupCoordinatorConfig config;
    private final GroupConfigManager groupConfigManager;
    private final GroupCoordinatorMetrics metrics;
    private CoordinatorMetadataImage image;

    private final List<Batch> log = new ArrayList<>();
    private long highWatermark;
    private int generation;
    private Status status = Status.NONE;
    private int coordinatorNodeId = -1;
    private Incarnation current;

    public StreamsSimCoordinator(
        String groupId,
        Time time,
        Hooks hooks,
        Map<String, Object> configs,
        CoordinatorMetadataImage image
    ) {
        this.groupId = groupId;
        this.time = time;
        this.hooks = hooks;
        this.config = GroupCoordinatorConfigTest.createConfig(configs);
        this.groupConfigManager = new GroupConfigManager(config, new ShareGroupConfig(new AbstractConfig(
            Utils.mergeConfigs(List.of(ShareGroupConfig.CONFIG_DEF, GroupCoordinatorConfig.CONFIG_DEF)),
            Map.of()
        )));
        this.metrics = new GroupCoordinatorMetrics();
        this.image = image;
    }

    // ---------------------------------------------------------------------------------------------
    // Leadership of the coordinator partition.
    // ---------------------------------------------------------------------------------------------

    /**
     * The broker becomes the leader and starts loading the log.
     */
    public void elect(int nodeId, long loadDurationMs) {
        if (status != Status.NONE) throw new IllegalStateException("Coordinator already elected");
        coordinatorNodeId = nodeId;
        status = Status.LOADING;
        Incarnation incarnation = new Incarnation(++generation);
        current = incarnation;
        hooks.schedule(loadDurationMs, "load coordinator", () -> load(incarnation));
    }

    private void load(Incarnation incarnation) {
        if (current != incarnation) return;
        // CoordinatorLoaderImpl replays the log, then the runtime activates the shard.
        long offset = 0;
        for (Batch batch : log) {
            for (CoordinatorRecord record : batch.records()) {
                try {
                    incarnation.shard.replay(offset, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, record);
                } catch (Throwable t) {
                    hooks.onInternalError("replay of offset " + offset + " on load", t);
                }
                offset++;
            }
        }
        if (offset > 0) incarnation.updateLastWrittenOffset(offset);
        // The new leader commits its log.
        highWatermark = offset;
        incarnation.updateLastCommittedOffset(offset);
        incarnation.active = true;
        status = Status.ACTIVE;
        incarnation.shard.onLoaded(image);
    }

    /**
     * The leader resigns: the pending operations fail and the timers are cancelled. The new leader's log ends at
     * {@code keptOffset}, between the high watermark and the log end.
     */
    public void resign(Function<List<Long>, Long> keptOffset) {
        if (status == Status.NONE) return;
        Incarnation incarnation = current;
        incarnation.active = false;
        incarnation.timer.cancelAll();
        incarnation.executor.cancelAll();
        if (status == Status.ACTIVE) incarnation.shard.onUnloaded();
        List<Deferred> pending = new ArrayList<>();
        incarnation.deferred.values().forEach(pending::addAll);
        incarnation.deferred.clear();
        pending.forEach(event -> event.complete(new NotCoordinatorException("Not coordinator")));

        // The new leader has every committed batch and maybe some of the others.
        List<Long> candidates = new ArrayList<>();
        candidates.add(highWatermark);
        for (Batch batch : log) {
            if (batch.endOffset() > highWatermark) candidates.add(batch.endOffset());
        }
        long kept = keptOffset.apply(candidates);
        log.removeIf(batch -> batch.endOffset() > kept);

        current = null;
        status = Status.NONE;
        coordinatorNodeId = -1;
    }

    /**
     * The metadata of the cluster changed. The active coordinator gets the change, and a coordinator that loads later
     * starts from the new image.
     */
    public void onMetadataUpdate(CoordinatorMetadataDelta delta, CoordinatorMetadataImage newImage) {
        image = newImage;
        if (current != null && current.active) current.shard.onMetadataUpdate(delta, newImage);
    }

    public Status status() {
        return status;
    }

    public int coordinatorNodeId() {
        return coordinatorNodeId;
    }

    public long logEndOffset() {
        return log.isEmpty() ? 0 : log.get(log.size() - 1).endOffset();
    }

    /**
     * @return The group in the latest state of the active coordinator, if any.
     */
    public Optional<Group> group() {
        if (current == null || !current.active) return Optional.empty();
        try {
            return Optional.of(current.groupMetadataManager.group(groupId));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    public Optional<StreamsGroup> streamsGroup() {
        return group().filter(g -> g instanceof StreamsGroup).map(g -> (StreamsGroup) g);
    }

    GroupCoordinatorConfig config() {
        return config;
    }

    private GroupSnapshot snapshot(Incarnation incarnation) {
        Group group;
        try {
            group = incarnation.groupMetadataManager.group(groupId);
        } catch (Exception e) {
            return GroupSnapshot.NONE;
        }
        return snapshot(group);
    }

    private GroupSnapshot snapshot(Group group) {
        Map<String, MemberSnapshot> members = new TreeMap<>();
        if (group instanceof ClassicGroup classic) {
            for (ClassicGroupMember member : classic.allMembers()) {
                members.put(member.memberId(), new MemberSnapshot(member.memberId(), member.groupInstanceId().orElse(null),
                    true, classic.generationId()));
            }
            return new GroupSnapshot("CLASSIC", classic.generationId(), classic.isEmpty(), members);
        } else if (group instanceof StreamsGroup streams) {
            for (StreamsGroupMember member : streams.members().values()) {
                members.put(member.memberId(), new MemberSnapshot(member.memberId(), member.instanceId().orElse(null),
                    usesClassicProtocol(member), member.memberEpoch()));
            }
            return new GroupSnapshot("STREAMS", streams.groupEpoch(), streams.isEmpty(), members);
        } else {
            return new GroupSnapshot(group.type().toString(), -1, group.isEmpty(), members);
        }
    }

    /**
     * Whether the member of the streams group uses the classic protocol, for {@link MemberSnapshot#classic()}.
     */
    protected boolean usesClassicProtocol(StreamsGroupMember member) {
        return false;
    }

    // ---------------------------------------------------------------------------------------------
    // Runtime.
    // ---------------------------------------------------------------------------------------------

    /**
     * Runs a write operation on the active coordinator, or fails it with NOT_COORDINATOR or
     * COORDINATOR_LOAD_IN_PROGRESS. The callback runs when the operation completes.
     */
    protected <T> void write(
        String name,
        Object request,
        Function<GroupCoordinatorShard, CoordinatorResult<T, CoordinatorRecord>> op,
        BiConsumer<T, Throwable> callback
    ) {
        if (current == null || !current.active) {
            callback.accept(null, status == Status.LOADING ?
                new CoordinatorLoadInProgressException("Loading") :
                new NotCoordinatorException("Not coordinator"));
            return;
        }
        write(current, name, request, op, callback);
    }

    /**
     * Runs a write operation of the incarnation. The callback runs when the operation completes.
     */
    private <T> void write(
        Incarnation incarnation,
        String name,
        Object request,
        Function<GroupCoordinatorShard, CoordinatorResult<T, CoordinatorRecord>> op,
        BiConsumer<T, Throwable> callback
    ) {
        if (!incarnation.active || incarnation != current) {
            callback.accept(null, new NotCoordinatorException("Not coordinator"));
            return;
        }

        GroupSnapshot before = snapshot(incarnation);
        CoordinatorResult<T, CoordinatorRecord> result;
        try {
            result = op.apply(incarnation.shard);
        } catch (Throwable t) {
            // The operation threw, so the state is unchanged unless it changed state without records.
            reportChange(incarnation, name, request, before);
            callback.accept(null, t);
            return;
        }

        Consumer<Throwable> complete = error -> completeWrite(result, error, callback);
        List<CoordinatorRecord> records = result.records();
        if (records.isEmpty()) {
            reportChange(incarnation, name, request, before);
            // waitForPendingWrites
            if (incarnation.lastCommittedOffset < incarnation.lastWrittenOffset) {
                incarnation.defer(incarnation.lastWrittenOffset, complete);
            } else {
                complete.accept(null);
            }
            return;
        }

        long baseOffset = incarnation.lastWrittenOffset;
        Throwable error = result.replayRecords() ? replay(incarnation, name, baseOffset, records) : null;
        if (error == null && hooks.failAppend(name, request)) {
            error = new NotEnoughReplicasException("Append failed");
        }
        if (error != null) {
            // failCurrentBatch reverts the state to the start of the batch.
            incarnation.revertLastWrittenOffset(baseOffset);
            complete.accept(error);
            return;
        }

        Batch batch = new Batch(baseOffset, List.copyOf(records));
        log.add(batch);
        incarnation.updateLastWrittenOffset(batch.endOffset());
        hooks.onWriteApplied(name);
        reportChange(incarnation, name, request, before);
        incarnation.defer(batch.endOffset(), complete);
        hooks.schedule(hooks.replicationDelayMs(), "replication", () -> commit(incarnation, batch));
    }

    private void reportChange(Incarnation incarnation, String name, Object request, GroupSnapshot before) {
        GroupSnapshot after = snapshot(incarnation);
        if (!after.equals(before)) hooks.onGroupChanged(name, request, before, after);
    }

    /**
     * CoordinatorWriteEvent#complete: the append future of the result completes before the operation.
     */
    private static <T> void completeWrite(CoordinatorResult<T, CoordinatorRecord> result, Throwable error, BiConsumer<T, Throwable> callback) {
        CompletableFuture<Void> appendFuture = result.appendFuture();
        if (error == null) {
            if (appendFuture != null) appendFuture.complete(null);
            callback.accept(result.response(), null);
        } else {
            if (appendFuture != null) appendFuture.completeExceptionally(error);
            callback.accept(null, error);
        }
    }

    /**
     * The batch is replicated: the high watermark moves to its end, unless the log was truncated since.
     */
    private void commit(Incarnation incarnation, Batch batch) {
        if (incarnation != current || !incarnation.active) return;
        long offset = Math.min(batch.endOffset(), logEndOffset());
        if (offset > highWatermark) {
            highWatermark = offset;
            incarnation.updateLastCommittedOffset(offset);
        }
    }

    /**
     * Replays the records of a write.
     *
     * @return The error of the replay, or null.
     */
    private Throwable replay(Incarnation incarnation, String name, long baseOffset, List<CoordinatorRecord> records) {
        for (int i = 0; i < records.size(); i++) {
            try {
                incarnation.shard.replay(baseOffset + i, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, records.get(i));
            } catch (Throwable t) {
                hooks.onInternalError("replay of " + name, t);
                return t;
            }
        }
        return null;
    }

    // ---------------------------------------------------------------------------------------------
    // Requests.
    // ---------------------------------------------------------------------------------------------

    protected static RequestContext context(ApiKeys key, short version, String clientId) {
        return new RequestContext(
            new RequestHeader(key, version, clientId, 0),
            "1",
            InetAddress.getLoopbackAddress(),
            KafkaPrincipal.ANONYMOUS,
            ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT),
            SecurityProtocol.PLAINTEXT,
            ClientInformation.EMPTY,
            false
        );
    }

    /**
     * NOT_COORDINATOR if the broker {@code nodeId} does not lead the coordinator partition. While the partition
     * loads, the write operations fail with COORDINATOR_LOAD_IN_PROGRESS, which each request maps to its own error.
     */
    protected Optional<Errors> notCoordinator(int nodeId) {
        if (nodeId != coordinatorNodeId || status == Status.NONE) return Optional.of(Errors.NOT_COORDINATOR);
        return Optional.empty();
    }

    protected void internalErrorIfUnknown(String operation, Object request, Throwable exception) {
        if (ApiError.fromThrowable(exception).error() == Errors.UNKNOWN_SERVER_ERROR) {
            hooks.onInternalError(operation + " " + request, exception);
        }
    }

    /**
     * GroupCoordinatorService#streamsGroupHeartbeat on the broker {@code nodeId}, without a topology description
     * plugin.
     */
    public void streamsGroupHeartbeat(
        int nodeId,
        short version,
        String clientId,
        StreamsGroupHeartbeatRequestData request,
        Consumer<StreamsGroupHeartbeatResponseData> respond
    ) {
        Optional<Errors> error = notCoordinator(nodeId);
        if (error.isPresent()) {
            respond.accept(new StreamsGroupHeartbeatResponseData().setErrorCode(error.get().code()));
            return;
        }
        try {
            throwIfStreamsGroupHeartbeatRequestIsInvalid(request);
        } catch (Throwable ex) {
            ApiError apiError = ApiError.fromThrowable(ex);
            respond.accept(new StreamsGroupHeartbeatResponseData()
                .setErrorCode(apiError.error().code())
                .setErrorMessage(apiError.message()));
            return;
        }
        RequestContext context = context(ApiKeys.STREAMS_GROUP_HEARTBEAT, version, clientId);
        write("streams-group-heartbeat", request, shard -> shard.streamsGroupHeartbeat(context, request),
            (StreamsGroupHeartbeatResult result, Throwable exception) -> {
                if (exception != null) {
                    internalErrorIfUnknown("streams-group-heartbeat", request, exception);
                    respond.accept(handleOperationException(
                        "streams-group-heartbeat",
                        request,
                        exception,
                        (err, message) -> new StreamsGroupHeartbeatResponseData()
                            .setErrorCode(err.code())
                            .setErrorMessage(message),
                        LOG
                    ));
                } else {
                    if (!result.creatableTopics().isEmpty()) hooks.createTopics(result.creatableTopics());
                    respond.accept(result.data());
                }
            });
    }

    /**
     * GroupCoordinatorService#throwIfStreamsGroupHeartbeatRequestIsInvalid, without the checks of the topology
     * contents, which the simulated members always send valid.
     */
    private static void throwIfStreamsGroupHeartbeatRequestIsInvalid(StreamsGroupHeartbeatRequestData request) {
        if (request.memberId().isEmpty()) throw new InvalidRequestException("MemberId can't be empty.");
        if (request.groupId().isEmpty()) throw new InvalidRequestException("GroupId can't be empty.");
        if (request.instanceId() != null && request.instanceId().isEmpty()) throw new InvalidRequestException("InstanceId can't be empty.");
        if (request.rackId() != null && request.rackId().isEmpty()) throw new InvalidRequestException("RackId can't be empty.");
        if (request.memberEpoch() == 0) {
            if (request.rebalanceTimeoutMs() == -1) {
                throw new InvalidRequestException("RebalanceTimeoutMs must be provided in first request.");
            }
            if (request.activeTasks() != null && !request.activeTasks().isEmpty() ||
                request.standbyTasks() != null && !request.standbyTasks().isEmpty() ||
                request.warmupTasks() != null && !request.warmupTasks().isEmpty()) {
                throw new InvalidRequestException("Tasks must be empty when (re-)joining.");
            }
            if (request.topology() == null) throw new InvalidRequestException("Topology must be non-null when (re-)joining.");
        } else if (request.memberEpoch() == LEAVE_GROUP_STATIC_MEMBER_EPOCH) {
            if (request.instanceId() == null) throw new InvalidRequestException("InstanceId can't be null.");
        } else if (request.memberEpoch() < LEAVE_GROUP_STATIC_MEMBER_EPOCH) {
            throw new InvalidRequestException("MemberEpoch is invalid.");
        }
        if (request.activeTasks() != null || request.standbyTasks() != null || request.warmupTasks() != null) {
            if (request.activeTasks() == null || request.standbyTasks() == null || request.warmupTasks() == null) {
                throw new InvalidRequestException("If one task-type is non-null, all must be non-null.");
            }
        }
        if (request.memberEpoch() != 0 && request.topology() != null) {
            throw new InvalidRequestException("Topology can only be provided when (re-)joining.");
        }
    }
}
