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

import org.apache.kafka.common.protocol.ApiKeys;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scripted scenarios of the streams group simulation that place faults at specific points.
 */
public class StreamsGroupScenariosTest {

    @BeforeAll
    public static void setUpLogging() {
        StreamsGroupSimulation.setLogLevel(Level.OFF);
    }

    @AfterAll
    public static void resetLogging() {
        StreamsGroupSimulation.resetLogLevel();
    }

    /**
     * The coordinator moves while an instance restarts in a rolling bounce, and the new leader drops the batches that
     * were not committed yet. The group converges after the bounce.
     */
    @Test
    public void testRollingBounceWithFailover() {
        StreamsGroupSimulation.Params params = StreamsGroupSimulation.Params.scripted(4);
        params.numStandbyReplicas = 1;
        StreamsGroupSimulation sim = StreamsGroupSimulation.scripted(params);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.startInstance(0);
        sim.startInstance(1);
        sim.startInstance(2);
        sim.at(10_000, "bounce instance 0", () -> sim.bounceInstance(0, false, 500));
        sim.at(20_000, "bounce instance 1", () -> sim.bounceInstance(1, false, 500));
        sim.at(20_600, "failover", () -> sim.failover(1, 1000, false));
        sim.at(30_000, "bounce instance 2", () -> sim.bounceInstance(2, false, 500));
        sim.runUntil(90_000);
        sim.checkConvergenceNow();
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static member crashes and its instance restarts after the session timeout, while the response to the first
     * heartbeat of the new incarnation is lost. The new member takes over the tasks of the instance.
     */
    @Test
    public void testStaticMemberRestartsAfterCrashWithLostResponse() {
        StreamsGroupSimulation sim = StreamsGroupSimulation.scripted(StreamsGroupSimulation.Params.scripted(2));
        sim.addInstance(true);
        sim.addInstance(true);
        sim.startInstance(0);
        sim.startInstance(1);
        sim.at(10_000, "crash instance 1", () -> {
            sim.loseResponse(1, ApiKeys.STREAMS_GROUP_HEARTBEAT, request -> true);
            sim.bounceInstance(1, true, 0);
        });
        sim.runUntil(60_000);
        sim.checkConvergenceNow();
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The coordinator moves while an offloaded assignor run for a bounce is in flight. The leader that scheduled the
     * run cancels it when it resigns, and the new leader runs the assignor again.
     */
    @Test
    public void testOffloadedAssignorRunLostOnFailover() {
        StreamsGroupSimulation.Params params = StreamsGroupSimulation.Params.scripted(4);
        params.assignorOffload = true;
        params.maxAssignorDelayMs = 2000;
        StreamsGroupSimulation sim = StreamsGroupSimulation.scripted(params);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.startInstance(0);
        sim.startInstance(1);
        sim.at(10_000, "bounce instance 1", () -> sim.bounceInstance(1, false, 100));
        sim.at(10_500, "failover", () -> sim.failover(1, 200, true));
        sim.runUntil(60_000);
        sim.checkConvergenceNow();
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A member joins while an offloaded assignor run is in flight. The result of the run is installed for its older
     * epoch, and the next run assigns tasks to the new member.
     */
    @Test
    public void testOffloadedAssignorRunOvertakenByJoin() {
        StreamsGroupSimulation.Params params = StreamsGroupSimulation.Params.scripted(4);
        params.assignorOffload = true;
        params.maxAssignorDelayMs = 2000;
        params.assignmentIntervalMs = 1000;
        StreamsGroupSimulation sim = StreamsGroupSimulation.scripted(params);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.startInstance(0);
        sim.at(5_000, "start instance 1", () -> sim.startInstance(1));
        sim.at(5_500, "start instance 2", () -> sim.startInstance(2));
        sim.runUntil(60_000);
        sim.checkConvergenceNow();
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The source topic of a stateless application is deleted and recreated with fewer partitions before the members
     * heartbeat again. The members that
     * own tasks of the removed partitions report them in their next heartbeat, which the coordinator rejects with
     * INVALID_REQUEST, a fatal error for the client, instead of revoking the tasks.
     */
    @Test
    @Disabled("Known issue owned-task-rejected, see StreamsGroupSimulationTest#KNOWN_ISSUES")
    public void testSourceTopicRecreatedWithFewerPartitions() {
        StreamsGroupSimulation.Params params = StreamsGroupSimulation.Params.scripted(4);
        params.topologyShape = "stateless";
        StreamsGroupSimulation sim = StreamsGroupSimulation.scripted(params);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.startInstance(0);
        sim.startInstance(1);
        sim.at(10_000, "recreate input", () -> {
            sim.deleteTopic("input");
            sim.createTopic("input", 2);
        });
        sim.runUntil(60_000);
        sim.checkConvergenceNow();
        assertEquals(List.of(), sim.violations());
    }

    /**
     * An instance joins while the source topic is deleted. The offloaded assignor run for the join was scheduled while
     * the topology was ready, and its target assignment, which moves stateful tasks to the new instance, is installed
     * after the topology became not ready. The coordinator does not refine target assignments while the topology is
     * not ready, so the tasks move to the new instance without a warm-up task.
     */
    @Test
    @Disabled("Known issue cold-migration-unready-topology, see StreamsGroupSimulationTest#KNOWN_ISSUES")
    public void testTargetAssignmentForReadyTopologyAppliedWithoutWarmups() {
        StreamsGroupSimulation.Params params = StreamsGroupSimulation.Params.scripted(4);
        params.warmupRefiner = true;
        params.numWarmupReplicas = 1;
        params.assignorOffload = true;
        params.maxAssignorDelayMs = 3000;
        StreamsGroupSimulation sim = StreamsGroupSimulation.scripted(params);
        sim.addInstance(false);
        sim.addInstance(false);
        sim.startInstance(0);
        sim.at(10_000, "start instance 1", () -> sim.startInstance(1));
        sim.at(10_500, "delete input", () -> sim.deleteTopic("input"));
        sim.at(20_000, "recreate input", () -> sim.createTopic("input", 4));
        sim.runUntil(90_000);
        sim.checkConvergenceNow();
        assertEquals(List.of(), sim.violations());
    }
}
