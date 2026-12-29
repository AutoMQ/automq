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
package org.apache.kafka.connect.runtime.distributed;

import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.message.JoinGroupResponseData.JoinGroupResponseMember;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.connect.runtime.distributed.ConnectorAwareAssignmentPlanner.Plan;
import org.apache.kafka.connect.runtime.distributed.IncrementalCooperativeAssignor.ClusterAssignment;
import org.apache.kafka.connect.runtime.distributed.WorkerCoordinator.ConnectorsAndTasks;
import org.apache.kafka.connect.storage.ClusterConfigState;
import org.apache.kafka.connect.util.ConnectorTaskId;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.connect.util.ConnectUtils.transformValues;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/** Exercises the per-generation protocol with actual task IDs, including failed and delayed rounds. */
@Tag("S3Unit")
class ConnectorAwareCooperativeAssignorTest {
    private static final int MAX_DELAY = 1_000;
    private static final ClusterConfigState FOUR_TASKS = config(Map.of("a", 4));
    private final MockTime time = new MockTime();
    private final IncrementalCooperativeAssignor assignor = new IncrementalCooperativeAssignor(new LogContext(), time, MAX_DELAY);

    /** The observed balanced totals require exactly 39 moves, with no repeated revocations. */
    @Test
    void correctSkewInTwoGenerations() {
        ClusterConfigState config = config(Map.of("us", 36, "ec", 36, "sg", 36));
        int[][] counts = {{18, 0, 0}, {12, 6, 0}, {3, 9, 6}, {3, 9, 6}, {0, 9, 9}, {0, 3, 15}};
        List<String> names = List.of("us", "ec", "sg");
        int[] next = new int[names.size()];
        Map<String, ConnectorsAndTasks> members = new HashMap<>();
        for (int i = 0; i < counts.length; i++) {
            ConnectorsAndTasks.Builder worker = new ConnectorsAndTasks.Builder();
            if (i < names.size()) {
                worker.addConnectors(List.of(names.get(i)));
            }
            for (int c = 0; c < names.size(); c++) {
                worker.addTasks(tasks(names.get(c), next[c], next[c] + counts[i][c]));
                next[c] += counts[i][c];
            }
            members.put("w" + i, worker.build());
        }
        ClusterAssignment revoke = rebalance(assignor, config, -1, 1, members);
        assertEquals(39, flatten(revoke.newlyRevokedTasks()).size());
        assertEquals(69, flatten(revoke.allAssignedTasks()).size());
        assertEquals(Set.copyOf(tasks("us", 6, 18)), Set.copyOf(revoke.newlyRevokedTasks("w0")));
        assertTrue(flatten(revoke.newlyAssignedTasks()).isEmpty());
        assertEquals(Set.copyOf(tasks("us", 0, 6)), Set.copyOf(revoke.allAssignedTasks().get("w0")));

        ClusterAssignment fill = rebalance(assignor, config, 1, 2, reports(revoke));
        assertEquals(flatten(revoke.newlyRevokedTasks()), flatten(fill.newlyAssignedTasks()));
        assertTrue(flatten(fill.newlyRevokedTasks()).isEmpty());
        assertEquals(108, flatten(fill.allAssignedTasks()).size());
        for (Collection<ConnectorTaskId> held : fill.allAssignedTasks().values()) {
            for (String connector : names) {
                assertEquals(6, held.stream().filter(t -> connector.equals(t.connector())).count());
            }
        }
        assertNoTaskChanges(rebalance(assignor, config, 2, 3, reports(fill)));
    }

    /** Replay a four-to-six expansion followed by one surge replacement of an original worker. */
    @Test
    void recoverOnlyTheDepartedWorkersTasksAfterSurge() {
        ClusterConfigState config = config(Map.of("us", 36, "ec", 36, "sg", 36));
        Map<String, ConnectorsAndTasks> initial = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            initial.put("w" + i, ConnectorsAndTasks.EMPTY);
        }
        ClusterAssignment four = rebalance(assignor, config, -1, 1, initial);
        Set<ConnectorTaskId> all = flatten(four.allAssignedTasks());
        assertEquals(108, all.size());
        Map<String, ConnectorsAndTasks> expanded = reports(four);
        expanded.put("w4", ConnectorsAndTasks.EMPTY);
        expanded.put("w5", ConnectorsAndTasks.EMPTY);
        ClusterAssignment release = rebalance(assignor, config, 1, 2, expanded);
        assertEquals(36, flatten(release.newlyRevokedTasks()).size());
        assertTrue(flatten(release.newlyAssignedTasks()).isEmpty());
        ClusterAssignment six = rebalance(assignor, config, 2, 3, reports(release));
        assertEquals(flatten(release.newlyRevokedTasks()), flatten(six.newlyAssignedTasks()));
        assertTrue(flatten(six.newlyRevokedTasks()).isEmpty());

        Map<String, ConnectorsAndTasks> surge = reports(six);
        surge.put("w6", ConnectorsAndTasks.EMPTY);
        ClusterAssignment move = rebalance(assignor, config, 3, 4, surge);
        assertEquals(15, flatten(move.newlyRevokedTasks()).size());
        assertTrue(flatten(move.newlyAssignedTasks()).isEmpty());
        ClusterAssignment seven = rebalance(assignor, config, 4, 5, reports(move));
        assertEquals(flatten(move.newlyRevokedTasks()), Set.copyOf(seven.newlyAssignedTasks("w6")));
        assertEquals(all, flatten(seven.allAssignedTasks()));
        assertTrue(flatten(seven.newlyRevokedTasks()).isEmpty());

        Map<String, ConnectorsAndTasks> remaining = reports(seven);
        Set<ConnectorTaskId> lost = Set.copyOf(remaining.remove("w0").tasks());
        ClusterAssignment wait = rebalance(assignor, config, 5, 6, remaining);
        assertNoTaskChanges(wait);
        assertEquals(MAX_DELAY, assignor.delay);
        time.sleep(MAX_DELAY);
        ClusterAssignment recovered = rebalance(assignor, config, 6, 7, reports(wait));
        assertEquals(lost, flatten(recovered.newlyAssignedTasks()));
        assertTrue(flatten(recovered.newlyRevokedTasks()).isEmpty());
        assertEquals(all, flatten(recovered.allAssignedTasks()));
        for (Collection<ConnectorTaskId> held : recovered.allAssignedTasks().values()) {
            for (String connector : config.connectors()) {
                assertEquals(6, held.stream().filter(t -> connector.equals(t.connector())).count());
            }
        }
        assertNoTaskChanges(rebalance(assignor, config, 7, 8, reports(recovered)));
    }

    /** A disabled leader balances only totals, including after a new leader corrected the skew. */
    @Test
    void rollbackKeepsBalancedTotals() {
        ClusterConfigState config = config(Map.of("a", 2, "b", 2));
        Map<String, ConnectorsAndTasks> members = Map.of(
                "w1", worker(List.of("a"), tasks("a", 0, 2)),
                "w2", worker(List.of("b"), tasks("b", 0, 2)));
        IncrementalCooperativeAssignor legacy = new IncrementalCooperativeAssignor(new LogContext(), time, MAX_DELAY, false);
        assertNoTaskChanges(rebalance(legacy, config, -1, 1, members));
        ClusterAssignment revoke = rebalance(assignor, config, 1, 2, members);
        assertEquals(2, flatten(revoke.newlyRevokedTasks()).size());
        ClusterAssignment fill = rebalance(assignor, config, 2, 3, reports(revoke));
        assertNoTaskChanges(rebalance(legacy, config, 3, 4, reports(fill)));
    }

    /** An incoming leader must revoke both duplicate owners and stale IDs even without local history. */
    @Test
    void removeDeletedAndDuplicatedTasksBeforeReassigning() {
        ClusterConfigState config = config(Map.of("a", 1));
        ConnectorTaskId duplicate = new ConnectorTaskId("a", 0);
        ConnectorTaskId removed = new ConnectorTaskId("old", 0);
        ConnectorTaskId reduced = new ConnectorTaskId("a", 1);
        Map<String, ConnectorsAndTasks> members = Map.of(
                "w1", worker(List.of("a"), List.of(duplicate, reduced)),
                "w2", worker(List.of("old"), List.of(duplicate, removed)));
        ClusterAssignment revoke = rebalance(assignor, config, 4, 5, members);
        assertEquals(Set.of(duplicate, reduced), Set.copyOf(revoke.newlyRevokedTasks("w1")));
        assertEquals(Set.of(duplicate, removed), Set.copyOf(revoke.newlyRevokedTasks("w2")));
        assertEquals(Set.of("old"), Set.copyOf(revoke.newlyRevokedConnectors("w2")));
        assertTrue(flatten(revoke.newlyAssignedTasks()).isEmpty());

        ClusterAssignment fill = rebalance(assignor, config, 5, 6, reports(revoke));
        assertEquals(Set.of(duplicate), flatten(fill.newlyAssignedTasks()));
        assertEquals(Set.of(duplicate), flatten(fill.allAssignedTasks()));
    }

    /** An incomplete config must not revoke its active tasks or prevent scheduling a healthy connector. */
    @Test
    void preserveInconsistentConnectorUntilItsConfigRecovers() {
        Map<String, Integer> counts = Map.of("a", 2, "b", 2);
        Map<String, ConnectorsAndTasks> members = Map.of(
                "w1", worker(List.of("a"), tasks("a", 0, 2)),
                "w2", worker(List.of("b"), List.of()));
        ClusterAssignment partial = rebalance(assignor, config(counts, Set.of("a")), -1, 1, members);
        assertTrue(flatten(partial.newlyRevokedTasks()).isEmpty());
        assertEquals(Set.copyOf(tasks("b", 0, 2)), flatten(partial.newlyAssignedTasks()));
        assertTrue(partial.allAssignedTasks().get("w1").containsAll(tasks("a", 0, 2)));

        ClusterAssignment recovered = rebalance(assignor, config(counts), 1, 2, reports(partial));
        assertEquals(Set.of(new ConnectorTaskId("a", 1)), flatten(recovered.newlyRevokedTasks()));
        assertTrue(flatten(recovered.newlyAssignedTasks()).isEmpty());
    }

    /** A stale inconsistency marker cannot protect a removed connector, even on a new leader. */
    @Test
    void revokeConfirmedRemovalDespiteStaleInconsistencyMarker() {
        Map<String, ConnectorsAndTasks> members = Map.of("w1", worker(List.of("a"), tasks("a", 0, 2)));
        ClusterConfigState incomplete = config(Map.of("a", 2), Set.of("a"));
        assertNoTaskChanges(rebalance(assignor, incomplete, -1, 1, members));

        ClusterConfigState deleted = config(Map.of(), Set.of("a"));
        IncrementalCooperativeAssignor newLeader = new IncrementalCooperativeAssignor(new LogContext(), time, MAX_DELAY);
        for (IncrementalCooperativeAssignor leader : List.of(assignor, newLeader)) {
            ClusterAssignment result = rebalance(leader, deleted, 1, 2, members);
            assertEquals(Set.of("a"), Set.copyOf(result.newlyRevokedConnectors("w1")));
            assertEquals(Set.copyOf(tasks("a", 0, 2)), flatten(result.newlyRevokedTasks()));
            assertTrue(flatten(result.newlyAssignedTasks()).isEmpty());
            assertTrue(flatten(result.allAssignedTasks()).isEmpty());
            assertNoTaskChanges(rebalance(leader, deleted, 2, 3, reports(result)));
        }
    }

    /** A transient incomplete snapshot does not cancel the waiting window for a departed member. */
    @Test
    void retainLostDeadlineThroughInconsistentSnapshot() {
        Map<String, ConnectorsAndTasks> members = balancedReports();
        Map<String, ConnectorsAndTasks> survivor = Map.of("w1", members.get("w1"));
        rebalance(assignor, FOUR_TASKS, -1, 1, members);
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 1, 2, survivor));
        assertEquals(MAX_DELAY, assignor.delay);
        time.sleep(100);
        ClusterConfigState incomplete = config(Map.of("a", 4), Set.of("a"));
        assertNoTaskChanges(rebalance(assignor, incomplete, 2, 3, survivor));
        assertEquals(MAX_DELAY - 100, assignor.delay);
        time.sleep(100);
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 3, 4, survivor));
        assertEquals(MAX_DELAY - 200, assignor.delay);
        time.sleep(assignor.delay);
        ClusterAssignment expired = rebalance(assignor, FOUR_TASKS, 4, 5, survivor);
        assertEquals(Set.copyOf(tasks("a", 2, 4)), flatten(expired.newlyAssignedTasks()));
    }

    /** At expiry incomplete tasks stay unassigned, but healthy lost tasks can be recovered. */
    @Test
    void deferOnlyInconsistentTasksAtExpiry() {
        Map<String, Integer> counts = Map.of("a", 2, "b", 2);
        Map<String, ConnectorsAndTasks> members = Map.of(
                "w1", worker(List.of("a"), List.of(new ConnectorTaskId("a", 0), new ConnectorTaskId("b", 0))),
                "w2", worker(List.of("b"), List.of(new ConnectorTaskId("a", 1), new ConnectorTaskId("b", 1))));
        Map<String, ConnectorsAndTasks> survivor = Map.of("w1", members.get("w1"));
        rebalance(assignor, config(counts), -1, 1, members);
        assertNoTaskChanges(rebalance(assignor, config(counts), 1, 2, survivor));
        time.sleep(MAX_DELAY);
        ClusterAssignment partial = rebalance(assignor, config(counts, Set.of("a")), 2, 3, survivor);
        assertEquals(Set.of(new ConnectorTaskId("b", 1)), flatten(partial.newlyAssignedTasks()));
        assertTrue(flatten(partial.newlyRevokedTasks()).isEmpty());
        ClusterAssignment ready = rebalance(assignor, config(counts), 3, 4, reports(partial));
        assertEquals(Set.of(new ConnectorTaskId("a", 1)), flatten(ready.newlyAssignedTasks()));
    }

    /** As in Kafka, a completed CONFIG_MISMATCH advances the coordinator's generation only. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void recoverLostTasksAfterConfigMismatch(boolean syncCompleted) {
        ClusterConfigState config = config(Map.of("a", 6, "b", 6));
        ClusterAssignment initial = rebalance(assignor, config, -1, 1, Map.of(
                "w1", ConnectorsAndTasks.EMPTY, "w2", ConnectorsAndTasks.EMPTY, "w3", ConnectorsAndTasks.EMPTY));
        Map<String, ConnectorsAndTasks> survivors = reports(initial);
        ConnectorsAndTasks departed = survivors.remove("w3");
        assertNoTaskChanges(rebalance(assignor, config, 1, 2, survivors));
        assertEquals(MAX_DELAY, assignor.delay);
        time.sleep(100);

        assertConfigMismatch(config, 2, 3, survivors);
        time.sleep(100);
        Set<ConnectorTaskId> missing = Set.copyOf(departed.tasks());
        ClusterAssignment next = rebalance(assignor, config, syncCompleted ? 3 : 2, 4, survivors);
        assertEquals(syncCompleted ? 0 : MAX_DELAY - 200, assignor.delay);
        assertEquals(syncCompleted ? missing : Set.of(), flatten(next.newlyAssignedTasks()));

        time.sleep(MAX_DELAY - 200);
        ClusterAssignment recovered = rebalance(assignor, config, 4, 5, reports(next));
        assertEquals(0, assignor.delay);
        assertEquals(syncCompleted ? Set.of() : missing, flatten(recovered.newlyAssignedTasks()));
        Set<ConnectorTaskId> expected = new HashSet<>(config.tasks("a"));
        expected.addAll(config.tasks("b"));
        assertEquals(expected, flatten(recovered.allAssignedTasks()));

        // The departed worker may still report its old tasks. Revoke both copies before reassignment.
        Map<String, ConnectorsAndTasks> returning = reports(recovered);
        returning.put("w3", departed);
        ClusterAssignment revoke = rebalance(assignor, config, 5, 6, returning);
        assertTrue(flatten(revoke.newlyAssignedTasks()).isEmpty());
        assertEquals(missing, Set.copyOf(revoke.newlyRevokedTasks("w3")));
        assertEquals(expected.size() - missing.size(), flatten(revoke.allAssignedTasks()).size());
        ClusterAssignment fill = rebalance(assignor, config, 6, 7, reports(revoke));
        assertEquals(expected, flatten(fill.allAssignedTasks()));
        for (String id : returning.keySet()) {
            Collection<ConnectorTaskId> held = fill.allAssignedTasks().get(id);
            assertEquals(4, held.size());
            assertEquals(2, held.stream().filter(t -> t.connector().equals("a")).count());
        }
        assertNoTaskChanges(rebalance(assignor, config, 7, 8, reports(fill)));
    }

    /** Losing the assignment history must not reset Kafka's revocation delay when a member departs. */
    @Test
    void resumeBalancingAfterGenerationGapAndDeparture() {
        Map<String, ConnectorsAndTasks> members = new HashMap<>();
        members.put("w1", worker(List.of("a"), tasks("a", 0, 3)));
        members.put("w2", ConnectorsAndTasks.EMPTY);
        members.put("w3", worker(List.of(), tasks("a", 3, 4)));
        ClusterAssignment first = rebalance(assignor, FOUR_TASKS, -1, 1, members);
        assertEquals(1, flatten(first.newlyRevokedTasks()).size());

        // Generation 1 failed to sync. w1 still reports the revoked task when w3 leaves.
        members.remove("w3");
        assertConfigMismatch(FOUR_TASKS, -1, 2, members);
        ClusterAssignment waiting = rebalance(assignor, FOUR_TASKS, 2, 3, members);
        assertEquals(MAX_DELAY, assignor.delay);
        assertTrue(flatten(waiting.newlyRevokedTasks()).isEmpty());
        assertEquals(Set.of(new ConnectorTaskId("a", 3)), flatten(waiting.newlyAssignedTasks()));
        time.sleep(assignor.delay);
        ClusterAssignment retry = rebalance(assignor, FOUR_TASKS, 3, 4, reports(waiting));
        assertEquals(1, flatten(retry.newlyRevokedTasks()).size());
        ClusterAssignment fill = rebalance(assignor, FOUR_TASKS, 4, 5, reports(retry));
        assertEquals(Set.copyOf(FOUR_TASKS.tasks("a")), flatten(fill.allAssignedTasks()));
        assertEquals(2, fill.allAssignedTasks().get("w1").size());
        assertEquals(2, fill.allAssignedTasks().get("w2").size());
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 5, 6, reports(fill)));
    }

    /** A returning empty worker cannot bypass quotas when delayed tasks are released. */
    @Test
    void assignNewTasksDuringDelayAndFillAllDeficitsAtExpiry() {
        rebalance(assignor, FOUR_TASKS, -1, 1, balancedReports());
        ClusterConfigState added = config(Map.of("a", 4, "b", 1));
        Map<String, ConnectorsAndTasks> remaining = Map.of(
                "w1", worker(List.of("a"), tasks("a", 0, 1)),
                "w3", ConnectorsAndTasks.EMPTY);
        ClusterAssignment waiting = rebalance(assignor, added, 1, 2, remaining);
        assertEquals(MAX_DELAY, assignor.delay);
        assertEquals(Set.of(new ConnectorTaskId("b", 0)), flatten(waiting.newlyAssignedTasks()));
        assertTrue(flatten(waiting.newlyRevokedTasks()).isEmpty());

        time.sleep(100);
        ClusterAssignment early = rebalance(assignor, added, 2, 3, reports(waiting));
        assertNoTaskChanges(early);
        assertEquals(MAX_DELAY - 100, assignor.delay);
        time.sleep(assignor.delay);
        ClusterAssignment restored = rebalance(assignor, added, 3, 4, reports(early));
        assertEquals(0, assignor.delay);
        assertEquals(Set.copyOf(tasks("a", 1, 4)), flatten(restored.newlyAssignedTasks()));
        assertEquals(1, restored.newlyAssignedTasks("w1").size());
        assertEquals(2, restored.newlyAssignedTasks("w3").size());
        assertTrue(flatten(restored.newlyRevokedTasks()).isEmpty());
        assertNoTaskChanges(rebalance(assignor, added, 4, 5, reports(restored)));
    }

    /** Member recovery before expiry cancels the timer without moving its tasks. */
    @Test
    void retainReturningWorker() {
        Map<String, ConnectorsAndTasks> members = balancedReports();
        rebalance(assignor, FOUR_TASKS, -1, 1, members);
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 1, 2, Map.of("w1", members.get("w1"))));
        assertEquals(MAX_DELAY, assignor.delay);
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 2, 3, members));
        assertEquals(0, assignor.delay);
        assertTrue(assignor.candidateWorkersForReassignment.isEmpty());
    }

    /** A stale report for one revocation must not turn another worker's lost task into a new task. */
    @Test
    void unacknowledgedRevocationDoesNotEraseLostHistory() {
        ConnectorsAndTasks stale = worker(List.of("a"), tasks("a", 0, 3));
        Map<String, ConnectorsAndTasks> input = Map.of("w1", stale, "w2", worker(List.of(), tasks("a", 3, 4)));
        ClusterAssignment revoke = rebalance(assignor, FOUR_TASKS, -1, 1, input);
        assertEquals(Set.of(new ConnectorTaskId("a", 2)), flatten(revoke.newlyRevokedTasks()));

        Map<String, ConnectorsAndTasks> survivor = Map.of("w1", stale);
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 1, 2, survivor));
        assertEquals(MAX_DELAY, assignor.delay);
        time.sleep(MAX_DELAY);
        ClusterAssignment recovered = rebalance(assignor, FOUR_TASKS, 2, 3, survivor);
        assertEquals(Set.of(new ConnectorTaskId("a", 3)), flatten(recovered.newlyAssignedTasks()));
    }

    /** Even multiple unrelated re-joins must leave a timer to resume a deferred rebalance. */
    @Test
    void respectConsecutiveRevocationBackoffUntilExpiry() {
        Map<String, ConnectorsAndTasks> stale = Map.of(
                "w1", worker(List.of("a"), tasks("a", 0, 4)), "w2", ConnectorsAndTasks.EMPTY);
        ClusterAssignment first = rebalance(assignor, FOUR_TASKS, -1, 1, stale);
        assertEquals(2, flatten(first.newlyRevokedTasks()).size());
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 1, 2, stale));
        assertTrue(assignor.delay > 0);
        long deadline = assignor.scheduledRebalance;
        for (int generation = 3; generation <= 4; generation++) {
            time.sleep(1);
            assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, generation - 1, generation, stale));
            assertEquals(deadline, assignor.scheduledRebalance);
            assertEquals(deadline - time.milliseconds(), assignor.delay);
        }
        time.sleep(assignor.delay);
        ClusterAssignment retry = rebalance(assignor, FOUR_TASKS, 4, 5, stale);
        assertEquals(0, assignor.delay);
        assertEquals(flatten(first.newlyRevokedTasks()), flatten(retry.newlyRevokedTasks()));
        ClusterAssignment fill = rebalance(assignor, FOUR_TASKS, 5, 6, reports(retry));
        assertEquals(Set.copyOf(tasks("a", 2, 4)), flatten(fill.newlyAssignedTasks()));
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 6, 7, reports(fill)));
    }

    /** Failure after the lost-worker timer expired cannot commit any tentative leader state. */
    @Test
    void retryFailedPlanningWithOriginalHistory() {
        Map<String, ConnectorsAndTasks> balanced = balancedReports();
        rebalance(assignor, FOUR_TASKS, -1, 1, balanced);
        Map<String, ConnectorsAndTasks> survivors = Map.of("w1", balanced.get("w1"), "w3", ConnectorsAndTasks.EMPTY);
        assertNoTaskChanges(rebalance(assignor, FOUR_TASKS, 1, 2, survivors));
        long deadline = assignor.scheduledRebalance;
        time.sleep(MAX_DELAY);
        IllegalStateException failure = new IllegalStateException("No augmenting path");
        try (MockedStatic<ConnectorAwareAssignmentPlanner> planner = mockStatic(ConnectorAwareAssignmentPlanner.class)) {
            planner.when(() -> ConnectorAwareAssignmentPlanner.plan(anySet(), anyMap(), anySet())).thenThrow(failure);
            RetriableException error = assertThrows(RetriableException.class,
                    () -> rebalance(assignor, FOUR_TASKS, 2, 3, survivors));
            assertSame(failure, error.getCause());
        }
        assertEquals(2, assignor.previousGenerationId);
        assertEquals(survivors.keySet(), assignor.previousMembers);
        assertEquals(deadline, assignor.scheduledRebalance);
        assertEquals(MAX_DELAY, assignor.delay);
        assertEquals(Set.of("w3"), assignor.candidateWorkersForReassignment);
        ClusterAssignment retry = rebalance(assignor, FOUR_TASKS, 2, 4, survivors);
        assertEquals(Set.copyOf(tasks("a", 2, 4)), Set.copyOf(retry.newlyAssignedTasks("w3")));
        assertEquals(0, assignor.delay);
        assertTrue(assignor.candidateWorkersForReassignment.isEmpty());
    }

    /** Reject partial, duplicate, misdirected, and conflicting instructions before changing history. */
    @Test
    void rejectInvalidPlansAtomically() {
        ConnectorTaskId held = new ConnectorTaskId("a", 0);
        ConnectorTaskId free = new ConnectorTaskId("a", 1);
        Map<String, ConnectorsAndTasks> members = Map.of("w1", worker(List.of("a"), List.of(held)),
                "w2", ConnectorsAndTasks.EMPTY);
        ClusterConfigState config = config(Map.of("a", 2));
        List<Plan> invalid = List.of(
                new Plan(Map.of(), Map.of()),
                new Plan(Map.of(), Map.of("w1", List.of(free), "w2", List.of(free))),
                new Plan(Map.of(), Map.of("unknown", List.of(free))),
                new Plan(Map.of("w2", List.of(held)), Map.of("w1", List.of(free))),
                new Plan(Map.of("w1", List.of(held)), Map.of("w2", List.of(held, free))));
        for (Plan plan : invalid) {
            try (MockedStatic<ConnectorAwareAssignmentPlanner> planner = mockStatic(ConnectorAwareAssignmentPlanner.class)) {
                planner.when(() -> ConnectorAwareAssignmentPlanner.plan(anySet(), anyMap(), anySet())).thenReturn(plan);
                assertThrows(RetriableException.class, () -> rebalance(assignor, config, -1, 1, members));
                assertEquals(-1, assignor.previousGenerationId);
                assertTrue(assignor.previousMembers.isEmpty());
            }
        }
        ClusterAssignment retry = rebalance(assignor, config, -1, 2, members);
        assertEquals(Set.of(held), Set.copyOf(retry.allAssignedTasks().get("w1")));
        assertEquals(Set.of(free), Set.copyOf(retry.newlyAssignedTasks("w2")));
    }

    private void assertConfigMismatch(ClusterConfigState config, int lastCompletedGenerationId, int generationId,
                                      Map<String, ConnectorsAndTasks> members) {
        WorkerCoordinator coordinator = mock(WorkerCoordinator.class);
        when(coordinator.configSnapshot()).thenReturn(config);
        when(coordinator.configFreshSnapshot()).thenReturn(config);
        when(coordinator.lastCompletedGenerationId()).thenReturn(lastCompletedGenerationId);
        when(coordinator.generationId()).thenReturn(generationId);
        List<JoinGroupResponseMember> metadata = members.entrySet().stream().map(entry -> {
            String id = entry.getKey();
            ConnectorsAndTasks report = entry.getValue();
            ExtendedAssignment held = new ExtendedAssignment(IncrementalCooperativeConnectProtocol.CONNECT_PROTOCOL_V1,
                    ConnectProtocol.Assignment.NO_ERROR, "w1", "w1:8083", config.offset(),
                    report.connectors(), report.tasks(), List.of(), List.of(), 0);
            long offset = id.equals("w1") ? config.offset() : config.offset() + 1;
            ExtendedWorkerState state = new ExtendedWorkerState(id + ":8083", offset, held);
            return new JoinGroupResponseMember().setMemberId(id)
                    .setMetadata(IncrementalCooperativeConnectProtocol.serializeMetadata(state, false).array());
        }).collect(Collectors.toList());
        Map<String, ByteBuffer> response = assignor.performAssignment("w1", ConnectProtocolCompatibility.COMPATIBLE.protocol(),
                metadata, coordinator);
        assertEquals(members.keySet(), response.keySet());
        for (ByteBuffer assignment : response.values()) {
            ExtendedAssignment mismatch = IncrementalCooperativeConnectProtocol.deserializeAssignment(assignment);
            assertEquals(ConnectProtocol.Assignment.CONFIG_MISMATCH, mismatch.error());
            assertTrue(mismatch.tasks().isEmpty());
            assertTrue(mismatch.revokedTasks().isEmpty());
        }
    }

    private static ClusterAssignment rebalance(IncrementalCooperativeAssignor leader, ClusterConfigState config,
                                               int lastCompletedGenerationId, int generationId,
                                               Map<String, ConnectorsAndTasks> members) {
        // As in JoinGroup, each generation gets fresh, mutable copies of the members' reports.
        return leader.performTaskAssignment(config, lastCompletedGenerationId, generationId,
                transformValues(members, report -> worker(report.connectors(), report.tasks())));
    }

    private static Map<String, ConnectorsAndTasks> balancedReports() {
        return Map.of("w1", worker(List.of("a"), tasks("a", 0, 2)),
                "w2", worker(List.of(), tasks("a", 2, 4)));
    }

    private static ClusterConfigState config(Map<String, Integer> counts) {
        return config(counts, Set.of());
    }

    private static ClusterConfigState config(Map<String, Integer> counts, Set<String> inconsistent) {
        Map<String, Map<String, String>> connectors = new HashMap<>();
        counts.keySet().forEach(name -> connectors.put(name, Map.of()));
        return new ClusterConfigState(1, null, counts, connectors, Map.of(), Map.of(),
                Map.of(), Map.of(), Map.of(), Set.of(), inconsistent);
    }

    private static List<ConnectorTaskId> tasks(String connector, int start, int end) {
        return IntStream.range(start, end).mapToObj(i -> new ConnectorTaskId(connector, i)).collect(Collectors.toList());
    }

    private static ConnectorsAndTasks worker(Collection<String> connectors, Collection<ConnectorTaskId> tasks) {
        return new ConnectorsAndTasks.Builder().with(connectors, tasks).build();
    }

    private static Map<String, ConnectorsAndTasks> reports(ClusterAssignment result) {
        Map<String, ConnectorsAndTasks> reports = new HashMap<>();
        for (String worker : result.allWorkers()) {
            reports.put(worker, worker(result.allAssignedConnectors().get(worker), result.allAssignedTasks().get(worker)));
        }
        return reports;
    }

    private static Set<ConnectorTaskId> flatten(Map<String, Collection<ConnectorTaskId>> tasks) {
        Set<ConnectorTaskId> ids = new HashSet<>();
        for (Collection<ConnectorTaskId> group : tasks.values()) {
            for (ConnectorTaskId id : group) {
                assertTrue(ids.add(id), "Duplicate instruction for " + id);
            }
        }
        return ids;
    }

    private static void assertNoTaskChanges(ClusterAssignment result) {
        assertTrue(flatten(result.newlyAssignedTasks()).isEmpty());
        assertTrue(flatten(result.newlyRevokedTasks()).isEmpty());
    }
}
