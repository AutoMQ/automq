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

import org.apache.kafka.connect.util.ConnectorTaskId;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.kafka.connect.runtime.distributed.ConnectorAwareAssignmentPlanner.plan;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("S3Unit")
class ConnectorAwareAssignmentPlannerTest {
    /** Without a member there is no assignment target. Empty configurations need no work either. */
    @Test
    void emptyGroupAndConfiguration() {
        Set<ConnectorTaskId> configured = Set.of(task("a", 7));
        assertEmpty(plan(configured, Map.of(), configured));
        assertEmpty(plan(Set.of(), Map.of("worker", List.of()), Set.of()));
    }

    /** Unowned tasks count towards the final quota even if only some can be started now. */
    @Test
    void onlyStartsEligibleTasksOnSingleWorker() {
        ConnectorTaskId held = task("a", 0);
        ConnectorTaskId waiting = task("a", 2);
        ConnectorTaskId free = task("a", 9);
        var result = plan(Set.of(held, waiting, free), Map.of("worker", List.of(held)), Set.of(free));
        assertEquals(Map.of("worker", List.of(free)), result.assignments());
        assertTrue(result.revocations().isEmpty());
    }

    /** Ignoring the two protected tasks would incorrectly revoke one of the two healthy tasks. */
    @Test
    void countsWaitingTasksWithoutStartingThem() {
        Map<String, List<ConnectorTaskId>> current = Map.of(
                "a", List.of(task("a", 0), task("a", 1)), "b", List.of());
        Set<ConnectorTaskId> configured = Set.of(task("a", 0), task("a", 1), task("a", 2), task("a", 3));
        assertEmpty(plan(configured, current, Set.of()));
        var result = plan(configured, current, Set.of(task("a", 2)));
        assertTrue(result.revocations().isEmpty());
        assertEquals(Map.of("b", List.of(task("a", 2))), result.assignments());
    }

    /** Retain the lowest IDs, fill positive deficits in member order and never hand off a held ID. */
    @Test
    void selectsTaskIdsWithoutChangingTheInput() {
        ConnectorTaskId low = task("a", 1);
        ConnectorTaskId high = task("a", 10);
        ConnectorTaskId excess = task("a", 20);
        ConnectorTaskId available = task("a", 30);
        ConnectorTaskId waiting = task("a", 90);
        ConnectorTaskId first = task("a", 25);
        Set<ConnectorTaskId> configured = Set.of(low, high, excess, available, waiting, first);
        Map<String, List<ConnectorTaskId>> current = Map.of(
                "c", List.of(excess, high, low), "b", List.of(), "a", List.of());

        var result = plan(configured, current, Set.of(available, first));
        assertEquals(Map.of("c", List.of(excess)), result.revocations());
        assertEquals(Map.of("a", List.of(first, available)), result.assignments());
        assertEquals(List.of(excess, high, low), current.get("c"));
        assertEquals(6, configured.size());
    }

    /** Membership and metadata iteration order must not affect a tie between equal-cost quotas. */
    @Test
    void breaksTiesDeterministicallyForShuffledInputs() {
        Map<String, List<ConnectorTaskId>> forward = new LinkedHashMap<>();
        forward.put("one", List.of(task("b", 1), task("a", 1), task("a", 0)));
        forward.put("two", List.of(task("b", 0), task("b", 2)));
        forward.put("three", List.of());
        List<ConnectorTaskId> available = new ArrayList<>(List.of(
                task("b", 3), task("a", 2), task("a", 3), task("c", 0), task("c", 1)));
        List<ConnectorTaskId> tasks = new ArrayList<>(available);
        forward.values().forEach(tasks::addAll);
        var original = plan(new LinkedHashSet<>(tasks), forward, new LinkedHashSet<>(available));

        Map<String, List<ConnectorTaskId>> reverse = new LinkedHashMap<>();
        for (String member : List.of("three", "two", "one")) {
            List<ConnectorTaskId> owned = new ArrayList<>(forward.get(member));
            Collections.reverse(owned);
            reverse.put(member, owned);
        }
        Collections.reverse(tasks);
        Collections.reverse(available);
        var shuffled = plan(new LinkedHashSet<>(tasks), reverse, new LinkedHashSet<>(available));
        assertEquals(original, shuffled);
        assertEquals(new HashSet<>(available), flatten(shuffled.assignments()));
        for (Collection<ConnectorTaskId> assigned : shuffled.assignments().values()) {
            assertEquals(assigned.stream().sorted().toList(), assigned);
        }
    }

    /**
     * Reproduce the six-worker incident: all workers have eighteen tasks, yet one connector
     * is concentrated on two workers. Only 39 tasks should be released before the next join.
     */
    @Test
    void repairsSkewInTwoGenerationsAndThenPreservesEveryTask() {
        int[][] counts = {
            {18, 12, 3, 3, 0, 0},
            {0, 6, 9, 9, 9, 3},
            {0, 0, 6, 6, 9, 15}
        };
        Map<String, List<ConnectorTaskId>> current = new LinkedHashMap<>();
        for (int worker = 0; worker < 6; worker++) {
            current.put("worker" + worker, new ArrayList<>());
        }
        for (int row = 0; row < counts.length; row++) {
            int index = 0;
            for (int worker = 0; worker < 6; worker++) {
                for (int i = 0; i < counts[row][worker]; i++) {
                    current.get("worker" + worker).add(task("connector" + row, index++));
                }
            }
        }
        Set<ConnectorTaskId> configured = flatten(current);
        var first = plan(configured, current, Set.of());
        assertTrue(first.assignments().isEmpty());
        Set<ConnectorTaskId> released = flatten(first.revocations());
        assertEquals(39, released.size());
        first.revocations().forEach((member, tasks) -> current.get(member).removeAll(tasks));
        assertEquals(69, flatten(current).size());

        var second = plan(configured, current, released);
        assertTrue(second.revocations().isEmpty());
        assertEquals(released, flatten(second.assignments()));
        second.assignments().forEach((member, tasks) -> current.get(member).addAll(tasks));
        assertEquals(configured, flatten(current));
        for (List<ConnectorTaskId> tasks : current.values()) {
            for (String connector : List.of("connector0", "connector1", "connector2")) {
                assertEquals(6, tasks.stream().filter(task -> connector.equals(task.connector())).count());
            }
        }
        assertEmpty(plan(configured, current, Set.of()));
    }

    /** A complete balanced placement stays intact even when the spare slots could be permuted. */
    @Test
    void preservesBalancedRemaindersAndIdleWorkers() {
        Map<String, List<ConnectorTaskId>> current = Map.of(
                "a", List.of(), "b", List.of(task("a", 2)), "c", List.of(task("a", 1)));
        assertEmpty(plan(flatten(current), current, Set.of()));
    }

    /** Inconsistent inputs must fail before any partial result escapes to the assignor. */
    @Test
    void rejectsDuplicateStaleAndOwnedAssignableTasks() {
        ConnectorTaskId task = task("a", 1);
        Set<ConnectorTaskId> configured = Set.of(task);
        Map<String, List<ConnectorTaskId>> current = Map.of("owner", List.of(task));
        assertThrows(IllegalStateException.class, () -> plan(Set.of(), current, Set.of()));
        assertThrows(IllegalStateException.class, () -> plan(configured, current, configured));
        assertThrows(IllegalStateException.class, () -> plan(configured, current, Set.of(task("a", 2))));
        assertThrows(IllegalStateException.class, () -> plan(configured,
                Map.of("owner", List.of(task), "second", List.of(task)), Set.of()));
        assertEmpty(plan(configured, current, Set.of()));
    }

    private static void assertEmpty(ConnectorAwareAssignmentPlanner.Plan result) {
        assertTrue(result.assignments().isEmpty());
        assertTrue(result.revocations().isEmpty());
    }

    private static Set<ConnectorTaskId> flatten(Map<String, ? extends Collection<ConnectorTaskId>> tasks) {
        Set<ConnectorTaskId> result = new HashSet<>();
        tasks.values().forEach(ids -> ids.forEach(id -> assertTrue(result.add(id), () -> "Duplicate " + id)));
        return result;
    }

    private static ConnectorTaskId task(String connector, int number) {
        return new ConnectorTaskId(connector, number);
    }
}
