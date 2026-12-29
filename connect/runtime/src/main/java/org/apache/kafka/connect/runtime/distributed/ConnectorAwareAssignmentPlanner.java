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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Computes only this generation's task deltas. The assignor owns the protocol state, including
 * delayed recovery and whether voluntary revocations may be issued in this generation.
 */
final class ConnectorAwareAssignmentPlanner {
    private static final Plan EMPTY = new Plan(Map.of(), Map.of());

    private ConnectorAwareAssignmentPlanner() {
    }

    record Plan(Map<String, Collection<ConnectorTaskId>> revocations,
                Map<String, Collection<ConnectorTaskId>> assignments) {
        void validate(Map<String, Collection<ConnectorTaskId>> current, Collection<ConnectorTaskId> assignable) {
            Set<ConnectorTaskId> remaining = new HashSet<>(assignable);
            Set<ConnectorTaskId> revoked = new HashSet<>();
            revocations.forEach((worker, tasks) -> {
                if (!current.containsKey(worker) || !current.get(worker).containsAll(tasks)) {
                    throw new IllegalStateException("Task revocation does not match the current owner");
                }
                for (ConnectorTaskId task : tasks) {
                    if (!revoked.add(task)) {
                        throw new IllegalStateException("Duplicate task revocation");
                    }
                }
            });
            assignments.forEach((worker, tasks) -> {
                if (!current.containsKey(worker)) {
                    throw new IllegalStateException("Task assignment to an unknown worker");
                }
                for (ConnectorTaskId task : tasks) {
                    if (!remaining.remove(task) || revoked.contains(task)) {
                        throw new IllegalStateException("Duplicate or ineligible task assignment");
                    }
                }
            });
            if (!remaining.isEmpty()) {
                throw new IllegalStateException("Unassigned tasks remain in the plan");
            }
        }
    }

    /**
     * All configured tasks count towards the target, even those waiting for a previous owner.
     * Current ownership must already be unique and exclude deleted tasks. Only unowned tasks
     * explicitly marked assignable may be started, never a task revoked by this plan.
     */
    static Plan plan(Set<ConnectorTaskId> configured,
                     Map<String, ? extends Collection<ConnectorTaskId>> current,
                     Set<ConnectorTaskId> assignable) {
        if (current.isEmpty()) {
            return EMPTY;
        }
        List<String> members = new ArrayList<>(current.keySet());
        Collections.sort(members);
        Map<String, ConnectorTasks> byConnector = new TreeMap<>();
        for (ConnectorTaskId task : configured) {
            byConnector.computeIfAbsent(task.connector(), ignored -> new ConnectorTasks()).total++;
        }

        Set<ConnectorTaskId> unowned = new HashSet<>(configured);
        for (int worker = 0; worker < members.size(); worker++) {
            for (ConnectorTaskId task : current.get(members.get(worker))) {
                if (!unowned.remove(task)) {
                    throw new IllegalStateException("Task has multiple owners or is no longer configured: " + task);
                }
                byConnector.get(task.connector()).owned.computeIfAbsent(worker, ignored -> new ArrayList<>()).add(task);
            }
        }
        for (ConnectorTaskId task : assignable) {
            if (!unowned.contains(task)) {
                throw new IllegalStateException("Assignable task is already owned or no longer configured: " + task);
            }
            byConnector.get(task.connector()).available.add(task);
        }

        List<ConnectorTasks> rows = new ArrayList<>(byConnector.values());
        if (unowned.isEmpty() && balanced(rows, current.values(), configured.size())) {
            return EMPTY;
        }
        int[] totals = rows.stream().mapToInt(row -> row.total).toArray();
        int[][] quotas = ConnectorTaskQuotas.compute(totals, members.size(),
                (connector, worker) -> rows.get(connector).tasksOn(worker).size());
        Map<String, Collection<ConnectorTaskId>> revocations = new LinkedHashMap<>();
        Map<String, Collection<ConnectorTaskId>> assignments = new LinkedHashMap<>();
        for (int connector = 0; connector < rows.size(); connector++) {
            rows.get(connector).plan(members, quotas[connector], revocations, assignments);
        }
        return new Plan(revocations, assignments);
    }

    // Check sparse ownership before allocating the dense quota graph for a stable group.
    private static boolean balanced(List<ConnectorTasks> rows,
                                    Collection<? extends Collection<ConnectorTaskId>> workers, int total) {
        int count = workers.size();
        for (Collection<ConnectorTaskId> tasks : workers) {
            if (!ConnectorTaskQuotas.withinQuota(tasks.size(), total, count)) {
                return false;
            }
        }
        for (ConnectorTasks row : rows) {
            if (row.total >= count && row.owned.size() < count) {
                return false;
            }
            for (List<ConnectorTaskId> tasks : row.owned.values()) {
                if (!ConnectorTaskQuotas.withinQuota(tasks.size(), row.total, count)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static final class ConnectorTasks {
        private int total;
        private final Map<Integer, List<ConnectorTaskId>> owned = new HashMap<>();
        private final List<ConnectorTaskId> available = new ArrayList<>();

        List<ConnectorTaskId> tasksOn(int worker) {
            return owned.getOrDefault(worker, List.of());
        }

        void plan(List<String> members, int[] quotas, Map<String, Collection<ConnectorTaskId>> revocations,
                  Map<String, Collection<ConnectorTaskId>> assignments) {
            Collections.sort(available);
            int next = 0;
            for (int worker = 0; worker < members.size(); worker++) {
                List<ConnectorTaskId> held = tasksOn(worker);
                int quota = quotas[worker];
                String member = members.get(worker);
                if (held.size() > quota) {
                    // Prefer keeping the lowest task IDs, irrespective of the metadata iteration order.
                    Collections.sort(held);
                    revocations.computeIfAbsent(member, ignored -> new ArrayList<>())
                            .addAll(held.subList(quota, held.size()));
                } else if (held.size() < quota && next < available.size()) {
                    int count = Math.min(quota - held.size(), available.size() - next);
                    assignments.computeIfAbsent(member, ignored -> new ArrayList<>())
                            .addAll(available.subList(next, next + count));
                    next += count;
                }
            }
            if (next != available.size()) {
                throw new IllegalStateException("Insufficient task quotas for the assignable tasks");
            }
        }
    }
}
