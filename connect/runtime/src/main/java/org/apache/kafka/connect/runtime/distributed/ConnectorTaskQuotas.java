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

import java.util.Arrays;
import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.function.IntBinaryOperator;

/**
 * Finds balanced per-connector and per-worker task counts with the fewest active revocations.
 * Each row has a fixed base count per worker. Only the remainders need a min-cost flow.
 */
final class ConnectorTaskQuotas {
    private ConnectorTaskQuotas() {
    }

    /**
     * Connector and worker indices must use a stable order to break ties deterministically.
     * The ownership lookup supplies the number of tasks currently held in a given cell.
     */
    static int[][] compute(int[] totals, int workers, IntBinaryOperator owned) {
        if (workers <= 0) {
            throw new IllegalStateException("Cannot compute quotas without workers");
        }
        int rows = 0;
        long total = 0;
        long remainder = 0;
        for (int tasks : totals) {
            if (tasks < 0) {
                throw new IllegalStateException("Negative connector task count");
            }
            total += tasks;
            if (tasks % workers != 0) {
                rows++;
                remainder += tasks % workers;
            }
        }
        // Each logical edge and its reverse share consecutive int indices.
        long edges = (long) rows * workers + rows + 2L * workers + 1;
        if (total > Integer.MAX_VALUE || edges > Integer.MAX_VALUE / 2) {
            throw new IllegalStateException("Task quota graph exceeds supported index range");
        }
        int[][] quotas = new int[totals.length][workers];
        for (int row = 0; row < totals.length; row++) {
            Arrays.fill(quotas[row], totals[row] / workers);
        }
        if (remainder > 0) {
            Flow flow = new Flow(workers, rows, (int) edges);
            flow.distribute(totals, (int) remainder, owned, quotas);
            validate(totals, workers, (int) total, quotas);
        }
        return quotas;
    }

    static boolean withinQuota(int value, int total, int workers) {
        int base = total / workers;
        return value == base || total % workers != 0 && value == base + 1;
    }

    private static void validate(int[] totals, int workers, int total, int[][] quotas) {
        int[] loads = new int[workers];
        for (int row = 0; row < totals.length; row++) {
            long sum = 0;
            for (int worker = 0; worker < workers; worker++) {
                int quota = quotas[row][worker];
                if (!withinQuota(quota, totals[row], workers)) {
                    throw new IllegalStateException("Unbalanced connector task quotas");
                }
                loads[worker] += quota;
                sum += quota;
            }
            if (sum != totals[row]) {
                throw new IllegalStateException("Connector task quotas do not match its configured task count");
            }
        }
        for (int load : loads) {
            if (!withinQuota(load, total, workers)) {
                throw new IllegalStateException("Unbalanced worker task quotas");
            }
        }
    }

    /**
     * Successive shortest paths with a blocking flow at each marginal cost. All state is local
     * to one invocation. A forward edge and its reverse are paired by toggling the low bit.
     */
    private static final class Flow {
        private static final int SOURCE = 0;
        private static final int SINK = 1;
        private static final int POOL = 2;
        private static final int FIRST_WORKER = 3;

        private final int workers;
        private final int firstConnector;
        private final int[] head;
        private final int[] target;
        private final int[] next;
        private final int[] capacity;
        private final int[] cost;
        private int edges;

        private final long[] potential;
        private final long[] distance;
        private final int[] level;
        private final int[] queue;
        private final int[] cursor;
        private final int[] parent;

        Flow(int workers, int rows, int logicalEdges) {
            this.workers = workers;
            firstConnector = FIRST_WORKER + workers;
            int vertices = firstConnector + rows;
            head = new int[vertices];
            Arrays.fill(head, -1);
            target = new int[2 * logicalEdges];
            next = new int[target.length];
            capacity = new int[target.length];
            cost = new int[target.length];
            potential = new long[vertices];
            distance = new long[vertices];
            level = new int[vertices];
            queue = new int[vertices];
            cursor = new int[vertices];
            parent = new int[vertices];
        }

        void distribute(int[] totals, int remainder, IntBinaryOperator owned, int[][] quotas) {
            // Insert in reverse order since each new edge becomes the head of its adjacency list.
            int connector = head.length;
            for (int row = totals.length - 1; row >= 0; row--) {
                int extra = totals[row] % workers;
                if (extra == 0) {
                    continue;
                }
                connector--;
                add(SOURCE, connector, extra, 0);
                for (int worker = workers - 1; worker >= 0; worker--) {
                    // An extra slot avoids exactly one revocation iff the worker exceeds the base.
                    int price = owned.applyAsInt(row, worker) > quotas[row][worker] ? 0 : 1;
                    add(connector, FIRST_WORKER + worker, 1, price);
                }
            }
            // Total capacity into the sink equals the required flow. This forces every worker's
            // direct edge to saturate, and the pool accepts at most one more unit per worker.
            for (int worker = 0; worker < workers; worker++) {
                add(FIRST_WORKER + worker, SINK, remainder / workers, 0);
                add(FIRST_WORKER + worker, POOL, 1, 0);
            }
            add(POOL, SINK, remainder % workers, 0);
            send(remainder);

            for (int row = 0; row < totals.length; row++) {
                if (totals[row] % workers == 0) {
                    continue;
                }
                for (int edge = head[connector]; edge >= 0; edge = next[edge]) {
                    int vertex = target[edge];
                    if (vertex >= FIRST_WORKER && vertex < firstConnector) {
                        quotas[row][vertex - FIRST_WORKER] += capacity[edge ^ 1];
                    }
                }
                connector++;
            }
        }

        private void add(int from, int to, int limit, int price) {
            arc(from, to, limit, price);
            arc(to, from, 0, -price);
        }

        private void arc(int from, int to, int limit, int price) {
            target[edges] = to;
            next[edges] = head[from];
            capacity[edges] = limit;
            cost[edges] = price;
            head[from] = edges++;
        }

        private void send(int remaining) {
            while (remaining > 0) {
                updatePotentials();
                if (!buildLevels()) {
                    throw new IllegalStateException("Shortest path missing from the task quota level graph");
                }
                // Reverse edges can open new zero-cost paths after a blocking flow.
                do {
                    int before = remaining;
                    System.arraycopy(head, 0, cursor, 0, head.length);
                    while (remaining > 0 && sendUnit()) {
                        remaining--;
                    }
                    if (before == remaining) {
                        throw new IllegalStateException("No progress in the task quota level graph");
                    }
                } while (remaining > 0 && buildLevels());
            }
        }

        private record Visit(int vertex, long distance) {
        }

        private void updatePotentials() {
            PriorityQueue<Visit> visits = new PriorityQueue<>(
                    Comparator.comparingLong(Visit::distance).thenComparingInt(Visit::vertex));
            Arrays.fill(distance, Long.MAX_VALUE);
            distance[SOURCE] = 0;
            visits.add(new Visit(SOURCE, 0));
            while (!visits.isEmpty()) {
                Visit visit = visits.remove();
                int u = visit.vertex();
                if (visit.distance() != distance[u]) {
                    continue;
                }
                if (u == SINK) {
                    break;
                }
                for (int edge = head[u]; edge >= 0; edge = next[edge]) {
                    if (capacity[edge] == 0) {
                        continue;
                    }
                    int v = target[edge];
                    long candidate = distance[u] + cost[edge] + potential[u] - potential[v];
                    if (candidate < distance[v]) {
                        distance[v] = candidate;
                        visits.add(new Visit(v, candidate));
                    }
                }
            }
            if (distance[SINK] == Long.MAX_VALUE) {
                throw new IllegalStateException("No augmenting path for remaining task quotas");
            }
            // Distances below the sink distance are settled. Capping the rest at this distance
            // preserves nonnegative reduced costs, even for vertices not visited before stopping.
            for (int vertex = 0; vertex < head.length; vertex++) {
                potential[vertex] += Math.min(distance[vertex], distance[SINK]);
            }
        }

        private boolean admissible(int u, int edge) {
            return capacity[edge] > 0 && potential[u] + cost[edge] == potential[target[edge]];
        }

        private boolean buildLevels() {
            Arrays.fill(level, -1);
            level[SOURCE] = 0;
            queue[0] = SOURCE;
            int tail = 1;
            for (int i = 0; i < tail; i++) {
                int u = queue[i];
                for (int edge = head[u]; edge >= 0; edge = next[edge]) {
                    int v = target[edge];
                    if (level[v] == -1 && admissible(u, edge)) {
                        level[v] = level[u] + 1;
                        if (v == SINK) {
                            return true;
                        }
                        queue[tail++] = v;
                    }
                }
            }
            return false;
        }

        // Iterative DFS avoids recursion on long alternating paths. Every source-to-sink path
        // contains a unit-capacity connector-to-worker edge, so its bottleneck is always one.
        private boolean sendUnit() {
            int u = SOURCE;
            while (u != SINK) {
                int edge = cursor[u];
                while (edge >= 0 && (!admissible(u, edge) || level[target[edge]] != level[u] + 1)) {
                    edge = next[edge];
                }
                cursor[u] = edge;
                if (edge >= 0) {
                    u = target[edge];
                    parent[u] = edge;
                } else if (u == SOURCE) {
                    return false;
                } else {
                    // This vertex has no remaining path in the current level graph.
                    level[u] = -1;
                    u = target[parent[u] ^ 1];
                }
            }
            while (u != SOURCE) {
                int edge = parent[u];
                capacity[edge]--;
                capacity[edge ^ 1]++;
                u = target[edge ^ 1];
            }
            return true;
        }
    }
}
