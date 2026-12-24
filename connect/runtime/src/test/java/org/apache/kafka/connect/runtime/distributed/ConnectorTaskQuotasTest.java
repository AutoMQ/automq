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

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.IntSummaryStatistics;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Tag("S3Unit")
class ConnectorTaskQuotasTest {
    /**
     * Compare every complete and partial small placement with an independent enumeration of all
     * balanced outcomes. Releasing excess tasks must leave a zero-revocation solution even if
     * the assignor also fills some deficits from the original unowned tasks.
     */
    @Test
    void exhaustiveMinimumRevocationsAndConvergence() {
        int checked = 0;
        for (int workers = 1; workers <= 4; workers++) {
            for (int connectors = 1; connectors <= 4; connectors++) {
                for (int[] totals : tuples(connectors, 5 - connectors)) {
                    List<int[][]> inputs = placements(totals, workers);
                    List<int[][]> goals = inputs.stream().filter(matrix -> balanced(totals, matrix)).toList();
                    for (int[][] active : inputs) {
                        int minimum = goals.stream().mapToInt(goal -> moves(active, goal)).min().orElseThrow();
                        int[][] quotas = compute(totals, active);
                        assertEquals(minimum, moves(active, quotas), () -> Arrays.deepToString(active));
                        checkAfterRelease(totals, active, quotas, false);
                        checkAfterRelease(totals, active, quotas, true);
                        checked++;
                    }
                }
            }
        }
        assertEquals(21_217, checked);
    }

    /**
     * A zero-cost batch can fill the last two workers, leaving the first connector unable to
     * take both vacant slots. A later augmenting path must undo one prior choice via a reverse edge.
     */
    @Test
    void reassignsRemaindersAcrossMultipleMarginalCosts() {
        int[] totals = {2, 2, 2};
        int[][] active = {{0, 0, 0}, {0, 1, 1}, {0, 1, 1}};
        int[][] quotas = compute(totals, active);
        assertEquals(1, moves(active, quotas));
        assertArrayEquals(quotas, compute(totals, active));
    }

    /** With four tasks on three workers, a maximum of two alone would allow (2, 2, 0). */
    @Test
    void enforcesTheWorkerLowerBound() {
        int[] totals = {1, 1, 1, 1};
        int[][] active = {{1, 0, 0}, {1, 0, 0}, {0, 1, 0}, {0, 1, 0}};
        assertEquals(1, moves(active, compute(totals, active)));
    }

    /** Allocating each row greedily would move two tasks, while the global optimum moves one. */
    @Test
    void keepsAssignmentsAcrossConnectorBoundaries() {
        int[] totals = {1, 1, 1, 2};
        int[][] active = {{1, 0}, {1, 0}, {0, 1}, {2, 0}};
        assertEquals(1, moves(active, compute(totals, active)));
    }

    /** During a rollout the surge worker and a departed worker have different migration costs. */
    @Test
    void distinguishesVoluntaryMovesFromRecovery() {
        int[] totals = {36, 36, 36};
        int[][] balancedWithNewWorker = {
            {6, 6, 6, 6, 6, 6, 0},
            {6, 6, 6, 6, 6, 6, 0},
            {6, 6, 6, 6, 6, 6, 0}
        };
        int[][] skewedWithNewWorker = {
            {18, 12, 3, 3, 0, 0, 0},
            {0, 6, 9, 9, 9, 3, 0},
            {0, 0, 6, 6, 9, 15, 0}
        };
        int[][] skewedAfterDeparture = {
            {12, 3, 3, 0, 0},
            {6, 9, 9, 9, 3},
            {0, 6, 6, 9, 15}
        };
        assertEquals(15, moves(balancedWithNewWorker, compute(totals, balancedWithNewWorker)));
        assertEquals(46, moves(skewedWithNewWorker, compute(totals, skewedWithNewWorker)));
        // The departed worker's 18 tasks need new owners but no revocations.
        assertEquals(18, moves(skewedAfterDeparture, compute(totals, skewedAfterDeparture)));
    }

    /** On a dense graph each connector can keep exactly one task on its original worker. */
    @Test
    void distributesOneHundredConcentratedConnectorsAcrossOneHundredWorkers() {
        for (int tasks : new int[] {36, 99, 100}) {
            int[] totals = new int[100];
            Arrays.fill(totals, tasks);
            int[][] active = new int[100][100];
            for (int i = 0; i < active.length; i++) {
                active[i][i] = tasks;
            }
            int[][] quotas = compute(totals, active);
            assertEquals(100 * (tasks - 1), moves(active, quotas));
            assertArrayEquals(quotas, compute(totals, quotas));
        }
    }

    /** Divisible rows have no choice of placement, so the solver never consults ownership. */
    @Test
    void skipsDivisibleRowsAndHandlesLargeCounts() {
        assertArrayEquals(new int[][] {{3, 3}, {0, 0}},
                ConnectorTaskQuotas.compute(new int[] {6, 0}, 2, (row, worker) -> fail("Unexpected lookup")));
        assertArrayEquals(new int[][] {{Integer.MAX_VALUE}},
                ConnectorTaskQuotas.compute(new int[] {Integer.MAX_VALUE}, 1, (row, worker) -> fail("Unexpected lookup")));
        assertArrayEquals(new int[][] {{1_073_741_824, 1_073_741_823}},
                ConnectorTaskQuotas.compute(new int[] {Integer.MAX_VALUE}, 2,
                        (row, worker) -> worker == 0 ? Integer.MAX_VALUE : 0));
    }

    /** Reject dimensions that would wrap an edge index or task total before graph allocation. */
    @Test
    void rejectsUnsupportedInputs() {
        int[] manyRows = new int[50_000];
        Arrays.fill(manyRows, 1);
        assertThrows(IllegalStateException.class, () -> ConnectorTaskQuotas.compute(manyRows, 50_000, (c, w) -> 0));
        assertThrows(IllegalStateException.class, () -> ConnectorTaskQuotas.compute(new int[] {Integer.MAX_VALUE, 1}, 2, (c, w) -> 0));
        assertThrows(IllegalStateException.class, () -> ConnectorTaskQuotas.compute(new int[] {-1}, 1, (c, w) -> 0));
        assertThrows(IllegalStateException.class, () -> ConnectorTaskQuotas.compute(new int[] {1}, 0, (c, w) -> 0));
    }

    private static int[][] compute(int[] totals, int[][] active) {
        int[][] quotas = ConnectorTaskQuotas.compute(totals, active[0].length, (row, worker) -> active[row][worker]);
        assertTrue(balanced(totals, quotas), () -> Arrays.deepToString(quotas));
        return quotas;
    }

    private static int moves(int[][] active, int[][] quotas) {
        int moves = 0;
        for (int row = 0; row < active.length; row++) {
            for (int worker = 0; worker < active[row].length; worker++) {
                moves += Math.max(0, active[row][worker] - quotas[row][worker]);
            }
        }
        return moves;
    }

    private static void checkAfterRelease(int[] totals, int[][] active, int[][] quotas, boolean fill) {
        int[][] retained = new int[active.length][active[0].length];
        for (int row = 0; row < active.length; row++) {
            int free = fill ? totals[row] - Arrays.stream(active[row]).sum() : 0;
            for (int worker = 0; worker < active[row].length; worker++) {
                int keep = Math.min(active[row][worker], quotas[row][worker]);
                int add = Math.min(free, quotas[row][worker] - keep);
                retained[row][worker] = keep + add;
                free -= add;
            }
            assertEquals(0, free);
        }
        assertEquals(0, moves(retained, compute(totals, retained)));
    }

    // This oracle uses the two spread constraints directly, independent of the flow construction.
    private static boolean balanced(int[] totals, int[][] matrix) {
        int[] loads = new int[matrix[0].length];
        for (int row = 0; row < matrix.length; row++) {
            IntSummaryStatistics stats = Arrays.stream(matrix[row]).summaryStatistics();
            if (stats.getSum() != totals[row] || stats.getMax() - stats.getMin() > 1) {
                return false;
            }
            for (int worker = 0; worker < loads.length; worker++) {
                loads[worker] += matrix[row][worker];
            }
        }
        IntSummaryStatistics stats = Arrays.stream(loads).summaryStatistics();
        return stats.getMax() - stats.getMin() <= 1;
    }

    private static List<int[][]> placements(int[] totals, int workers) {
        List<int[][]> result = new ArrayList<>();
        result.add(new int[totals.length][]);
        for (int row = 0; row < totals.length; row++) {
            List<int[][]> expanded = new ArrayList<>();
            for (int[] counts : tuples(workers, totals[row])) {
                if (Arrays.stream(counts).sum() <= totals[row]) {
                    for (int[][] prefix : result) {
                        int[][] placement = prefix.clone();
                        placement[row] = counts;
                        expanded.add(placement);
                    }
                }
            }
            result = expanded;
        }
        return result;
    }

    private static List<int[]> tuples(int size, int max) {
        List<int[]> result = new ArrayList<>();
        int combinations = 1;
        for (int i = 0; i < size; i++) {
            combinations *= max + 1;
        }
        for (int value = 0; value < combinations; value++) {
            int[] tuple = new int[size];
            int remaining = value;
            for (int i = 0; i < size; i++) {
                tuple[i] = remaining % (max + 1);
                remaining /= max + 1;
            }
            result.add(tuple);
        }
        return result;
    }
}
