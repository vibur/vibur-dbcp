/**
 * Copyright 2025-2026 Simeon Malchev
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.vibur.dbcp.pool;

import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongConsumer;

/**
 * Concurrent query execution statistics backed by {@link LongAdder} and {@link AtomicLong}.
 *
 * <p>Updates ({@link #accept(long)} and {@link #incrementExceptions()}) are lock-free and thread-safe under high
 * concurrency. Multi-field operations ({@link #reset()}, {@link #combine(QueryStatistics)}, {@link #getAverage()},
 * and {@link #toString()}) are <em>not</em> atomic snapshots across concurrent writers; callers requiring exact
 * point-in-time results during {@code reset()} or {@code combine(other)} should ensure writers on the affected
 * instance(s) are quiescent.
 */
public class QueryStatistics implements LongConsumer {

    private final LongAdder exceptionsCount = new LongAdder();
    private final AtomicLong queriesCount = new AtomicLong(0);
    private final LongAdder nanoSum = new LongAdder();
    private final AtomicLong nanoMin = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong nanoMax = new AtomicLong(Long.MIN_VALUE);

    /**
     * Records a new query execution time represented in <i>nanoseconds</i> into the statistics.
     *
     * @param nanoTime the query execution time in nanoseconds
     */
    @Override
    public void accept(long nanoTime) {
        recordExecution(nanoTime);
    }

    long recordExecution(long nanoTime) {
        nanoSum.add(nanoTime);
        updateMin(nanoTime);
        updateMax(nanoTime);
        return queriesCount.incrementAndGet();
    }

    private void updateMin(long nanoTime) {
        long min;
        while (nanoTime < (min = nanoMin.get()) && !nanoMin.compareAndSet(min, nanoTime)) {
            // retry CAS on contention
        }
    }

    private void updateMax(long nanoTime) {
        long max;
        while (nanoTime > (max = nanoMax.get()) && !nanoMax.compareAndSet(max, nanoTime)) {
            // retry CAS on contention
        }
    }

    /**
     * Increments the currently recorded number of exceptions.
     */
    public void incrementExceptions() {
        exceptionsCount.increment();
    }

    /**
     * Combines the state of another {@code QueryStatistics} into this one.
     *
     * <p>Note: this operation is not an atomic snapshot if concurrent threads are actively updating {@code other}
     * (or resetting {@code this}); writers on {@code other} should be inactive if exact results are required.
     *
     * @param other another {@code QueryStatistics}
     * @throws NullPointerException if {@code other} is null
     */
    public void combine(QueryStatistics other) {
        var otherExceptions = other.exceptionsCount.sum();
        if (otherExceptions != 0) {
            exceptionsCount.add(otherExceptions);
        }
        var otherQueries = other.queriesCount.get();
        if (otherQueries > 0) {
            nanoSum.add(other.nanoSum.sum());
            var otherMin = other.nanoMin.get();
            if (otherMin != Long.MAX_VALUE) {
                updateMin(otherMin);
            }
            var otherMax = other.nanoMax.get();
            if (otherMax != Long.MIN_VALUE) {
                updateMax(otherMax);
            }
            queriesCount.addAndGet(otherQueries);
        }
    }

    /**
     * Resets the statistics to their initial values.
     *
     * <p>Note: this operation resets each underlying counter sequentially without locking; concurrent writers
     * should be inactive during {@code reset()} if exact post-reset consistency across fields is required.
     */
    public void reset() {
        exceptionsCount.reset();
        queriesCount.set(0);
        nanoSum.reset();
        nanoMin.set(Long.MAX_VALUE);
        nanoMax.set(Long.MIN_VALUE);
    }

    /**
     * @return the count of exceptions collected in the statistics
     */
    public long getExceptionsCount() {
        return exceptionsCount.sum();
    }

    /**
     * @return the count of queries collected in the statistics
     */
    public long getQueriesCount() {
        return queriesCount.get();
    }

    /**
     * @return the total execution time of all queries collected in the statistics
     */
    public Duration getSum() {
        return Duration.ofNanos(nanoSum.sum());
    }

    /**
     * @return the minimum execution time from all queries collected in the statistics, or {@link Duration#ZERO} if empty
     */
    public Duration getMin() {
        return Duration.ofNanos(minNanos());
    }

    /**
     * @return the maximum execution time from all queries collected in the statistics, or {@link Duration#ZERO} if empty
     */
    public Duration getMax() {
        return Duration.ofNanos(maxNanos());
    }

    /**
     * @return the arithmetic mean of all query execution times in <i>nanoseconds</i>, or zero if no values have been recorded
     */
    public double getAverage() {
        var count = queriesCount.get();
        return count > 0 ? (double) nanoSum.sum() / count : 0.0d;
    }

    private long minNanos() {
        var min = nanoMin.get();
        return min != Long.MAX_VALUE ? min : 0L;
    }

    private long maxNanos() {
        var max = nanoMax.get();
        return max != Long.MIN_VALUE ? max : 0L;
    }

    @Override
    public String toString() {
        var count = queriesCount.get();
        var sum = nanoSum.sum();
        var avg = count > 0 ? (double) sum / count : 0.0d;
        return String.format(Locale.ROOT,
                "{exceptions = %d, queries = %d, sum = %f ms, min = %f ms, average = %f ms, max = %f ms}",
                exceptionsCount.sum(), count,
                sum * 1e-6,
                minNanos() * 1e-6,
                avg * 1e-6,
                maxNanos() * 1e-6);
    }
}
