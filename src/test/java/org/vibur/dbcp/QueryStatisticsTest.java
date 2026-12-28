/**
 * Copyright 2026 Simeon Malchev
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

package org.vibur.dbcp;

import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.jupiter.api.Test;
import org.vibur.dbcp.pool.DefaultHook;
import org.vibur.dbcp.pool.QueryStatistics;
import org.vibur.dbcp.util.SimpleDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class QueryStatisticsTest {

    @Test
    public void testEmptyAccumulateCombineAndReset() {
        var stats = new QueryStatistics();
        assertEquals(0L, stats.getQueriesCount());
        assertEquals(0L, stats.getExceptionsCount());
        assertEquals(Duration.ZERO, stats.getSum());
        assertEquals(Duration.ZERO, stats.getMin());
        assertEquals(Duration.ZERO, stats.getMax());
        assertEquals(0.0d, stats.getAverage());
        assertTrue(stats.toString().contains("min = 0.000000 ms"));
        assertTrue(stats.toString().contains("max = 0.000000 ms"));

        stats.accept(100L);
        stats.accept(300L);
        stats.incrementExceptions();

        assertEquals(2L, stats.getQueriesCount());
        assertEquals(1L, stats.getExceptionsCount());
        assertEquals(400L, stats.getSum().toNanos());
        assertEquals(100L, stats.getMin().toNanos());
        assertEquals(300L, stats.getMax().toNanos());
        assertEquals(200.0d, stats.getAverage());

        // Combining an empty QueryStatistics does not corrupt min/max:
        stats.combine(new QueryStatistics());
        assertEquals(100L, stats.getMin().toNanos());
        assertEquals(300L, stats.getMax().toNanos());

        var other = new QueryStatistics();
        other.accept(50L);
        other.accept(550L);
        other.incrementExceptions();
        stats.combine(other);

        assertEquals(4L, stats.getQueriesCount());
        assertEquals(2L, stats.getExceptionsCount());
        assertEquals(1000L, stats.getSum().toNanos());
        assertEquals(50L, stats.getMin().toNanos());
        assertEquals(550L, stats.getMax().toNanos());
        assertEquals(250.0d, stats.getAverage());

        stats.reset();
        assertEquals(0L, stats.getQueriesCount());
        assertEquals(0L, stats.getExceptionsCount());
        assertEquals(Duration.ZERO, stats.getSum());
        assertEquals(Duration.ZERO, stats.getMin());
        assertEquals(Duration.ZERO, stats.getMax());
        assertEquals(0.0d, stats.getAverage());
    }

    @Test
    public void testConcurrentMinMaxAndSumIntegrity() throws Exception {
        var threads = 8;
        var perThread = 5_000;
        var stats = new QueryStatistics();
        var startGate = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(threads);
        try {
            var futures = new ArrayList<Future<?>>(threads);
            for (var t = 0; t < threads; t++) {
                var threadId = t;
                futures.add(pool.submit(() -> {
                    try {
                        startGate.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (var i = 1; i <= perThread; i++) {
                        // Global min = 1 (threadId == 0, i == 1), global max = threads * perThread
                        var value = (long) threadId * perThread + i;
                        stats.accept(value);
                    }
                }));
            }
            startGate.countDown();
            for (var f : futures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }

        long totalCount = (long) threads * perThread;
        long expectedSum = totalCount * (totalCount + 1) / 2;
        assertEquals(totalCount, stats.getQueriesCount());
        assertEquals(expectedSum, stats.getSum().toNanos());
        assertEquals(1L, stats.getMin().toNanos());
        assertEquals(totalCount, stats.getMax().toNanos());
    }

    @Test
    public void testToStringUsesRootLocaleUnderCommaDecimalLocale() {
        var previousLocale = Locale.getDefault();
        Locale.setDefault(Locale.GERMANY);
        try {
            var stats = new QueryStatistics();
            stats.accept(1_500_000L);
            var formatted = stats.toString();
            assertTrue(formatted.contains("sum = 1.500000 ms"), formatted);
            assertTrue(formatted.contains("min = 1.500000 ms"), formatted);
            assertTrue(formatted.contains("average = 1.500000 ms"), formatted);
            assertTrue(formatted.contains("max = 1.500000 ms"), formatted);
        } finally {
            Locale.setDefault(previousLocale);
        }
    }

    @Test
    public void testCollectQueryStatisticsWhenInfoLoggingDisabledWithoutFalseWarnLogs() throws Exception {
        var hookLogger = Logger.getLogger(DefaultHook.class);
        var previousLevel = hookLogger.getLevel();
        var loggedEvents = new ArrayList<LoggingEvent>();
        var appender = new AppenderSkeleton() {
            @Override
            protected void append(LoggingEvent event) {
                loggedEvents.add(event);
            }

            @Override
            public void close() {
            }

            @Override
            public boolean requiresLayout() {
                return false;
            }
        };
        hookLogger.addAppender(appender);
        hookLogger.setLevel(Level.WARN); // INFO disabled, WARN enabled

        var rawConn = mock(Connection.class);
        var okStmt = mock(PreparedStatement.class);
        var failStmt = mock(PreparedStatement.class);
        when(rawConn.isValid(anyInt())).thenReturn(true);
        when(rawConn.prepareStatement("SELECT 1")).thenReturn(okStmt);
        when(rawConn.prepareStatement("SELECT FAIL")).thenReturn(failStmt);
        when(okStmt.executeUpdate()).thenReturn(1);
        doThrow(new SQLException("boom", "42000")).when(failStmt).executeUpdate();

        var ds = new ViburDBCPDataSource();
        ds.setExternalDataSource(new SimpleDataSource("jdbc:hsqldb:mem:sakila;shutdown=false") {
            @Override
            public Connection getConnection() {
                return rawConn;
            }

            @Override
            public Connection getConnection(String u, String p) {
                return rawConn;
            }
        });
        ds.setPoolInitialSize(1);
        ds.setPoolMaxSize(2);
        ds.setConnectionIdleLimitInSeconds(-1);
        ds.setEnableJMX(false);
        ds.setLogConnectionLongerThanMs(-1);
        ds.setLogQueryExecutionLongerThanMs(-1);
        ds.setLogLargeResultSet(-1);
        ds.setCollectQueryStatistics(1); // collect even with INFO disabled; must NOT emit false WARN logs
        ds.start();

        try {
            try (var conn = ds.getConnection();
                 var ps = conn.prepareStatement("SELECT 1")) {
                assertEquals(1, ps.executeUpdate());
                assertEquals(1, ps.executeUpdate());
            }
            try (var conn = ds.getConnection();
                 var ps = conn.prepareStatement("SELECT FAIL")) {
                assertThrows(SQLException.class, ps::executeUpdate);
            }

            var stats = ds.getQueryStatistics();
            assertEquals(3L, stats.getQueriesCount());
            assertEquals(1L, stats.getExceptionsCount());
            assertEquals(0, loggedEvents.size());
        } finally {
            ds.close();
            hookLogger.setLevel(previousLevel);
            hookLogger.removeAppender(appender);
        }
    }
}
