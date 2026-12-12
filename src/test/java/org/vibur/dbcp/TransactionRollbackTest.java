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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.vibur.dbcp.util.SimpleDataSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Tests for transaction rollback and auto-commit restoration on connection close (Issue #16).
 */
@SuppressWarnings("resource")
public class TransactionRollbackTest extends AbstractDataSourceTest {

    private static final String HANDLER_LOGGER_NAME = "org.vibur.dbcp.proxy.ConnectionInvocationHandler";

    private final List<LoggingEvent> errorEvents = new ArrayList<>();
    private AppenderSkeleton errorAppender;

    @BeforeEach
    public void setUpWorkTableAndLogger() throws Exception {
        var props = loadProperties();
        try (var conn = DriverManager.getConnection(
                props.getProperty("jdbcUrl"), props.getProperty("username"), props.getProperty("password"));
             var stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE tx_work IF EXISTS");
            stmt.execute("CREATE TABLE tx_work (id INT PRIMARY KEY)");
        }

        errorEvents.clear();
        errorAppender = new AppenderSkeleton() {
            @Override
            protected void append(LoggingEvent event) {
                if (event.getLevel().isGreaterOrEqual(Level.ERROR)) {
                    errorEvents.add(event);
                }
            }

            @Override
            public void close() {
            }

            @Override
            public boolean requiresLayout() {
                return false;
            }
        };
        Logger.getLogger(HANDLER_LOGGER_NAME).addAppender(errorAppender);
    }

    @AfterEach
    public void removeLoggerAppender() {
        if (errorAppender != null) {
            Logger.getLogger(HANDLER_LOGGER_NAME).removeAppender(errorAppender);
        }
    }

    @Test
    public void testAbandonedTransactionIsRolledBackAndAutoCommitRestored() throws SQLException {
        var ds = createSingleConnectionPool();

        Connection raw1;
        try (var conn = ds.getConnection()) {
            raw1 = conn.unwrap(Connection.class);
            assertTrue(conn.getAutoCommit());
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            }
            assertEquals(1, countRows(conn));
            // close() without commit() or rollback()
        }

        assertEquals(1, errorEvents.size());
        assertTrue(errorEvents.get(0).getRenderedMessage().contains("without a subsequent JDBC commit() or rollback(); rolling back."));

        try (var conn = ds.getConnection()) {
            assertSame(raw1, conn.unwrap(Connection.class));
            assertTrue(conn.getAutoCommit());
            assertEquals(0, countRows(conn));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"updateRow", "insertRow", "deleteRow"})
    public void testAbandonedResultSetWriteIsRolledBack(String operation) throws SQLException {
        var ds = createSingleConnectionPool();
        try (var conn = ds.getConnection();
             var stmt = conn.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_UPDATABLE,
                     ResultSet.HOLD_CURSORS_OVER_COMMIT)) {
            stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            try (var rs = stmt.executeQuery("SELECT id FROM tx_work FOR UPDATE")) {
                assertTrue(rs.next());
                conn.setAutoCommit(false);
                switch (operation) {
                    case "updateRow":
                        rs.updateInt(1, 2);
                        rs.updateRow();
                        break;
                    case "insertRow":
                        rs.moveToInsertRow();
                        rs.updateInt(1, 2);
                        rs.insertRow();
                        break;
                    case "deleteRow":
                        rs.deleteRow();
                        break;
                    default:
                        throw new AssertionError(operation);
                }
            }
        }

        try (var observer = DriverManager.getConnection(ds.getJdbcUrl(), ds.getUsername(), ds.getPassword());
             var stmt = observer.createStatement();
             var rs = stmt.executeQuery("SELECT id FROM tx_work")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertFalse(rs.next());
        }
        assertEquals(1, errorEvents.size());
    }

    @Test
    public void testAbandonedTransactionWithResetDefaultsAfterUseDoesNotCommit() throws SQLException {
        var ds = createDataSourceNotStarted();
        ds.setPoolInitialSize(1);
        ds.setPoolMaxSize(1);
        ds.setResetDefaultsAfterUse(true);
        ds.setDefaultAutoCommit(true);
        ds.start();

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            }
            // close() without commit() or rollback() - must roll back, not implicitly commit via setAutoCommit(true)
        }

        assertEquals(1, errorEvents.size());

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
            assertEquals(0, countRows(conn));
        }
    }

    @Test
    public void testCleanCommitRestoresAutoCommitWithoutRollbackOrErrorLog() throws Exception {
        var spiedRawRef = new AtomicReference<Connection>();
        var ds = createSingleConnectionPoolWithSpiedRawConnection(spiedRawRef);

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            }
            conn.commit();
        }

        assertEquals(0, errorEvents.size());
        var spiedRaw = spiedRawRef.get();
        verify(spiedRaw, never()).rollback();
        verify(spiedRaw, times(1)).setAutoCommit(false);
        verify(spiedRaw, times(1)).setAutoCommit(true);

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
            assertEquals(1, countRows(conn));
        }
    }

    @Test
    public void testSetAutoCommitFalseWithoutSqlExecutionRestoresAutoCommitWithoutRollbackOrErrorLog() throws Exception {
        var spiedRawRef = new AtomicReference<Connection>();
        var ds = createSingleConnectionPoolWithSpiedRawConnection(spiedRawRef);

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
        }

        assertEquals(0, errorEvents.size());
        var spiedRaw = spiedRawRef.get();
        verify(spiedRaw, never()).rollback();
        verify(spiedRaw, times(1)).setAutoCommit(true);

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
        }
    }

    @Test
    public void testSecondTransactionAbandonedAfterFirstCommitIsRolledBack() throws SQLException {
        var ds = createSingleConnectionPool();

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
                conn.commit();

                // Second transaction on same connection without another setAutoCommit(false):
                stmt.executeUpdate("INSERT INTO tx_work VALUES (2)");
            }
            // close() without second commit()
        }

        assertEquals(1, errorEvents.size());

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
            assertEquals(1, countRows(conn));
        }
    }

    @Test
    public void testRollbackToSavepointDoesNotClearTransactionInProgress() throws SQLException {
        var ds = createSingleConnectionPool();

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
                var sp = conn.setSavepoint("sp1");
                stmt.executeUpdate("INSERT INTO tx_work VALUES (2)");
                conn.rollback(sp);
            }
            // Work before savepoint is still uncommitted; close() must roll it back
        }

        assertEquals(1, errorEvents.size());

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
            assertEquals(0, countRows(conn));
        }
    }

    @Test
    public void testSetAutoCommitTrueMidTransactionCommitsAndClearsTransactionInProgress() throws Exception {
        var spiedRawRef = new AtomicReference<Connection>();
        var ds = createSingleConnectionPoolWithSpiedRawConnection(spiedRawRef);

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            }
            conn.setAutoCommit(true); // JDBC contract: implicitly commits active transaction
        }

        assertEquals(0, errorEvents.size());
        verify(spiedRawRef.get(), never()).rollback();

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
            assertEquals(1, countRows(conn));
        }
    }

    @Test
    public void testDefaultAutoCommitFalseRollsBackAndPreservesFalseMode() throws SQLException {
        var ds = createDataSourceNotStarted();
        ds.setPoolInitialSize(1);
        ds.setPoolMaxSize(1);
        ds.setDefaultAutoCommit(false);
        ds.start();

        try (var conn = ds.getConnection()) {
            assertFalse(conn.getAutoCommit());
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            }
            // close() without commit() or rollback()
        }

        assertEquals(1, errorEvents.size());

        try (var conn = ds.getConnection()) {
            assertFalse(conn.getAutoCommit());
            assertEquals(0, countRows(conn));
            conn.commit();
            conn.setAutoCommit(true);
        }

        try (var conn = ds.getConnection()) {
            assertFalse(conn.getAutoCommit());
        }
    }

    @Test
    public void testRollbackAfterUseDisabledViaProperties() throws Exception {
        var props = loadProperties();
        var dsProps = new Properties();
        dsProps.setProperty("jdbcUrl", props.getProperty("jdbcUrl"));
        dsProps.setProperty("username", props.getProperty("username"));
        dsProps.setProperty("password", props.getProperty("password"));
        dsProps.setProperty("poolInitialSize", "1");
        dsProps.setProperty("poolMaxSize", "1");
        dsProps.setProperty("rollbackAfterUse", "false");

        try (var ds = new ViburDBCPDataSource(dsProps)) {
            assertFalse(ds.isRollbackAfterUse());
            ds.start();

            try (var conn = ds.getConnection()) {
                conn.setAutoCommit(false);
                try (var stmt = conn.createStatement()) {
                    stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
                }
            }

            assertEquals(0, errorEvents.size());

            try (var conn = ds.getConnection()) {
                assertFalse(conn.getAutoCommit());
                assertEquals(1, countRows(conn));
                conn.rollback();
                conn.setAutoCommit(true);
            }
        }
    }

    @Test
    public void testBestEffortRollbackBeforeDestroyOnSqlException() throws Exception {
        var spiedRawRef = new AtomicReference<Connection>();
        var ds = createSingleConnectionPoolWithSpiedRawConnection(spiedRawRef);

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
                assertThrows(SQLException.class, () -> stmt.executeUpdate("INSERT INTO nonexistent_table VALUES (1)"));
            }
        }

        var spiedRaw = spiedRawRef.get();
        var inOrder = inOrder(spiedRaw);
        inOrder.verify(spiedRaw).rollback();
        inOrder.verify(spiedRaw).close();
        assertTrue(spiedRaw.isClosed());
        assertEquals(0, ds.getPool().remainingCreated());

        try (var conn = ds.getConnection()) {
            assertTrue(conn.getAutoCommit());
            assertEquals(0, countRows(conn));
        }
    }

    @Test
    public void testFailedRollbackDestroysPhysicalConnection() throws Exception {
        var spiedRawRef = new AtomicReference<Connection>();
        var ds = createSingleConnectionPoolWithSpiedRawConnection(spiedRawRef);
        var spiedRaw = spiedRawRef.get();
        doThrow(new SQLException("simulated rollback failure")).when(spiedRaw).rollback();

        try (var conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            try (var stmt = conn.createStatement()) {
                stmt.executeUpdate("INSERT INTO tx_work VALUES (1)");
            }
        }

        assertEquals(1, errorEvents.size());
        assertTrue(spiedRaw.isClosed());
        assertEquals(0, ds.getPool().remainingCreated());
    }

    private ViburDBCPDataSource createSingleConnectionPool() {
        var ds = createDataSourceNotStarted();
        ds.setPoolInitialSize(1);
        ds.setPoolMaxSize(1);
        ds.start();
        return ds;
    }

    private ViburDBCPDataSource createSingleConnectionPoolWithSpiedRawConnection(AtomicReference<Connection> spiedRawRef) throws Exception {
        var props = loadProperties();
        var ds = createDataSourceNotStarted();
        ds.setJdbcUrl(null);
        ds.setExternalDataSource(new SimpleDataSource(props.getProperty("jdbcUrl")) {
            @Override
            public Connection getConnection(String username, String password) throws SQLException {
                var realConn = super.getConnection(username, password);
                if (spiedRawRef.get() == null) {
                    var spied = mock(Connection.class, delegatesTo(realConn));
                    spiedRawRef.set(spied);
                    return spied;
                }
                return realConn;
            }
        });
        ds.setPoolInitialSize(1);
        ds.setPoolMaxSize(1);
        ds.start();
        return ds;
    }

    private static int countRows(Connection conn) throws SQLException {
        try (var stmt = conn.createStatement();
             var rs = stmt.executeQuery("SELECT COUNT(*) FROM tx_work")) {
            assertTrue(rs.next());
            return rs.getInt(1);
        }
    }
}
