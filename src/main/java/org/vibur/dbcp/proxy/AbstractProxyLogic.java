/**
 * Copyright 2013-2026 Simeon Malchev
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

package org.vibur.dbcp.proxy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.vibur.dbcp.ViburConfig;
import org.vibur.dbcp.ViburDBCPException;
import org.vibur.dbcp.pool.Hook;
import org.vibur.dbcp.pool.HookHolder.InvocationHooksAccessor;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.util.Arrays;

import static org.vibur.dbcp.ViburConfig.SQLSTATE_OBJECT_CLOSED_ERROR;
import static org.vibur.dbcp.ViburConfig.SQLSTATE_WRAPPER_ERROR;
import static org.vibur.dbcp.util.ViburUtils.getPoolName;

/**
 * Shared, dispatch-agnostic proxy state, closed-state lifecycle, {@link java.sql.Wrapper} support,
 * hook entry checks, and exception handling common to both Java 10 and Java 24+.
 *
 * @author Simeon Malchev
 * @param <T> the type of the underlying raw JDBC object being proxied
 */
abstract class AbstractProxyLogic<T> {

    private static final Logger logger = LoggerFactory.getLogger(AbstractProxyLogic.class);

    private static final VarHandle CLOSED;
    static {
        try {
            CLOSED = MethodHandles.lookup().findVarHandle(AbstractProxyLogic.class, "closed", boolean.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /** The real (raw) object being proxied (e.g. underlying JDBC Connection, Statement, ResultSet). */
    final T target;
    final ViburConfig config;
    private final Hook.MethodInvocation[] onMethodInvocation;
    private final ParentConnection parentConnection;

    private volatile boolean closed = false;
    final boolean traceEntry;
    final boolean slowEntry;

    AbstractProxyLogic(T target, ViburConfig config) {
        this(target, config, null);
    }

    AbstractProxyLogic(T target, ViburConfig config, ParentConnection parentConnection) {
        assert target != null;
        assert config != null;
        assert parentConnection != null || this instanceof ParentConnection;
        this.target = target;
        this.config = config;
        this.onMethodInvocation = ((InvocationHooksAccessor) config.getInvocationHooks()).onMethodInvocation();
        this.parentConnection = parentConnection != null ? parentConnection : (ParentConnection) this;
        this.traceEntry = logger.isTraceEnabled();
        this.slowEntry = this.onMethodInvocation.length > 0 || this.traceEntry;
    }

    final void traceCall(Method method, Object[] args) {
        if (logger.isTraceEnabled()) {
            logger.trace("Calling {} with args {} on {}", method, Arrays.toString(args), target);
        }
    }

    final void restrictedEntry() throws SQLException {
        if (closed) {
            throw closedException();
        }
        onRestrictedAccess();
    }

    final boolean restrictedEntry(Object proxy, Method method, Object[] args) throws SQLException {
        if (closed) {
            throw closedException();
        }
        for (var hook : onMethodInvocation) {
            hook.on(proxy, method, args);
        }
        onRestrictedAccess();
        return onMethodInvocation.length > 0;
    }

    void onRestrictedAccess() {
    }

    final boolean isDebugEnabled() {
        return logger.isDebugEnabled();
    }

    private SQLException closedException() {
        return new SQLException(target.getClass().getName() + " is closed.", SQLSTATE_OBJECT_CLOSED_ERROR);
    }

    final SQLException handleException(Method method, Object[] args, Throwable cause) {
        if (logger.isDebugEnabled()) {
            logger.debug("Pool {}, the invocation of {} with args {} on {} threw:",
                    getPoolName(config), method, Arrays.toString(args), target, cause);
        }

        if (cause instanceof SQLException) {
            var sqlException = (SQLException) cause;
            parentConnection.addException(sqlException);
            return sqlException;
        }
        if (cause instanceof RuntimeException) {
            throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }

        throw unexpectedException(cause);
    }

    static ViburDBCPException unexpectedException(Throwable cause) {
        logger.error("Unexpected exception cause", cause);
        return new ViburDBCPException(cause);
    }

    final boolean markClosed() {
        return !(boolean) CLOSED.getAndSet(this, true);
    }

    final boolean isMarkedClosed() {
        return closed;
    }

    final ParentConnection getParentConnection() {
        return parentConnection;
    }

    final Object doUnwrap(Class<?> iface) throws SQLException {
        if (doIsWrapperFor(iface)) {
            return target;
        }
        throw new SQLException("Not a wrapper or unwrapping is disabled for " + iface, SQLSTATE_WRAPPER_ERROR);
    }

    final boolean doIsWrapperFor(Class<?> iface) {
        return config.isAllowUnwrapping() && iface.isInstance(target);
    }

    @Override
    public final boolean equals(Object obj) {
        return this == obj;
    }

    @Override
    public final int hashCode() {
        return System.identityHashCode(this);
    }

    @Override
    public final String toString() {
        return "Vibur proxy for: " + target;
    }
}
