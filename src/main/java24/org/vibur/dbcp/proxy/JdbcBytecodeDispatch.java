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

package org.vibur.dbcp.proxy;

import org.vibur.dbcp.ViburConfig;
import org.vibur.dbcp.ViburDBCPException;
import org.vibur.dbcp.pool.ConnHolder;
import org.vibur.dbcp.pool.PoolOperations;
import org.vibur.dbcp.stcache.StatementCache;
import org.vibur.dbcp.stcache.StatementHolder;

import java.lang.classfile.ClassFile;
import java.lang.classfile.CodeBuilder;
import java.lang.classfile.Opcode;
import java.lang.classfile.TypeKind;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

import static java.lang.classfile.ClassFile.ACC_FINAL;
import static java.lang.classfile.ClassFile.ACC_PUBLIC;
import static java.lang.classfile.ClassFile.ACC_SUPER;
import static java.lang.classfile.ClassFile.JAVA_24_VERSION;

/**
 * Generates direct, reflection-free JDBC proxy classes ({@code *BytecodeProxy}) at class initialization
 * time using the Java 24+ Class-File API ({@link java.lang.classfile.ClassFile}).
 *
 * <p>Six concrete proxy classes are generated once per JVM lifetime — one for each proxied JDBC interface
 * ({@link Connection}, {@link Statement}, {@link PreparedStatement}, {@link CallableStatement},
 * {@link DatabaseMetaData}, and {@link ResultSet}). Each generated class directly extends the corresponding
 * shared {@code *ProxyLogic} class ({@link ConnectionProxyLogic}, {@link StatementProxyLogic},
 * {@link ChildObjectProxyLogic}, or {@link ResultSetProxyLogic}), keeping a single source of truth for proxy
 * state, lifecycle, caching, hooks, and exception handling while eliminating {@link java.lang.reflect.Proxy}
 * wrapper instances, per-call {@code Object[]} argument boxing, and reflective {@code Method.invoke} dispatch.
 *
 * <p>Hot-path invocations validate proxy state via precomputed boolean flags ({@code slowEntry},
 * {@code traceEntry}, {@code logSqlQueryParams}, {@code hasExecutionHooks}) and invoke the underlying JDBC
 * driver directly via {@code invokeinterface} with unboxed JVM stack arguments. Cold paths that require a
 * {@link Method} reference (such as user invocation/execution hooks, {@link StatementCache} keys, or
 * {@code TRACE}/{@code DEBUG} logging) embed compact integer {@code (tableId, methodIdx)} constants in the
 * bytecode and lazily resolve the cached {@link Method} from {@link #METHOD_TABLES}.
 *
 * @author Simeon Malchev
 */
@SuppressWarnings("StringEquality")
final class JdbcBytecodeDispatch {

    private static final MethodHandles.Lookup LOOKUP = MethodHandles.lookup();

    private static final int TABLE_CONNECTION = 0;
    private static final int TABLE_STATEMENT = 1;
    private static final int TABLE_PREPARED_STATEMENT = 2;
    private static final int TABLE_CALLABLE_STATEMENT = 3;
    private static final int TABLE_DATABASE_METADATA = 4;
    private static final int TABLE_RESULT_SET = 5;

    /** Indexed {@link Method} lookup tables per generated proxy type ({@code TABLE_*}), used lazily on cold paths. */
    private static final Method[][] METHOD_TABLES = new Method[6][];
    /** Cached {@code Statement.execute*} methods and spreader {@link MethodHandle}s of signature {@code (Statement, Object[])Object}. */
    private static final Method[][] EXEC_METHODS = new Method[6][];
    private static final MethodHandle[][] EXEC_HANDLES = new MethodHandle[6][];

    /** Cached {@code Connection.prepareStatement} and {@code prepareCall} methods and spreader handles for cache misses. */
    private static final Method[] CONN_PREPARE_METHODS;
    private static final MethodHandle[] CONN_PREPARE_HANDLES;

    private static final ClassDesc CD_BYTECODE_DISPATCH = cd(JdbcBytecodeDispatch.class);
    private static final ClassDesc CD_ABSTRACT_LOGIC = cd(AbstractProxyLogic.class);
    private static final ClassDesc CD_CHILD_LOGIC = cd(ChildObjectProxyLogic.class);
    private static final ClassDesc CD_CONN_LOGIC = cd(ConnectionProxyLogic.class);
    private static final ClassDesc CD_STMT_LOGIC = cd(StatementProxyLogic.class);
    private static final ClassDesc CD_RS_LOGIC = cd(ResultSetProxyLogic.class);

    private static final ClassDesc CD_METHOD = cd(Method.class);
    private static final ClassDesc CD_CONNECTION = cd(Connection.class);
    private static final ClassDesc CD_STATEMENT = cd(Statement.class);
    private static final ClassDesc CD_PREPARED_STATEMENT = cd(PreparedStatement.class);
    private static final ClassDesc CD_CALLABLE_STATEMENT = cd(CallableStatement.class);
    private static final ClassDesc CD_DATABASE_METADATA = cd(DatabaseMetaData.class);
    private static final ClassDesc CD_RESULT_SET = cd(ResultSet.class);
    private static final ClassDesc CD_STATEMENT_CACHE = cd(StatementCache.class);
    private static final ClassDesc CD_SQL_EXCEPTION = cd(SQLException.class);
    private static final ClassDesc CD_EXECUTOR = cd(Executor.class);
    private static final ClassDesc CD_OBJECT_ARRAY = ConstantDescs.CD_Object.arrayType();

    private static final MethodTypeDesc MTD_VOID = ConstantDescs.MTD_void;
    private static final MethodTypeDesc MTD_BOOLEAN = MethodTypeDesc.of(ConstantDescs.CD_boolean);
    private static final MethodTypeDesc MTD_INT_VOID = MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_int);
    private static final MethodTypeDesc MTD_BOOL_VOID = MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_boolean);
    private static final MethodTypeDesc MTD_INT_BOOLEAN = MethodTypeDesc.of(ConstantDescs.CD_boolean, ConstantDescs.CD_int);
    private static final MethodTypeDesc MTD_OBJ = MethodTypeDesc.of(ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNWRAP = MethodTypeDesc.of(ConstantDescs.CD_Object, ConstantDescs.CD_Class);
    private static final MethodTypeDesc MTD_IS_WRAPPER = MethodTypeDesc.of(ConstantDescs.CD_boolean, ConstantDescs.CD_Class);
    private static final MethodTypeDesc MTD_STRING_VOID = MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_String);
    private static final MethodTypeDesc MTD_OBJ_ARRAY_VOID = MethodTypeDesc.of(ConstantDescs.CD_void, CD_OBJECT_ARRAY);

    private static final MethodTypeDesc MTD_NEW_STATEMENT = MethodTypeDesc.of(
            CD_PREPARED_STATEMENT, CD_METHOD, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_NEW_STATEMENT = MethodTypeDesc.of(
            CD_PREPARED_STATEMENT, CD_CONN_LOGIC, CD_METHOD, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_INVOKE_EXEC_TARGET = MethodTypeDesc.of(
            ConstantDescs.CD_Object, CD_METHOD, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_INVOKE_EXEC_TARGET = MethodTypeDesc.of(
            ConstantDescs.CD_Object, CD_STMT_LOGIC, ConstantDescs.CD_int, CD_METHOD, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_TRACE = MethodTypeDesc.of(
            ConstantDescs.CD_void, CD_ABSTRACT_LOGIC, ConstantDescs.CD_int, ConstantDescs.CD_int, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_SLOW_ENTRY = MethodTypeDesc.of(
            ConstantDescs.CD_boolean, CD_ABSTRACT_LOGIC, ConstantDescs.CD_int, ConstantDescs.CD_int, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_ABORT = MethodTypeDesc.of(
            ConstantDescs.CD_void, CD_CONN_LOGIC, ConstantDescs.CD_int, CD_EXECUTOR);
    private static final MethodTypeDesc MTD_DISPATCH_CACHED_PSTMT = MethodTypeDesc.of(
            CD_PREPARED_STATEMENT, CD_CONN_LOGIC, ConstantDescs.CD_int, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_CACHED_CSTMT = MethodTypeDesc.of(
            CD_CALLABLE_STATEMENT, CD_CONN_LOGIC, ConstantDescs.CD_int, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_EXEC_WITH_HOOKS = MethodTypeDesc.of(
            ConstantDescs.CD_Object, CD_STMT_LOGIC, ConstantDescs.CD_int, ConstantDescs.CD_int, CD_OBJECT_ARRAY);
    private static final MethodTypeDesc MTD_DISPATCH_HANDLE_EX = MethodTypeDesc.of(
            CD_SQL_EXCEPTION, CD_ABSTRACT_LOGIC, ConstantDescs.CD_int, ConstantDescs.CD_int,
            CD_OBJECT_ARRAY, ConstantDescs.CD_Throwable);
    private static final MethodTypeDesc MTD_DISPATCH_HANDLE_DIRECT_EXEC_EX = MethodTypeDesc.of(
            CD_SQL_EXCEPTION, CD_STMT_LOGIC, ConstantDescs.CD_int, ConstantDescs.CD_int,
            CD_OBJECT_ARRAY, ConstantDescs.CD_Throwable);
    private static final MethodTypeDesc MTD_DISPATCH_CHECK_REF_ARG = MethodTypeDesc.of(
            ConstantDescs.CD_Object, ConstantDescs.CD_Class, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_BOOLEAN = MethodTypeDesc.of(ConstantDescs.CD_boolean, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_BYTE = MethodTypeDesc.of(ConstantDescs.CD_byte, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_SHORT = MethodTypeDesc.of(ConstantDescs.CD_short, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_CHAR = MethodTypeDesc.of(ConstantDescs.CD_char, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_INT = MethodTypeDesc.of(ConstantDescs.CD_int, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_LONG = MethodTypeDesc.of(ConstantDescs.CD_long, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_FLOAT = MethodTypeDesc.of(ConstantDescs.CD_float, ConstantDescs.CD_Object);
    private static final MethodTypeDesc MTD_UNBOX_DOUBLE = MethodTypeDesc.of(ConstantDescs.CD_double, ConstantDescs.CD_Object);

    private static final MethodTypeDesc MTD_WRAP_STMT = MethodTypeDesc.of(CD_STATEMENT, CD_CONNECTION, CD_STATEMENT);
    private static final MethodTypeDesc MTD_WRAP_PSTMT = MethodTypeDesc.of(
            CD_PREPARED_STATEMENT, CD_CONNECTION, CD_PREPARED_STATEMENT, ConstantDescs.CD_String);
    private static final MethodTypeDesc MTD_WRAP_CSTMT = MethodTypeDesc.of(
            CD_CALLABLE_STATEMENT, CD_CONNECTION, CD_CALLABLE_STATEMENT, ConstantDescs.CD_String);
    private static final MethodTypeDesc MTD_WRAP_META = MethodTypeDesc.of(
            CD_DATABASE_METADATA, CD_CONNECTION, CD_DATABASE_METADATA);
    private static final MethodTypeDesc MTD_WRAP_RS = MethodTypeDesc.of(CD_RESULT_SET, CD_STATEMENT, CD_RESULT_SET);

    /** Strongly-typed constructor {@link MethodHandle}s invoked via {@code invokeExact} by {@link Proxy}. */
    static final MethodHandle NEW_CONNECTION;
    static final MethodHandle NEW_STATEMENT;
    static final MethodHandle NEW_PREPARED_STATEMENT;
    static final MethodHandle NEW_CALLABLE_STATEMENT;
    static final MethodHandle NEW_DATABASE_METADATA;
    static final MethodHandle NEW_RESULT_SET;

    static {
        try {
            NEW_CONNECTION = generateProxy(
                    TABLE_CONNECTION,
                    "org/vibur/dbcp/proxy/ConnectionBytecodeProxy",
                    ConnectionProxyLogic.class,
                    Connection.class,
                    new Class<?>[]{Connection.class},
                    null, null,
                    ConnHolder.class, PoolOperations.class, ViburConfig.class);

            // Reuse the exact Method instances from METHOD_TABLES[TABLE_CONNECTION] so == hits on cache misses:
            var prepMethods = new ArrayList<Method>();
            var prepHandles = new ArrayList<MethodHandle>();
            for (var m : METHOD_TABLES[TABLE_CONNECTION]) {
                var n = m.getName(); // Method names are interned Strings
                if (n == "prepareStatement" || n == "prepareCall") {
                    prepMethods.add(m);
                    prepHandles.add(LOOKUP.unreflect(m)
                            .asSpreader(Object[].class, m.getParameterCount())
                            .asType(MethodType.methodType(PreparedStatement.class, Connection.class, Object[].class)));
                }
            }
            CONN_PREPARE_METHODS = prepMethods.toArray(Method[]::new);
            CONN_PREPARE_HANDLES = prepHandles.toArray(MethodHandle[]::new);

            NEW_STATEMENT = generateProxy(
                    TABLE_STATEMENT,
                    "org/vibur/dbcp/proxy/StatementBytecodeProxy",
                    StatementProxyLogic.class,
                    Statement.class,
                    new Class<?>[]{Statement.class},
                    "getConnection", CD_CONNECTION,
                    StatementHolder.class, StatementCache.class, Connection.class, ViburConfig.class, ParentConnection.class);

            NEW_PREPARED_STATEMENT = generateProxy(
                    TABLE_PREPARED_STATEMENT,
                    "org/vibur/dbcp/proxy/PreparedStatementBytecodeProxy",
                    StatementProxyLogic.class,
                    PreparedStatement.class,
                    new Class<?>[]{PreparedStatement.class},
                    "getConnection", CD_CONNECTION,
                    StatementHolder.class, StatementCache.class, Connection.class, ViburConfig.class, ParentConnection.class);

            NEW_CALLABLE_STATEMENT = generateProxy(
                    TABLE_CALLABLE_STATEMENT,
                    "org/vibur/dbcp/proxy/CallableStatementBytecodeProxy",
                    StatementProxyLogic.class,
                    CallableStatement.class,
                    new Class<?>[]{CallableStatement.class},
                    "getConnection", CD_CONNECTION,
                    StatementHolder.class, StatementCache.class, Connection.class, ViburConfig.class, ParentConnection.class);

            NEW_DATABASE_METADATA = generateProxy(
                    TABLE_DATABASE_METADATA,
                    "org/vibur/dbcp/proxy/DatabaseMetaDataBytecodeProxy",
                    ChildObjectProxyLogic.class,
                    DatabaseMetaData.class,
                    new Class<?>[]{DatabaseMetaData.class},
                    "getConnection", CD_CONNECTION,
                    Object.class, Object.class, ViburConfig.class, ParentConnection.class);

            NEW_RESULT_SET = generateProxy(
                    TABLE_RESULT_SET,
                    "org/vibur/dbcp/proxy/ResultSetBytecodeProxy",
                    ResultSetProxyLogic.class,
                    ResultSet.class,
                    new Class<?>[]{ResultSet.class},
                    "getStatement", CD_STATEMENT,
                    ResultSet.class, Statement.class, String.class, List.class, ViburConfig.class, ParentConnection.class);
        } catch (Throwable t) {
            throw new ExceptionInInitializerError(t);
        }
    }

    private JdbcBytecodeDispatch() { }

    //////// Runtime cold-path & hook bridges between generated bytecode and *ProxyLogic: ////////

    /**
     * Logs a {@code TRACE} entry for an unrestricted proxy method call by resolving its cached {@link Method}
     * from {@link #METHOD_TABLES} and delegating to {@link AbstractProxyLogic#traceCall(Method, Object[])}.
     */
    static void traceUnrestricted(AbstractProxyLogic<?> logic, int tableId, int methodIdx, Object[] args) {
        logic.traceCall(METHOD_TABLES[tableId][methodIdx], args);
    }

    /**
     * Executes the slow restricted entry path when {@code TRACE} logging or {@code MethodInvocation} hooks
     * are active, resolving the cached {@link Method} from {@link #METHOD_TABLES}.
     *
     * @return {@code true} if {@code MethodInvocation} hooks executed (so boxed arguments may have been mutated)
     */
    static boolean slowRestrictedEntry(AbstractProxyLogic<?> logic, int tableId, int methodIdx, Object[] args)
            throws SQLException {
        var method = METHOD_TABLES[tableId][methodIdx];
        if (logic.traceEntry) {
            logic.traceCall(method, args);
        }
        return logic.restrictedEntry(logic, method, args);
    }

    /**
     * Bridges {@code ConnectionBytecodeProxy#abort(Executor)} to
     * {@link ConnectionProxyLogic#processAbort(Executor, Method, Object[])}, resolving {@link Method} and boxing
     * {@code executor} only when {@code DEBUG} logging is enabled.
     */
    static void processAbort(ConnectionProxyLogic connLogic, int methodIdx, Executor executor) throws SQLException {
        var debug = connLogic.isDebugEnabled();
        connLogic.processAbort(executor,
                debug ? METHOD_TABLES[TABLE_CONNECTION][methodIdx] : null,
                debug ? new Object[]{executor} : null);
    }

    /**
     * Bridges {@code ConnectionBytecodeProxy} cached {@code prepareStatement} calls to
     * {@link ConnectionProxyLogic#prepareCachedStatement(Connection, Method, Object[])}.
     */
    static PreparedStatement prepareCachedStatement(ConnectionProxyLogic connLogic, int methodIdx, Object[] args)
            throws SQLException {
        return connLogic.prepareCachedStatement((Connection) connLogic, METHOD_TABLES[TABLE_CONNECTION][methodIdx], args);
    }

    /**
     * Bridges {@code ConnectionBytecodeProxy} cached {@code prepareCall} calls to
     * {@link ConnectionProxyLogic#prepareCachedCall(Connection, Method, Object[])}.
     */
    static CallableStatement prepareCachedCall(ConnectionProxyLogic connLogic, int methodIdx, Object[] args)
            throws SQLException {
        return connLogic.prepareCachedCall((Connection) connLogic, METHOD_TABLES[TABLE_CONNECTION][methodIdx], args);
    }

    /**
     * Callback invoked by {@code ConnectionBytecodeProxy#newStatement} on a {@link StatementCache} miss
     * to create the underlying raw {@link PreparedStatement} or {@link CallableStatement} without reflection.
     *
     * @param connLogic the active connection proxy logic holding the raw target {@link Connection}
     * @param method    the {@code prepareStatement} or {@code prepareCall} overload being prepared
     * @param args      the boxed preparation arguments stored in the cache key
     * @return the newly prepared raw JDBC statement
     * @throws SQLException if the underlying JDBC driver throws an exception
     */
    static PreparedStatement newStatement(ConnectionProxyLogic connLogic, Method method, Object[] args) throws SQLException {
        for (var i = 0; i < CONN_PREPARE_METHODS.length; i++) {
            var m = CONN_PREPARE_METHODS[i];
            if (m == method || m.equals(method)) {
                try {
                    return (PreparedStatement) CONN_PREPARE_HANDLES[i].invokeExact(connLogic.target, args);
                } catch (Throwable t) {
                    throw connLogic.handleException(method, args, t);
                }
            }
        }
        throw new ViburDBCPException("Unexpected method passed to newStatement() " + method);
    }

    /**
     * Bridges {@code *StatementBytecodeProxy} hooked {@code execute*} calls to
     * {@link StatementProxyLogic#executeWithHooks(Statement, Method, Object[])}.
     */
    static Object executeWithHooks(StatementProxyLogic stmtLogic, int tableId, int methodIdx, Object[] args)
            throws SQLException {
        return stmtLogic.executeWithHooks((Statement) stmtLogic, METHOD_TABLES[tableId][methodIdx], args);
    }

    /**
     * Terminal execution callback invoked by {@link StatementProxyLogic#executeWithHooks} at the end of a
     * {@code StatementExecution} hook chain. Dispatches via pre-adapted {@link #EXEC_HANDLES} when the hook
     * chain preserves the original {@link Method}, falling back to reflective invocation only if a custom
     * hook substitutes a different {@link Method}.
     *
     * @param stmtLogic the active statement proxy logic holding the raw target {@link Statement}
     * @param tableId   one of {@link #TABLE_STATEMENT}, {@link #TABLE_PREPARED_STATEMENT}, or {@link #TABLE_CALLABLE_STATEMENT}
     * @param method    the {@code execute*} method passed through the hook chain
     * @param args      the boxed execution arguments passed through the hook chain
     * @return the boxed result of the driver {@code execute*} call
     * @throws SQLException if the underlying JDBC driver throws an exception
     */
    static Object invokeExecuteTarget(StatementProxyLogic stmtLogic, int tableId,
                                      Method method, Object[] args) throws SQLException {
        try {
            var methods = EXEC_METHODS[tableId];
            var handles = EXEC_HANDLES[tableId];
            for (var i = 0; i < methods.length; i++) {
                if (methods[i] == method) {
                    return handles[i].invokeExact(stmtLogic.target, args);
                }
            }
            try {
                return method.invoke(stmtLogic.target, args);
            } catch (InvocationTargetException ite) {
                throw ite.getCause() != null ? ite.getCause() : ite;
            }
        } catch (Throwable t) {
            throw stmtLogic.handleException(method, args, t);
        }
    }

    /**
     * Bridges caught exceptions from generated proxy methods to
     * {@link AbstractProxyLogic#handleException(Method, Object[], Throwable)}, resolving the {@link Method}
     * from {@link #METHOD_TABLES} only when {@code DEBUG} logging is enabled.
     */
    static SQLException handleException(AbstractProxyLogic<?> logic, int tableId, int methodIdx,
                                        Object[] args, Throwable cause) {
        return logic.handleException(logic.isDebugEnabled() ? METHOD_TABLES[tableId][methodIdx] : null, args, cause);
    }

    /**
     * Bridges caught exceptions from the unhooked direct {@code Statement.execute*} fast path to
     * {@link #handleException}, ensuring {@link StatementProxyLogic#prepareForNextExecution()} always runs.
     */
    static SQLException handleDirectExecuteException(StatementProxyLogic stmtLogic, int tableId, int methodIdx,
                                                     Object[] args, Throwable cause) {
        try {
            return handleException(stmtLogic, tableId, methodIdx, args, cause);
        } finally {
            stmtLogic.prepareForNextExecution();
        }
    }

    /**
     * Validates that a hook-mutated reference argument is {@code null} or assignable to {@code expectedType},
     * throwing {@link IllegalArgumentException} on type mismatch to match {@link Method#invoke}.
     */
    static Object checkRefArg(Class<?> expectedType, Object arg) {
        if (arg == null || expectedType.isInstance(arg)) {
            return arg;
        }
        throw argumentTypeMismatch();
    }

    /** Unboxes a hook-mutated {@code boolean} argument per JLS §5.1.7, rejecting non-{@link Boolean} values. */
    static boolean unboxBoolean(Object arg) {
        if (arg instanceof Boolean v) {
            return v;
        }
        throw argumentTypeMismatch();
    }

    /** Unboxes a hook-mutated {@code byte} argument per JLS §5.1.7, rejecting narrowing conversions. */
    static byte unboxByte(Object arg) {
        if (arg instanceof Byte v) {
            return v;
        }
        throw argumentTypeMismatch();
    }

    /** Unboxes/widens a hook-mutated {@code short} argument per JLS §5.1.2 ({@code byte}, {@code short}). */
    static short unboxShort(Object arg) {
        return switch (arg) {
            case Short v -> v;
            case Byte v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    /** Unboxes a hook-mutated {@code char} argument per JLS §5.1.7, rejecting non-{@link Character} values. */
    static char unboxChar(Object arg) {
        if (arg instanceof Character v) {
            return v;
        }
        throw argumentTypeMismatch();
    }

    /** Unboxes/widens a hook-mutated {@code int} argument per JLS §5.1.2 ({@code byte}, {@code short}, {@code char}, {@code int}). */
    static int unboxInt(Object arg) {
        return switch (arg) {
            case Integer v -> v;
            case Byte v -> v;
            case Short v -> v;
            case Character v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    /** Unboxes/widens a hook-mutated {@code long} argument per JLS §5.1.2 ({@code byte}, {@code short}, {@code char}, {@code int}, {@code long}). */
    static long unboxLong(Object arg) {
        return switch (arg) {
            case Long v -> v;
            case Integer v -> v;
            case Byte v -> v;
            case Short v -> v;
            case Character v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    /** Unboxes/widens a hook-mutated {@code float} argument per JLS §5.1.2 ({@code byte}, {@code short}, {@code char}, {@code int}, {@code long}, {@code float}). */
    static float unboxFloat(Object arg) {
        return switch (arg) {
            case Float v -> v;
            case Integer v -> v;
            case Long v -> v;
            case Byte v -> v;
            case Short v -> v;
            case Character v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    /** Unboxes/widens a hook-mutated {@code double} argument per JLS §5.1.2 (all numeric primitives and {@code char}). */
    static double unboxDouble(Object arg) {
        return switch (arg) {
            case Double v -> v;
            case Float v -> v;
            case Integer v -> v;
            case Long v -> v;
            case Byte v -> v;
            case Short v -> v;
            case Character v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    private static IllegalArgumentException argumentTypeMismatch() {
        return new IllegalArgumentException("argument type mismatch");
    }

    //////// Bytecode class & method generation: ////////

    /**
     * Generates, defines, and verifies a concrete {@code *BytecodeProxy} subclass for a single JDBC interface,
     * populates its {@link #METHOD_TABLES} (and {@link #EXEC_METHODS}/{@link #EXEC_HANDLES} for statement types),
     * and returns a strongly-typed constructor {@link MethodHandle}.
     *
     * @param tableId            the {@code TABLE_*} slot identifying this proxy class
     * @param internalName       JVM internal name of the class to generate (e.g. {@code org/vibur/dbcp/proxy/ConnectionBytecodeProxy})
     * @param baseClass          the shared {@code *ProxyLogic} superclass to extend
     * @param primaryIface       the primary JDBC interface whose methods will be generated
     * @param implementedIfaces  all interfaces declared on the generated class
     * @param getParentMethod    name of the parent-accessor method (e.g. {@code "getConnection"} or {@code "getStatement"}), or {@code null}
     * @param parentTypeDesc     return descriptor of {@code getParentMethod}, or {@code null}
     * @param baseCtorParamTypes parameter types of the {@code baseClass} constructor to forward to
     * @return a constructor {@link MethodHandle} typed to return {@code primaryIface}
     * @throws Throwable if bytecode generation, class definition, or constructor handle lookup fails
     */
    private static MethodHandle generateProxy(int tableId,
                                              String internalName,
                                              Class<?> baseClass,
                                              Class<?> primaryIface,
                                              Class<?>[] implementedIfaces,
                                              String getParentMethod,
                                              ClassDesc parentTypeDesc,
                                              Class<?>... baseCtorParamTypes) throws Throwable {
        var thisDesc = ClassDesc.ofInternalName(internalName);
        var baseDesc = cd(baseClass);
        var primaryIfaceDesc = cd(primaryIface);
        var isConnection = tableId == TABLE_CONNECTION;
        var isStatement = baseClass == StatementProxyLogic.class;
        var isResultSet = tableId == TABLE_RESULT_SET;

        var ifaceDescs = new ClassDesc[implementedIfaces.length];
        for (var i = 0; i < implementedIfaces.length; i++) {
            ifaceDescs[i] = cd(implementedIfaces[i]);
        }

        var ctorParamDescs = new ClassDesc[baseCtorParamTypes.length];
        for (var i = 0; i < baseCtorParamTypes.length; i++) {
            ctorParamDescs[i] = cd(baseCtorParamTypes[i]);
        }
        var ctorMtd = MethodTypeDesc.of(ConstantDescs.CD_void, ctorParamDescs);

        var generatedMethods = new ArrayList<Method>();
        var execMethods = isStatement ? new ArrayList<Method>() : null;
        var execHandles = isStatement ? new ArrayList<MethodHandle>() : null;
        var emittedSignatures = new HashSet<String>();

        for (var m : primaryIface.getMethods()) {
            if (Modifier.isStatic(m.getModifiers()) || isImplementedByBaseClass(baseClass, m)) {
                continue;
            }
            var mtd = methodTypeDesc(m);
            if (!emittedSignatures.add(m.getName() + mtd.descriptorString())) {
                continue;
            }
            generatedMethods.add(m);
            if (isStatement && m.getName().startsWith("execute")) {
                execMethods.add(m);
                execHandles.add(adaptExecHandle(m));
            }
        }

        METHOD_TABLES[tableId] = generatedMethods.toArray(Method[]::new);
        if (isStatement) {
            EXEC_METHODS[tableId] = execMethods.toArray(Method[]::new);
            EXEC_HANDLES[tableId] = execHandles.toArray(MethodHandle[]::new);
        }

        var classBytes = ClassFile.of().build(thisDesc, cb -> {
            cb.withVersion(JAVA_24_VERSION, 0);
            cb.withFlags(ACC_PUBLIC | ACC_FINAL | ACC_SUPER);
            cb.withSuperclass(baseDesc);
            cb.withInterfaceSymbols(ifaceDescs);

            cb.withMethodBody(ConstantDescs.INIT_NAME, ctorMtd, ACC_PUBLIC, code -> {
                code.aload(0);
                for (var i = 0; i < baseCtorParamTypes.length; i++) {
                    code.loadLocal(TypeKind.from(baseCtorParamTypes[i]), code.parameterSlot(i));
                }
                code.invokespecial(baseDesc, ConstantDescs.INIT_NAME, ctorMtd);
                code.return_();
            });

            if (isConnection) {
                cb.withMethodBody("newStatement", MTD_NEW_STATEMENT, ACC_FINAL, code -> {
                    code.aload(0);
                    code.aload(1);
                    code.aload(2);
                    code.invokestatic(CD_BYTECODE_DISPATCH, "newStatement", MTD_DISPATCH_NEW_STATEMENT);
                    code.areturn();
                });
            }

            if (isStatement) {
                cb.withMethodBody("invokeExecuteTarget", MTD_INVOKE_EXEC_TARGET, ACC_FINAL, code -> {
                    code.aload(0);
                    code.loadConstant(tableId);
                    code.aload(1);
                    code.aload(2);
                    code.invokestatic(CD_BYTECODE_DISPATCH, "invokeExecuteTarget", MTD_DISPATCH_INVOKE_EXEC_TARGET);
                    code.areturn();
                });
            }

            for (var idx = 0; idx < generatedMethods.size(); idx++) {
                var m = generatedMethods.get(idx);
                var methodIdx = idx;
                var mtd = methodTypeDesc(m);
                cb.withMethodBody(m.getName(), mtd, ACC_PUBLIC | ACC_FINAL, code ->
                        emitProxyMethod(code, tableId, baseDesc, primaryIfaceDesc, m, mtd, methodIdx,
                                isConnection, isStatement, isResultSet, getParentMethod, parentTypeDesc));
            }
        });

        var generatedClass = LOOKUP.defineClass(classBytes);
        var ctor = LOOKUP.findConstructor(generatedClass, MethodType.methodType(void.class, baseCtorParamTypes));
        if (tableId == TABLE_DATABASE_METADATA) {
            return ctor.asType(MethodType.methodType(
                    DatabaseMetaData.class, DatabaseMetaData.class, Connection.class, ViburConfig.class, ParentConnection.class));
        }
        return ctor.asType(MethodType.methodType(primaryIface, baseCtorParamTypes));
    }

    /**
     * Emits the bytecode body for a single JDBC interface method {@code m}.
     *
     * <p>Each method is classified once at generation time into one of three categories:
     * <ol>
     *   <li><b>Unrestricted methods</b> ({@code unwrap}, {@code isWrapperFor}, {@code isClosed}, {@code close},
     *       {@code Connection.isValid}, {@code Connection.abort}) — allowed on closed proxies and bypass
     *       {@code MethodInvocation} hooks.</li>
     *   <li><b>Intercepted restricted methods</b> — guarded by {@link #emitRestrictedEntry} followed by
     *       specialized proxy wrapping, statement caching, parameter recording, execution hooks, or
     *       transaction/ResultSet lifecycle callbacks on {@code *ProxyLogic}.</li>
     *   <li><b>Pass-through restricted methods</b> — guarded by {@link #emitRestrictedEntry} and forwarded
     *       directly to {@code this.target} with unboxed JVM arguments via {@link #emitTargetInvokeTryCatch}.</li>
     * </ol>
     */
    private static void emitProxyMethod(CodeBuilder code,
                                        int tableId,
                                        ClassDesc baseDesc,
                                        ClassDesc primaryIfaceDesc,
                                        Method m,
                                        MethodTypeDesc mtd,
                                        int methodIdx,
                                        boolean isConnection,
                                        boolean isStatement,
                                        boolean isResultSet,
                                        String getParentMethod,
                                        ClassDesc parentTypeDesc) {
        var name = m.getName(); // Method names are interned Strings
        var paramTypes = m.getParameterTypes();
        var returnType = m.getReturnType();
        var paramCount = paramTypes.length;

        // 1. Unrestricted methods (Wrapper + close / isClosed / Connection.isValid / Connection.abort):
        switch (name) {
            case "unwrap" -> {
                if (paramCount == 1 && paramTypes[0] == Class.class) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    code.aload(0);
                    code.aload(1);
                    code.invokevirtual(CD_ABSTRACT_LOGIC, "doUnwrap", MTD_UNWRAP);
                    code.areturn();
                    return;
                }
            }
            case "isWrapperFor" -> {
                if (paramCount == 1 && paramTypes[0] == Class.class) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    code.aload(0);
                    code.aload(1);
                    code.invokevirtual(CD_ABSTRACT_LOGIC, "doIsWrapperFor", MTD_IS_WRAPPER);
                    code.ireturn();
                    return;
                }
            }
            case "isClosed" -> {
                if (paramCount == 0 && (isConnection || isStatement || isResultSet)) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    code.aload(0);
                    code.invokevirtual(CD_ABSTRACT_LOGIC, "isMarkedClosed", MTD_BOOLEAN);
                    code.ireturn();
                    return;
                }
            }
            case "close" -> {
                if (paramCount == 0) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    if (isConnection) {
                        code.aload(0);
                        code.invokevirtual(CD_CONN_LOGIC, "processClose", MTD_VOID);
                        code.return_();
                        return;
                    }
                    if (isStatement || isResultSet) {
                        emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
                            tryBlock.aload(0);
                            tryBlock.invokevirtual(baseDesc, "processClose", MTD_VOID);
                            tryBlock.return_();
                        });
                        return;
                    }
                }
            }
            case "isValid" -> {
                if (isConnection && paramCount == 1 && paramTypes[0] == int.class) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
                        tryBlock.aload(0);
                        tryBlock.iload(1);
                        tryBlock.invokevirtual(CD_CONN_LOGIC, "processIsValid", MTD_INT_BOOLEAN);
                        tryBlock.ireturn();
                    });
                    return;
                }
            }
            case "abort" -> {
                if (isConnection && paramCount == 1 && paramTypes[0] == Executor.class) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    code.aload(0);
                    code.loadConstant(methodIdx);
                    code.aload(1);
                    code.invokestatic(CD_BYTECODE_DISPATCH, "processAbort", MTD_DISPATCH_ABORT);
                    code.return_();
                    return;
                }
            }
        }

        // 2. Restricted methods — all pass through closed-check & MethodInvocation hooks first:
        emitRestrictedEntry(code, tableId, paramTypes, methodIdx);

        if (paramCount == 0 && name == getParentMethod) {
            code.aload(0);
            code.invokevirtual(CD_CHILD_LOGIC, "parentProxy", MTD_OBJ);
            code.checkcast(parentTypeDesc);
            code.areturn();
            return;
        }

        if (isConnection) {
            switch (name) {
                case "createStatement" -> {
                    emitWrappedTargetCall(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, methodIdx,
                            CD_CONN_LOGIC, "wrapStatement", MTD_WRAP_STMT, false);
                    return;
                }
                case "prepareStatement" -> {
                    emitCachedOrDirectPrepare(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, methodIdx,
                            "prepareCachedStatement", MTD_DISPATCH_CACHED_PSTMT, "wrapPreparedStatement", MTD_WRAP_PSTMT);
                    return;
                }
                case "prepareCall" -> {
                    emitCachedOrDirectPrepare(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, methodIdx,
                            "prepareCachedCall", MTD_DISPATCH_CACHED_CSTMT, "wrapCallableStatement", MTD_WRAP_CSTMT);
                    return;
                }
                case "getMetaData" -> {
                    emitWrappedTargetCall(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, methodIdx,
                            CD_CONN_LOGIC, "wrapDatabaseMetaData", MTD_WRAP_META, false);
                    return;
                }
                case "setAutoCommit" -> {
                    if (paramCount == 1 && paramTypes[0] == boolean.class) {
                        emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
                            emitRawTargetInvoke(tryBlock, primaryIfaceDesc, name, mtd, paramTypes);
                            tryBlock.aload(0);
                            tryBlock.iload(1);
                            tryBlock.invokevirtual(CD_CONN_LOGIC, "afterSetAutoCommit", MTD_BOOL_VOID);
                            tryBlock.return_();
                        });
                        return;
                    }
                }
                case "commit", "rollback" -> {
                    if (paramCount == 0) {
                        emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
                            emitRawTargetInvoke(tryBlock, primaryIfaceDesc, name, mtd, paramTypes);
                            tryBlock.aload(0);
                            tryBlock.invokevirtual(CD_CONN_LOGIC, "afterCommitOrRollback", MTD_VOID);
                            tryBlock.return_();
                        });
                        return;
                    }
                }
            }
        } else if (isStatement) {
            if (name.startsWith("set") && paramCount >= 2) {
                emitStatementSetBody(code, tableId, primaryIfaceDesc, m, mtd, paramTypes, returnType, methodIdx);
                return;
            }
            if (name.startsWith("execute")) {
                emitStatementExecuteBody(code, tableId, primaryIfaceDesc, m, mtd, paramTypes, returnType, methodIdx);
                return;
            }
            switch (name) {
                case "cancel" -> {
                    if (paramCount == 0) {
                        code.aload(0);
                        code.invokevirtual(CD_STMT_LOGIC, "beforeCancel", MTD_VOID);
                    }
                }
                case "clearParameters" -> {
                    if (paramCount == 0) {
                        code.aload(0);
                        code.invokevirtual(CD_STMT_LOGIC, "beforeClearParameters", MTD_VOID);
                    }
                }
                case "getMoreResults" -> {
                    if (paramCount == 0) {
                        code.aload(0);
                        code.invokevirtual(CD_STMT_LOGIC, "closeAllResultSets", MTD_VOID);
                    } else if (paramCount == 1 && paramTypes[0] == int.class) {
                        code.aload(0);
                        code.iload(1);
                        code.invokevirtual(CD_STMT_LOGIC, "beforeMoreResults", MTD_INT_VOID);
                    }
                }
                case "getResultSet", "getGeneratedKeys" -> {
                    if (paramCount == 0) {
                        emitWrappedTargetCall(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, methodIdx,
                                CD_STMT_LOGIC, "wrapResultSet", MTD_WRAP_RS, false);
                        return;
                    }
                }
            }
        } else if (isResultSet && paramCount == 0) {
            switch (name) {
                case "next" -> {
                    emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
                        tryBlock.aload(0);
                        tryBlock.invokevirtual(CD_RS_LOGIC, "processNext", MTD_BOOLEAN);
                        tryBlock.ireturn();
                    });
                    return;
                }
                case "updateRow", "insertRow", "deleteRow" -> {
                    code.aload(0);
                    code.invokevirtual(CD_RS_LOGIC, "beforeRowWrite", MTD_VOID);
                }
            }
        }

        // 3. Default restricted forwarding to this.target:
        emitTargetInvokeTryCatch(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, returnType, methodIdx);
    }

    /**
     * Emits {@code Connection.prepareStatement} or {@code Connection.prepareCall} bytecode that checks
     * {@code this.statementCache != null} at runtime: when caching is enabled, arguments are boxed into a cache
     * lookup via {@code cachedHelperName}; otherwise the raw statement is created directly without boxing and
     * wrapped via {@code wrapHelperName}.
     */
    private static void emitCachedOrDirectPrepare(CodeBuilder code,
                                                  int tableId,
                                                  ClassDesc primaryIfaceDesc,
                                                  String name,
                                                  MethodTypeDesc mtd,
                                                  Class<?>[] paramTypes,
                                                  int methodIdx,
                                                  String cachedHelperName,
                                                  MethodTypeDesc cachedHelperMtd,
                                                  String wrapHelperName,
                                                  MethodTypeDesc wrapHelperMtd) {
        code.aload(0);
        code.getfield(CD_CONN_LOGIC, "statementCache", CD_STATEMENT_CACHE);
        code.ifThen(Opcode.IFNONNULL, cached -> {
            cached.aload(0);
            cached.loadConstant(methodIdx);
            emitBuildArgsArray(cached, paramTypes, null);
            cached.invokestatic(CD_BYTECODE_DISPATCH, cachedHelperName, cachedHelperMtd);
            cached.areturn();
        });

        emitWrappedTargetCall(code, tableId, primaryIfaceDesc, name, mtd, paramTypes, methodIdx,
                CD_CONN_LOGIC, wrapHelperName, wrapHelperMtd, true);
    }

    /**
     * Emits a guarded call to {@code this.target} and passes {@code this} (as parent proxy) together with the
     * returned raw JDBC child object ({@link Statement}, {@link PreparedStatement}, {@link CallableStatement},
     * {@link DatabaseMetaData}, or {@link ResultSet}) to {@code wrapMethodName} on {@code baseOwner}.
     */
    private static void emitWrappedTargetCall(CodeBuilder code,
                                              int tableId,
                                              ClassDesc primaryIfaceDesc,
                                              String methodName,
                                              MethodTypeDesc mtd,
                                              Class<?>[] paramTypes,
                                              int methodIdx,
                                              ClassDesc baseOwner,
                                              String wrapMethodName,
                                              MethodTypeDesc wrapMtd,
                                              boolean passSqlArg0) {
        emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
            emitRawTargetInvoke(tryBlock, primaryIfaceDesc, methodName, mtd, paramTypes);
            var rawSlot = tryBlock.allocateLocal(TypeKind.REFERENCE);
            tryBlock.astore(rawSlot);
            tryBlock.aload(0);
            tryBlock.aload(0);
            tryBlock.aload(rawSlot);
            if (passSqlArg0) {
                tryBlock.aload(tryBlock.parameterSlot(0));
            }
            tryBlock.invokevirtual(baseOwner, wrapMethodName, wrapMtd);
            tryBlock.areturn();
        });
    }

    /**
     * Emits {@code PreparedStatement} / {@code CallableStatement} {@code setXyz(...)} methods.
     * Forwards the unboxed arguments to {@code this.target} first, and upon success boxes and records
     * {@code [typeLabel, arg0, arg1, ...]} via {@link StatementProxyLogic#recordSqlParam} when
     * {@code this.logSqlQueryParams} is {@code true}.
     */
    private static void emitStatementSetBody(CodeBuilder code,
                                             int tableId,
                                             ClassDesc primaryIfaceDesc,
                                             Method m,
                                             MethodTypeDesc mtd,
                                             Class<?>[] paramTypes,
                                             Class<?> returnType,
                                             int methodIdx) {
        var paramTypeLabel = m.getName().substring(3); // strips "set"
        emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
            emitRawTargetInvoke(tryBlock, primaryIfaceDesc, m.getName(), mtd, paramTypes);
            var resSlot = -1;
            TypeKind retKind = null;
            if (returnType != void.class) {
                retKind = TypeKind.from(returnType);
                resSlot = tryBlock.allocateLocal(retKind);
                tryBlock.storeLocal(retKind, resSlot);
            }
            tryBlock.aload(0);
            tryBlock.getfield(CD_STMT_LOGIC, "logSqlQueryParams", ConstantDescs.CD_boolean);
            tryBlock.ifThen(Opcode.IFNE, logBlock -> {
                logBlock.aload(0);
                emitBuildArgsArray(logBlock, paramTypes, paramTypeLabel);
                logBlock.invokevirtual(CD_STMT_LOGIC, "recordSqlParam", MTD_OBJ_ARRAY_VOID);
            });
            if (returnType == void.class) {
                tryBlock.return_();
            } else {
                tryBlock.loadLocal(retKind, resSlot);
                tryBlock.return_(retKind);
            }
        });
    }

    /**
     * Emits {@code Statement.execute*} methods. Performs pre-execution SQL/ResultSet bookkeeping and then
     * branches on {@code this.hasExecutionHooks}:
     * <ul>
     *   <li>When execution hooks are active (slow-query logging, query statistics, or custom hooks), boxes
     *       arguments once and delegates to {@link #executeWithHooks(StatementProxyLogic, int, int, Object[])}.</li>
     *   <li>When no execution hooks are active, invokes {@code this.target.execute*(...)} directly without
     *       boxing, wraps the returned {@link ResultSet} for {@code executeQuery}, and resets parameters via
     *       {@link StatementProxyLogic#prepareForNextExecution()}.</li>
     * </ul>
     */
    private static void emitStatementExecuteBody(CodeBuilder code,
                                                 int tableId,
                                                 ClassDesc primaryIfaceDesc,
                                                 Method m,
                                                 MethodTypeDesc mtd,
                                                 Class<?>[] paramTypes,
                                                 Class<?> returnType,
                                                 int methodIdx) {
        var isExecuteQuery = m.getName() == "executeQuery"; // Method names are interned Strings

        if (paramTypes.length >= 1 && paramTypes[0] == String.class) {
            code.aload(0);
            code.aload(code.parameterSlot(0));
            code.invokevirtual(CD_STMT_LOGIC, "beforeExecuteWithSql", MTD_STRING_VOID);
        } else {
            code.aload(0);
            code.invokevirtual(CD_STMT_LOGIC, "beforeExecuteNoSql", MTD_VOID);
        }

        code.aload(0);
        code.getfield(CD_STMT_LOGIC, "hasExecutionHooks", ConstantDescs.CD_boolean);
        code.ifThenElse(Opcode.IFNE,
                hookPath -> {
                    hookPath.aload(0);
                    hookPath.loadConstant(tableId);
                    hookPath.loadConstant(methodIdx);
                    emitBuildArgsArray(hookPath, paramTypes, null);
                    hookPath.invokestatic(CD_BYTECODE_DISPATCH, "executeWithHooks", MTD_DISPATCH_EXEC_WITH_HOOKS);
                    emitUnboxOrCastAndReturn(hookPath, returnType);
                },
                directPath -> {
                    directPath.aload(0);
                    directPath.invokevirtual(CD_STMT_LOGIC, "beforeDirectExecute", MTD_VOID);
                    directPath.trying(
                            tryBlock -> {
                                emitRawTargetInvoke(tryBlock, primaryIfaceDesc, m.getName(), mtd, paramTypes);
                                if (isExecuteQuery) {
                                    var rawRsSlot = tryBlock.allocateLocal(TypeKind.REFERENCE);
                                    tryBlock.astore(rawRsSlot);
                                    tryBlock.aload(0);
                                    tryBlock.aload(0);
                                    tryBlock.aload(rawRsSlot);
                                    tryBlock.invokevirtual(CD_STMT_LOGIC, "wrapResultSet", MTD_WRAP_RS);
                                }
                                if (returnType == void.class) {
                                    tryBlock.aload(0);
                                    tryBlock.invokevirtual(CD_STMT_LOGIC, "prepareForNextExecution", MTD_VOID);
                                    tryBlock.return_();
                                } else {
                                    var retKind = TypeKind.from(returnType);
                                    var resSlot = tryBlock.allocateLocal(retKind);
                                    tryBlock.storeLocal(retKind, resSlot);
                                    tryBlock.aload(0);
                                    tryBlock.invokevirtual(CD_STMT_LOGIC, "prepareForNextExecution", MTD_VOID);
                                    tryBlock.loadLocal(retKind, resSlot);
                                    tryBlock.return_(retKind);
                                }
                            },
                            catchBuilder -> catchBuilder.catching(ConstantDescs.CD_Throwable, catchBlock ->
                                    emitExceptionCatchBody(catchBlock, tableId, "handleDirectExecuteException",
                                            MTD_DISPATCH_HANDLE_DIRECT_EXEC_EX, paramTypes, methodIdx))
                    );
                });
    }

    /**
     * Emits an optional {@code TRACE}-logging guard for unrestricted methods, boxing method arguments and
     * calling {@link #traceUnrestricted(AbstractProxyLogic, int, int, Object[])} only when {@code this.traceEntry} is {@code true}.
     */
    private static void emitUnrestrictedTrace(CodeBuilder code, int tableId, Class<?>[] paramTypes, int methodIdx) {
        code.aload(0);
        code.getfield(CD_ABSTRACT_LOGIC, "traceEntry", ConstantDescs.CD_boolean);
        code.ifThen(Opcode.IFNE, trace -> {
            trace.aload(0);
            trace.loadConstant(tableId);
            trace.loadConstant(methodIdx);
            emitBuildArgsArray(trace, paramTypes, null);
            trace.invokestatic(CD_BYTECODE_DISPATCH, "traceUnrestricted", MTD_DISPATCH_TRACE);
        });
    }

    /**
     * Emits the entry guard for all restricted JDBC methods, branching on {@code this.slowEntry} between
     * {@link AbstractProxyLogic#restrictedEntry()} (closed/invalidation check + connection tracking only, zero allocations)
     * and {@link #slowRestrictedEntry(AbstractProxyLogic, int, int, Object[])} ({@code TRACE} logging and
     * {@code MethodInvocation} hooks, writing back any hook-mutated arguments into the method's parameter slots).
     */
    private static void emitRestrictedEntry(CodeBuilder code,
                                            int tableId,
                                            Class<?>[] paramTypes,
                                            int methodIdx) {
        code.aload(0);
        code.getfield(CD_ABSTRACT_LOGIC, "slowEntry", ConstantDescs.CD_boolean);
        code.ifThenElse(Opcode.IFEQ,
                fast -> {
                    fast.aload(0);
                    fast.invokevirtual(CD_ABSTRACT_LOGIC, "restrictedEntry", MTD_VOID);
                },
                slow -> {
                    if (paramTypes.length == 0) {
                        slow.aload(0);
                        slow.loadConstant(tableId);
                        slow.loadConstant(methodIdx);
                        slow.aconst_null();
                        slow.invokestatic(CD_BYTECODE_DISPATCH, "slowRestrictedEntry", MTD_DISPATCH_SLOW_ENTRY);
                        slow.pop();
                    } else {
                        var argsSlot = slow.allocateLocal(TypeKind.REFERENCE);
                        emitBuildArgsArray(slow, paramTypes, null);
                        slow.astore(argsSlot);
                        slow.aload(0);
                        slow.loadConstant(tableId);
                        slow.loadConstant(methodIdx);
                        slow.aload(argsSlot);
                        slow.invokestatic(CD_BYTECODE_DISPATCH, "slowRestrictedEntry", MTD_DISPATCH_SLOW_ENTRY);
                        slow.ifThen(Opcode.IFNE, unpack -> emitUnpackArgsArray(unpack, argsSlot, paramTypes));
                    }
                });
    }

    /**
     * Emits a guarded direct pass-through call to {@code this.target} and returns its typed result.
     */
    private static void emitTargetInvokeTryCatch(CodeBuilder code,
                                                 int tableId,
                                                 ClassDesc primaryIfaceDesc,
                                                 String methodName,
                                                 MethodTypeDesc mtd,
                                                 Class<?>[] paramTypes,
                                                 Class<?> returnType,
                                                 int methodIdx) {
        emitGuardedCall(code, tableId, paramTypes, methodIdx, tryBlock -> {
            emitRawTargetInvoke(tryBlock, primaryIfaceDesc, methodName, mtd, paramTypes);
            tryBlock.return_(TypeKind.from(returnType));
        });
    }

    /**
     * Emits an unboxed {@code invokeinterface} call against {@code this.target}, loading each parameter
     * directly from its local JVM slot.
     */
    private static void emitRawTargetInvoke(CodeBuilder code,
                                            ClassDesc primaryIfaceDesc,
                                            String methodName,
                                            MethodTypeDesc mtd,
                                            Class<?>[] paramTypes) {
        code.aload(0);
        code.getfield(CD_ABSTRACT_LOGIC, "target", ConstantDescs.CD_Object);
        code.checkcast(primaryIfaceDesc);
        for (var i = 0; i < paramTypes.length; i++) {
            code.loadLocal(TypeKind.from(paramTypes[i]), code.parameterSlot(i));
        }
        code.invokeinterface(primaryIfaceDesc, methodName, mtd);
    }

    /**
     * Wraps {@code tryBody} in a {@code catch (Throwable)} handler that delegates exception processing
     * to {@link #handleException(AbstractProxyLogic, int, int, Object[], Throwable)}.
     */
    private static void emitGuardedCall(CodeBuilder code,
                                        int tableId,
                                        Class<?>[] paramTypes,
                                        int methodIdx,
                                        Consumer<CodeBuilder.BlockCodeBuilder> tryBody) {
        code.trying(
                tryBody,
                catchBuilder -> catchBuilder.catching(ConstantDescs.CD_Throwable, catchBlock ->
                        emitExceptionCatchBody(catchBlock, tableId, "handleException",
                                MTD_DISPATCH_HANDLE_EX, paramTypes, methodIdx))
        );
    }

    /**
     * Emits the body of a {@code catch (Throwable)} block: boxes method parameters into an {@code Object[]}
     * only if {@link AbstractProxyLogic#isDebugEnabled()} is {@code true} (passing {@code null} otherwise),
     * invokes {@code handlerMethodName} on {@link JdbcBytecodeDispatch}, and throws the returned {@link SQLException}.
     */
    private static void emitExceptionCatchBody(CodeBuilder catchBlock,
                                               int tableId,
                                               String handlerMethodName,
                                               MethodTypeDesc handlerMtd,
                                               Class<?>[] paramTypes,
                                               int methodIdx) {
        var exSlot = catchBlock.allocateLocal(TypeKind.REFERENCE);
        catchBlock.astore(exSlot);

        var argsSlot = catchBlock.allocateLocal(TypeKind.REFERENCE);
        if (paramTypes.length == 0) {
            catchBlock.aconst_null();
            catchBlock.astore(argsSlot);
        } else {
            catchBlock.aload(0);
            catchBlock.invokevirtual(CD_ABSTRACT_LOGIC, "isDebugEnabled", MTD_BOOLEAN);
            catchBlock.ifThenElse(Opcode.IFNE,
                    dbg -> {
                        emitBuildArgsArray(dbg, paramTypes, null);
                        dbg.astore(argsSlot);
                    },
                    noDbg -> {
                        noDbg.aconst_null();
                        noDbg.astore(argsSlot);
                    });
        }

        catchBlock.aload(0);
        catchBlock.loadConstant(tableId);
        catchBlock.loadConstant(methodIdx);
        catchBlock.aload(argsSlot);
        catchBlock.aload(exSlot);
        catchBlock.invokestatic(CD_BYTECODE_DISPATCH, handlerMethodName, handlerMtd);
        catchBlock.athrow();
    }

    /**
     * Returns {@code true} if {@code ifaceMethod} is already implemented by a concrete class method on
     * {@code baseClass} (such as {@link Object#equals}, {@link Object#hashCode}, {@link Object#toString}, or
     * {@code ConnectionProxyLogic#invalidate}). Interface {@code default} methods deliberately return
     * {@code false} so that underlying JDBC driver overrides are still proxied.
     */
    private static boolean isImplementedByBaseClass(Class<?> baseClass, Method ifaceMethod) {
        try {
            var sm = baseClass.getMethod(ifaceMethod.getName(), ifaceMethod.getParameterTypes());
            return !sm.getDeclaringClass().isInterface()
                    && !Modifier.isAbstract(sm.getModifiers())
                    && sm.getReturnType() == ifaceMethod.getReturnType();
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    /**
     * Adapts a reflective {@code Statement.execute*} method into a spreader {@link MethodHandle} with the
     * normalized signature {@code (Statement, Object[])Object} for {@link #EXEC_HANDLES}.
     */
    private static MethodHandle adaptExecHandle(Method m) throws IllegalAccessException {
        var mh = LOOKUP.unreflect(m);
        if (m.getParameterCount() == 0) {
            mh = MethodHandles.dropArguments(mh, 1, Object[].class);
        } else {
            mh = mh.asSpreader(Object[].class, m.getParameterCount());
        }
        return mh.asType(MethodType.methodType(Object.class, Statement.class, Object[].class));
    }

    /**
     * Emits bytecode that allocates and populates a boxed {@code Object[]} containing the current method's
     * parameters (optionally prefixed at index {@code 0} with {@code prefixElement}, used for SQL parameter type
     * tags such as {@code "Int"}), or pushes {@code null} when there are zero parameters and no prefix.
     */
    private static void emitBuildArgsArray(CodeBuilder code, Class<?>[] paramTypes, String prefixElement) {
        if (prefixElement == null && paramTypes.length == 0) {
            code.aconst_null();
            return;
        }

        var offset = prefixElement != null ? 1 : 0;
        code.loadConstant(paramTypes.length + offset);
        code.anewarray(ConstantDescs.CD_Object);

        if (prefixElement != null) {
            code.dup();
            code.loadConstant(0);
            code.ldc(prefixElement);
            code.aastore();
        }

        for (var i = 0; i < paramTypes.length; i++) {
            code.dup();
            code.loadConstant(i + offset);
            emitLoadAndBoxParam(code, paramTypes[i], code.parameterSlot(i));
            code.aastore();
        }
    }

    /**
     * Loads a single method parameter from local variable {@code slot} onto the operand stack, boxing primitive
     * values via their standard {@code valueOf} factory method.
     */
    private static void emitLoadAndBoxParam(CodeBuilder code, Class<?> pt, int slot) {
        if (!pt.isPrimitive()) {
            code.aload(slot);
        } else if (pt == int.class) {
            code.iload(slot);
            code.invokestatic(ConstantDescs.CD_Integer, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Integer, ConstantDescs.CD_int));
        } else if (pt == long.class) {
            code.lload(slot);
            code.invokestatic(ConstantDescs.CD_Long, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Long, ConstantDescs.CD_long));
        } else if (pt == boolean.class) {
            code.iload(slot);
            code.invokestatic(ConstantDescs.CD_Boolean, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Boolean, ConstantDescs.CD_boolean));
        } else if (pt == double.class) {
            code.dload(slot);
            code.invokestatic(ConstantDescs.CD_Double, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Double, ConstantDescs.CD_double));
        } else if (pt == float.class) {
            code.fload(slot);
            code.invokestatic(ConstantDescs.CD_Float, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Float, ConstantDescs.CD_float));
        } else if (pt == byte.class) {
            code.iload(slot);
            code.invokestatic(ConstantDescs.CD_Byte, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Byte, ConstantDescs.CD_byte));
        } else if (pt == short.class) {
            code.iload(slot);
            code.invokestatic(ConstantDescs.CD_Short, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Short, ConstantDescs.CD_short));
        } else if (pt == char.class) {
            code.iload(slot);
            code.invokestatic(ConstantDescs.CD_Character, "valueOf",
                    MethodTypeDesc.of(ConstantDescs.CD_Character, ConstantDescs.CD_char));
        } else {
            throw new AssertionError(pt);
        }
    }

    /**
     * Unpacks elements of a hook-processed {@code Object[]} back into the method's JVM parameter local slots
     * so in-place argument mutations performed by {@code Hook.MethodInvocation} take effect identically to
     * reflective {@code InvocationHandler} dispatch.
     */
    private static void emitUnpackArgsArray(CodeBuilder code, int argsSlot, Class<?>[] paramTypes) {
        for (var i = 0; i < paramTypes.length; i++) {
            var pt = paramTypes[i];
            if (!pt.isPrimitive() && pt != Object.class) {
                var targetDesc = cd(pt);
                code.ldc(targetDesc);
                code.aload(argsSlot);
                code.loadConstant(i);
                code.aaload();
                code.invokestatic(CD_BYTECODE_DISPATCH, "checkRefArg", MTD_DISPATCH_CHECK_REF_ARG);
                code.checkcast(targetDesc);
                code.astore(code.parameterSlot(i));
            } else {
                code.aload(argsSlot);
                code.loadConstant(i);
                code.aaload();
                emitUnboxOrStoreObjectParamSlot(code, pt, code.parameterSlot(i));
            }
        }
    }

    /**
     * Unboxes (enforcing JLS §5.1.2 primitive widening rules) or stores an {@link Object} parameter into {@code slot}.
     */
    private static void emitUnboxOrStoreObjectParamSlot(CodeBuilder code, Class<?> pt, int slot) {
        if (!pt.isPrimitive()) {
            code.astore(slot);
        } else if (pt == int.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxInt", MTD_UNBOX_INT);
            code.istore(slot);
        } else if (pt == long.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxLong", MTD_UNBOX_LONG);
            code.lstore(slot);
        } else if (pt == boolean.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxBoolean", MTD_UNBOX_BOOLEAN);
            code.istore(slot);
        } else if (pt == double.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxDouble", MTD_UNBOX_DOUBLE);
            code.dstore(slot);
        } else if (pt == float.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxFloat", MTD_UNBOX_FLOAT);
            code.fstore(slot);
        } else if (pt == byte.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxByte", MTD_UNBOX_BYTE);
            code.istore(slot);
        } else if (pt == short.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxShort", MTD_UNBOX_SHORT);
            code.istore(slot);
        } else if (pt == char.class) {
            code.invokestatic(CD_BYTECODE_DISPATCH, "unboxChar", MTD_UNBOX_CHAR);
            code.istore(slot);
        } else {
            throw new AssertionError(pt);
        }
    }

    /**
     * Converts the boxed {@link Object} returned on the operand stack by {@code executeWithHooks} into the
     * declared return type {@code rt} (unboxing primitives, casting reference types, or popping for {@code void})
     * and emits the corresponding return instruction.
     */
    private static void emitUnboxOrCastAndReturn(CodeBuilder code, Class<?> rt) {
        if (rt == void.class) {
            code.pop();
            code.return_();
        } else if (!rt.isPrimitive()) {
            if (rt != Object.class) {
                code.checkcast(cd(rt));
            }
            code.areturn();
        } else if (rt == int.class) {
            code.checkcast(ConstantDescs.CD_Integer);
            code.invokevirtual(ConstantDescs.CD_Integer, "intValue", MethodTypeDesc.of(ConstantDescs.CD_int));
            code.ireturn();
        } else if (rt == long.class) {
            code.checkcast(ConstantDescs.CD_Long);
            code.invokevirtual(ConstantDescs.CD_Long, "longValue", MethodTypeDesc.of(ConstantDescs.CD_long));
            code.lreturn();
        } else if (rt == boolean.class) {
            code.checkcast(ConstantDescs.CD_Boolean);
            code.invokevirtual(ConstantDescs.CD_Boolean, "booleanValue", MethodTypeDesc.of(ConstantDescs.CD_boolean));
            code.ireturn();
        } else if (rt == double.class) {
            code.checkcast(ConstantDescs.CD_Double);
            code.invokevirtual(ConstantDescs.CD_Double, "doubleValue", MethodTypeDesc.of(ConstantDescs.CD_double));
            code.dreturn();
        } else if (rt == float.class) {
            code.checkcast(ConstantDescs.CD_Float);
            code.invokevirtual(ConstantDescs.CD_Float, "floatValue", MethodTypeDesc.of(ConstantDescs.CD_float));
            code.freturn();
        } else if (rt == byte.class) {
            code.checkcast(ConstantDescs.CD_Byte);
            code.invokevirtual(ConstantDescs.CD_Byte, "byteValue", MethodTypeDesc.of(ConstantDescs.CD_byte));
            code.ireturn();
        } else if (rt == short.class) {
            code.checkcast(ConstantDescs.CD_Short);
            code.invokevirtual(ConstantDescs.CD_Short, "shortValue", MethodTypeDesc.of(ConstantDescs.CD_short));
            code.ireturn();
        } else if (rt == char.class) {
            code.checkcast(ConstantDescs.CD_Character);
            code.invokevirtual(ConstantDescs.CD_Character, "charValue", MethodTypeDesc.of(ConstantDescs.CD_char));
            code.ireturn();
        } else {
            throw new AssertionError(rt);
        }
    }

    /** Returns the {@link ClassDesc} descriptor symbol for {@code cls}. */
    private static ClassDesc cd(Class<?> cls) {
        return ClassDesc.ofDescriptor(cls.descriptorString());
    }

    /** Returns the {@link MethodTypeDesc} descriptor symbol for reflective method {@code m}. */
    private static MethodTypeDesc methodTypeDesc(Method m) {
        var params = m.getParameterTypes();
        var paramDescs = new ClassDesc[params.length];
        for (var i = 0; i < params.length; i++) {
            paramDescs[i] = cd(params[i]);
        }
        return MethodTypeDesc.of(cd(m.getReturnType()), paramDescs);
    }
}
