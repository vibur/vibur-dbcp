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
import java.util.Map;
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
    /** Cached methods and spreader {@link MethodHandle}s for {@code Connection.prepare*} and {@code Statement.execute*}. */
    private static final Method[][] SPREADER_METHODS = new Method[6][];
    private static final MethodHandle[][] SPREADER_HANDLES = new MethodHandle[6][];

    private static final ClassDesc CD_BYTECODE_DISPATCH = cd(JdbcBytecodeDispatch.class);
    private static final ClassDesc CD_ABSTRACT_LOGIC = cd(AbstractProxyLogic.class);
    private static final ClassDesc CD_CHILD_LOGIC = cd(ChildObjectProxyLogic.class);
    private static final ClassDesc CD_CONN_LOGIC = cd(ConnectionProxyLogic.class);
    private static final ClassDesc CD_STMT_LOGIC = cd(StatementProxyLogic.class);
    private static final ClassDesc CD_RS_LOGIC = cd(ResultSetProxyLogic.class);
    private static final ClassDesc CD_CONNECTION = cd(Connection.class);
    private static final ClassDesc CD_STATEMENT = cd(Statement.class);
    private static final ClassDesc CD_STATEMENT_CACHE = cd(StatementCache.class);

    private static final MethodTypeDesc MTD_VOID = ConstantDescs.MTD_void;
    private static final MethodTypeDesc MTD_BOOLEAN = mtd(boolean.class);
    private static final MethodTypeDesc MTD_OBJ_ARRAY_VOID = mtd(void.class, Object[].class);
    private static final MethodTypeDesc MTD_WRAP_STMT = mtd(Statement.class, Connection.class, Statement.class);
    private static final MethodTypeDesc MTD_WRAP_PSTMT = mtd(PreparedStatement.class, Connection.class, PreparedStatement.class, String.class);
    private static final MethodTypeDesc MTD_WRAP_CSTMT = mtd(CallableStatement.class, Connection.class, CallableStatement.class, String.class);
    private static final MethodTypeDesc MTD_WRAP_META = mtd(DatabaseMetaData.class, Connection.class, DatabaseMetaData.class);
    private static final MethodTypeDesc MTD_WRAP_RS = mtd(ResultSet.class, Statement.class, ResultSet.class);

    private static final MethodTypeDesc MTD_DISPATCH_TRACE = mtd(void.class, AbstractProxyLogic.class, int.class, int.class, Object[].class);
    private static final MethodTypeDesc MTD_DISPATCH_SLOW_ENTRY = mtd(boolean.class, AbstractProxyLogic.class, int.class, int.class, Object[].class);
    private static final MethodTypeDesc MTD_DISPATCH_CACHED_PSTMT = mtd(PreparedStatement.class, ConnectionProxyLogic.class, int.class, Object[].class);
    private static final MethodTypeDesc MTD_DISPATCH_CACHED_CSTMT = mtd(CallableStatement.class, ConnectionProxyLogic.class, int.class, Object[].class);
    private static final MethodTypeDesc MTD_DISPATCH_EXEC_WITH_HOOKS = mtd(Object.class, StatementProxyLogic.class, int.class, int.class, Object[].class);
    private static final MethodTypeDesc MTD_DISPATCH_HANDLE_EX = mtd(SQLException.class, AbstractProxyLogic.class, int.class, int.class, Object[].class, Throwable.class);
    private static final MethodTypeDesc MTD_DISPATCH_HANDLE_DIRECT_EXEC_EX = mtd(SQLException.class, StatementProxyLogic.class, int.class, int.class, Object[].class, Throwable.class);
    private static final MethodTypeDesc MTD_DISPATCH_CHECK_REF_ARG = mtd(Object.class, Class.class, Object.class);

    private record PrimSpec(TypeKind kind, ClassDesc boxDesc, MethodTypeDesc boxMtd,
                            String unboxMethod, MethodTypeDesc unboxMtd,
                            String widenHelper, MethodTypeDesc widenMtd) {
        PrimSpec(Class<?> primClass, ClassDesc primDesc, ClassDesc boxDesc, String unboxMethod, String widenHelper) {
            this(TypeKind.from(primClass), boxDesc, MethodTypeDesc.of(boxDesc, primDesc),
                    unboxMethod, MethodTypeDesc.of(primDesc),
                    widenHelper, MethodTypeDesc.of(primDesc, ConstantDescs.CD_Object));
        }
    }

    private static final Map<Class<?>, PrimSpec> PRIM_SPECS = Map.of(
            boolean.class, new PrimSpec(boolean.class, ConstantDescs.CD_boolean, ConstantDescs.CD_Boolean, "booleanValue", "unboxBoolean"),
            byte.class, new PrimSpec(byte.class, ConstantDescs.CD_byte, ConstantDescs.CD_Byte, "byteValue", "unboxByte"),
            short.class, new PrimSpec(short.class, ConstantDescs.CD_short, ConstantDescs.CD_Short, "shortValue", "unboxShort"),
            char.class, new PrimSpec(char.class, ConstantDescs.CD_char, ConstantDescs.CD_Character, "charValue", "unboxChar"),
            int.class, new PrimSpec(int.class, ConstantDescs.CD_int, ConstantDescs.CD_Integer, "intValue", "unboxInt"),
            long.class, new PrimSpec(long.class, ConstantDescs.CD_long, ConstantDescs.CD_Long, "longValue", "unboxLong"),
            float.class, new PrimSpec(float.class, ConstantDescs.CD_float, ConstantDescs.CD_Float, "floatValue", "unboxFloat"),
            double.class, new PrimSpec(double.class, ConstantDescs.CD_double, ConstantDescs.CD_Double, "doubleValue", "unboxDouble")
    );

    /** Strongly-typed constructor {@link MethodHandle}s invoked via {@code invokeExact} by {@link Proxy}. */
    static final MethodHandle NEW_CONNECTION;
    static final MethodHandle NEW_STATEMENT;
    static final MethodHandle NEW_PREPARED_STATEMENT;
    static final MethodHandle NEW_CALLABLE_STATEMENT;
    static final MethodHandle NEW_DATABASE_METADATA;
    static final MethodHandle NEW_RESULT_SET;

    static {
        try {
            NEW_CONNECTION = generateProxy(TABLE_CONNECTION, ConnectionProxyLogic.class, Connection.class,
                    ConnHolder.class, PoolOperations.class, ViburConfig.class);
            NEW_STATEMENT = generateProxy(TABLE_STATEMENT, StatementProxyLogic.class, Statement.class,
                    StatementHolder.class, StatementCache.class, Connection.class, ViburConfig.class, ParentConnection.class);
            NEW_PREPARED_STATEMENT = generateProxy(TABLE_PREPARED_STATEMENT, StatementProxyLogic.class, PreparedStatement.class,
                    StatementHolder.class, StatementCache.class, Connection.class, ViburConfig.class, ParentConnection.class);
            NEW_CALLABLE_STATEMENT = generateProxy(TABLE_CALLABLE_STATEMENT, StatementProxyLogic.class, CallableStatement.class,
                    StatementHolder.class, StatementCache.class, Connection.class, ViburConfig.class, ParentConnection.class);
            NEW_DATABASE_METADATA = generateProxy(TABLE_DATABASE_METADATA, ChildObjectProxyLogic.class, DatabaseMetaData.class,
                    Object.class, Object.class, ViburConfig.class, ParentConnection.class);
            NEW_RESULT_SET = generateProxy(TABLE_RESULT_SET, ResultSetProxyLogic.class, ResultSet.class,
                    ResultSet.class, Statement.class, String.class, List.class, ViburConfig.class, ParentConnection.class);
        } catch (Throwable t) {
            throw new ExceptionInInitializerError(t);
        }
    }

    private JdbcBytecodeDispatch() { }

    //////// Runtime cold-path & hook bridges between generated bytecode and *ProxyLogic: ////////

    /** Logs a {@code TRACE} entry for an unrestricted proxy method call. */
    static void traceUnrestricted(AbstractProxyLogic<?> logic, int tableId, int methodIdx, Object[] args) {
        logic.traceCall(METHOD_TABLES[tableId][methodIdx], args);
    }

    /**
     * Executes the slow restricted entry path when {@code TRACE} logging or {@code MethodInvocation} hooks
     * are active, returning {@code true} when {@code MethodInvocation} hooks ran (so {@code args} may be mutated).
     */
    static boolean slowRestrictedEntry(AbstractProxyLogic<?> logic, int tableId, int methodIdx, Object[] args)
            throws SQLException {
        var method = METHOD_TABLES[tableId][methodIdx];
        if (logic.traceEntry) {
            logic.traceCall(method, args);
        }
        return logic.restrictedEntry(logic, method, args);
    }

    /** Bridges {@code ConnectionBytecodeProxy#abort(Executor)} to {@link ConnectionProxyLogic#processAbort}. */
    static void processAbort(ConnectionProxyLogic connLogic, int methodIdx, Executor executor) throws SQLException {
        var debug = connLogic.isDebugEnabled();
        connLogic.processAbort(executor,
                debug ? METHOD_TABLES[TABLE_CONNECTION][methodIdx] : null,
                debug ? new Object[]{executor} : null);
    }

    /** Bridges {@code ConnectionBytecodeProxy} cached {@code prepareStatement} calls to {@link ConnectionProxyLogic}. */
    static PreparedStatement prepareCachedStatement(ConnectionProxyLogic connLogic, int methodIdx, Object[] args)
            throws SQLException {
        return connLogic.prepareCachedStatement((Connection) connLogic, METHOD_TABLES[TABLE_CONNECTION][methodIdx], args);
    }

    /** Bridges {@code ConnectionBytecodeProxy} cached {@code prepareCall} calls to {@link ConnectionProxyLogic}. */
    static CallableStatement prepareCachedCall(ConnectionProxyLogic connLogic, int methodIdx, Object[] args)
            throws SQLException {
        return connLogic.prepareCachedCall((Connection) connLogic, METHOD_TABLES[TABLE_CONNECTION][methodIdx], args);
    }

    /**
     * Callback invoked by {@code ConnectionBytecodeProxy#newStatement} on a {@link StatementCache} miss
     * to create the underlying raw {@link PreparedStatement} or {@link CallableStatement} without reflection.
     */
    static PreparedStatement newStatement(ConnectionProxyLogic connLogic, Method method, Object[] args) throws SQLException {
        var methods = SPREADER_METHODS[TABLE_CONNECTION];
        var handles = SPREADER_HANDLES[TABLE_CONNECTION];
        for (var i = 0; i < methods.length; i++) {
            var m = methods[i];
            if (m == method || m.equals(method)) {
                try {
                    return (PreparedStatement) handles[i].invokeExact(connLogic.target, args);
                } catch (Throwable t) {
                    throw connLogic.handleException(method, args, t);
                }
            }
        }
        throw new ViburDBCPException("Unexpected method passed to newStatement() " + method);
    }

    /** Bridges {@code *StatementBytecodeProxy} hooked {@code execute*} calls to {@link StatementProxyLogic}. */
    static Object executeWithHooks(StatementProxyLogic stmtLogic, int tableId, int methodIdx, Object[] args)
            throws SQLException {
        return stmtLogic.executeWithHooks((Statement) stmtLogic, METHOD_TABLES[tableId][methodIdx], args);
    }

    /**
     * Terminal execution callback invoked at the end of a {@code StatementExecution} hook chain. Dispatches via
     * pre-adapted {@link #SPREADER_HANDLES} when the hook chain preserves the original {@link Method}, falling back
     * to reflective invocation only if a custom hook substitutes a different {@link Method}.
     */
    static Object invokeExecuteTarget(StatementProxyLogic stmtLogic, int tableId,
                                      Method method, Object[] args) throws SQLException {
        try {
            var methods = SPREADER_METHODS[tableId];
            var handles = SPREADER_HANDLES[tableId];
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

    /** Bridges caught exceptions from generated proxy methods to {@link AbstractProxyLogic#handleException}. */
    static SQLException handleException(AbstractProxyLogic<?> logic, int tableId, int methodIdx,
                                        Object[] args, Throwable cause) {
        return logic.handleException(logic.isDebugEnabled() ? METHOD_TABLES[tableId][methodIdx] : null, args, cause);
    }

    /** Bridges caught exceptions from the unhooked direct {@code Statement.execute*} fast path. */
    static SQLException handleDirectExecuteException(StatementProxyLogic stmtLogic, int tableId, int methodIdx,
                                                     Object[] args, Throwable cause) {
        try {
            return handleException(stmtLogic, tableId, methodIdx, args, cause);
        } finally {
            stmtLogic.prepareForNextExecution();
        }
    }

    /** Validates that a hook-mutated reference argument is {@code null} or assignable to {@code expectedType}. */
    static Object checkRefArg(Class<?> expectedType, Object arg) {
        if (arg == null || expectedType.isInstance(arg)) {
            return arg;
        }
        throw argumentTypeMismatch();
    }

    static boolean unboxBoolean(Object arg) {
        if (arg instanceof Boolean v) {
            return v;
        }
        throw argumentTypeMismatch();
    }

    static byte unboxByte(Object arg) {
        if (arg instanceof Byte v) {
            return v;
        }
        throw argumentTypeMismatch();
    }

    static short unboxShort(Object arg) {
        return switch (arg) {
            case Short v -> v;
            case Byte v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    static char unboxChar(Object arg) {
        if (arg instanceof Character v) {
            return v;
        }
        throw argumentTypeMismatch();
    }

    /** Unboxes/widens an {@code int} argument per JLS §5.1.2 ({@code byte}, {@code short}, {@code char}, {@code int}). */
    static int unboxInt(Object arg) {
        return switch (arg) {
            case Integer v -> v;
            case Short v -> v;
            case Byte v -> v;
            case Character v -> v;
            case null, default -> throw argumentTypeMismatch();
        };
    }

    static long unboxLong(Object arg) {
        return arg instanceof Long v ? v : unboxInt(arg);
    }

    static float unboxFloat(Object arg) {
        return arg instanceof Float v ? v : unboxLong(arg);
    }

    static double unboxDouble(Object arg) {
        return switch (arg) {
            case Double v -> v;
            case Float v -> v;
            case null -> throw argumentTypeMismatch();
            default -> unboxLong(arg);
        };
    }

    private static IllegalArgumentException argumentTypeMismatch() {
        return new IllegalArgumentException("argument type mismatch");
    }

    //////// Bytecode class & method generation: ////////

    /**
     * Generates, defines, and verifies a concrete {@code *BytecodeProxy} subclass for {@code primaryIface},
     * populates its {@link #METHOD_TABLES} (and {@link #SPREADER_HANDLES} where applicable), and returns a
     * strongly-typed constructor {@link MethodHandle}.
     */
    private static MethodHandle generateProxy(int tableId,
                                              Class<?> baseClass,
                                              Class<?> primaryIface,
                                              Class<?>... baseCtorParamTypes) throws Throwable {
        var thisDesc = ClassDesc.of("org.vibur.dbcp.proxy", primaryIface.getSimpleName() + "BytecodeProxy");
        var baseDesc = cd(baseClass);
        var primaryIfaceDesc = cd(primaryIface);
        var isConnection = tableId == TABLE_CONNECTION;
        var isStatement = baseClass == StatementProxyLogic.class;
        var isResultSet = tableId == TABLE_RESULT_SET;
        var getParentMethod = isConnection ? null : (isResultSet ? "getStatement" : "getConnection");
        var parentTypeDesc = isConnection ? null : (isResultSet ? CD_STATEMENT : CD_CONNECTION);
        var ctorMtd = mtd(void.class, baseCtorParamTypes);

        var generatedMethods = new ArrayList<Method>();
        var spreaderMethods = (isConnection || isStatement) ? new ArrayList<Method>() : null;
        var spreaderHandles = (isConnection || isStatement) ? new ArrayList<MethodHandle>() : null;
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
            var n = m.getName();
            if (isConnection && (n == "prepareStatement" || n == "prepareCall")) {
                spreaderMethods.add(m);
                spreaderHandles.add(adaptSpreaderHandle(m, Connection.class, PreparedStatement.class));
            } else if (isStatement && n.startsWith("execute")) {
                spreaderMethods.add(m);
                spreaderHandles.add(adaptSpreaderHandle(m, Statement.class, Object.class));
            }
        }

        METHOD_TABLES[tableId] = generatedMethods.toArray(Method[]::new);
        if (spreaderMethods != null) {
            SPREADER_METHODS[tableId] = spreaderMethods.toArray(Method[]::new);
            SPREADER_HANDLES[tableId] = spreaderHandles.toArray(MethodHandle[]::new);
        }

        var classBytes = ClassFile.of().build(thisDesc, cb -> {
            cb.withVersion(JAVA_24_VERSION, 0);
            cb.withFlags(ACC_PUBLIC | ACC_FINAL | ACC_SUPER);
            cb.withSuperclass(baseDesc);
            cb.withInterfaceSymbols(primaryIfaceDesc);

            cb.withMethodBody(ConstantDescs.INIT_NAME, ctorMtd, ACC_PUBLIC, code -> {
                code.aload(0);
                for (var i = 0; i < baseCtorParamTypes.length; i++) {
                    code.loadLocal(TypeKind.from(baseCtorParamTypes[i]), code.parameterSlot(i));
                }
                code.invokespecial(baseDesc, ConstantDescs.INIT_NAME, ctorMtd);
                code.return_();
            });

            if (isConnection) {
                cb.withMethodBody("newStatement", mtd(PreparedStatement.class, Method.class, Object[].class), ACC_FINAL, code -> {
                    code.aload(0);
                    code.aload(1);
                    code.aload(2);
                    code.invokestatic(CD_BYTECODE_DISPATCH, "newStatement",
                            mtd(PreparedStatement.class, ConnectionProxyLogic.class, Method.class, Object[].class));
                    code.areturn();
                });
            } else if (isStatement) {
                cb.withMethodBody("invokeExecuteTarget", mtd(Object.class, Method.class, Object[].class), ACC_FINAL, code -> {
                    code.aload(0);
                    code.loadConstant(tableId);
                    code.aload(1);
                    code.aload(2);
                    code.invokestatic(CD_BYTECODE_DISPATCH, "invokeExecuteTarget",
                            mtd(Object.class, StatementProxyLogic.class, int.class, Method.class, Object[].class));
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
     * Emits the bytecode body for a single JDBC interface method {@code m}, classifying it once at generation
     * time as (1) unrestricted, (2) intercepted restricted, or (3) direct pass-through restricted.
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
                    code.invokevirtual(CD_ABSTRACT_LOGIC, "doUnwrap", mtd(Object.class, Class.class));
                    code.areturn();
                    return;
                }
            }
            case "isWrapperFor" -> {
                if (paramCount == 1 && paramTypes[0] == Class.class) {
                    emitUnrestrictedTrace(code, tableId, paramTypes, methodIdx);
                    code.aload(0);
                    code.aload(1);
                    code.invokevirtual(CD_ABSTRACT_LOGIC, "doIsWrapperFor", mtd(boolean.class, Class.class));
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
                        tryBlock.invokevirtual(CD_CONN_LOGIC, "processIsValid", mtd(boolean.class, int.class));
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
                    code.invokestatic(CD_BYTECODE_DISPATCH, "processAbort",
                            mtd(void.class, ConnectionProxyLogic.class, int.class, Executor.class));
                    code.return_();
                    return;
                }
            }
        }

        // 2. Restricted methods — all pass through closed-check & MethodInvocation hooks first:
        emitRestrictedEntry(code, tableId, paramTypes, methodIdx);

        if (paramCount == 0 && name == getParentMethod) {
            code.aload(0);
            code.invokevirtual(CD_CHILD_LOGIC, "parentProxy", mtd(Object.class));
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
                            tryBlock.invokevirtual(CD_CONN_LOGIC, "afterSetAutoCommit", mtd(void.class, boolean.class));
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
            if (name.startsWith("set")) {
                if (paramCount >= 2) {
                    emitStatementSetBody(code, tableId, primaryIfaceDesc, m, mtd, paramTypes, returnType, methodIdx);
                    return;
                }
                if (paramCount == 1) {
                    code.aload(0);
                    code.invokevirtual(CD_STMT_LOGIC, "markEvictOnClose", MTD_VOID);
                }
            }
            if (name.startsWith("execute")) {
                emitStatementExecuteBody(code, tableId, primaryIfaceDesc, m, mtd, paramTypes, returnType, methodIdx);
                return;
            }
            switch (name) {
                case "closeOnCompletion" -> {
                    if (paramCount == 0) {
                        code.aload(0);
                        code.invokevirtual(CD_STMT_LOGIC, "markEvictOnClose", MTD_VOID);
                    }
                }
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
                        code.invokevirtual(CD_STMT_LOGIC, "beforeMoreResults", mtd(void.class, int.class));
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

    /** Emits {@code Connection.prepareStatement} or {@code prepareCall} with runtime {@code statementCache} check. */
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

    /** Invokes {@code this.target} inside a guarded block and wraps the returned raw child JDBC object in a proxy. */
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

    /** Emits {@code setXyz(...)}: invokes {@code this.target} first, then records parameters if {@code logSqlQueryParams}. */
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
            emitReturnAfter(tryBlock, returnType, after -> {
                after.aload(0);
                after.getfield(CD_STMT_LOGIC, "logSqlQueryParams", ConstantDescs.CD_boolean);
                after.ifThen(Opcode.IFNE, logBlock -> {
                    logBlock.aload(0);
                    emitBuildArgsArray(logBlock, paramTypes, paramTypeLabel);
                    logBlock.invokevirtual(CD_STMT_LOGIC, "recordSqlParam", MTD_OBJ_ARRAY_VOID);
                });
            });
        });
    }

    /** Emits {@code Statement.execute*} branching on {@code hasExecutionHooks} between hooked and direct fast paths. */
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
            code.invokevirtual(CD_STMT_LOGIC, "beforeExecuteWithSql", mtd(void.class, String.class));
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
                                emitReturnAfter(tryBlock, returnType, after -> {
                                    after.aload(0);
                                    after.invokevirtual(CD_STMT_LOGIC, "prepareForNextExecution", MTD_VOID);
                                });
                            },
                            catchBuilder -> catchBuilder.catching(ConstantDescs.CD_Throwable, catchBlock ->
                                    emitExceptionCatchBody(catchBlock, tableId, "handleDirectExecuteException",
                                            MTD_DISPATCH_HANDLE_DIRECT_EXEC_EX, paramTypes, methodIdx))
                    );
                });
    }

    /** Preserves an optional return value across {@code postAction}, then emits the typed return instruction. */
    private static void emitReturnAfter(CodeBuilder code, Class<?> returnType, Consumer<CodeBuilder> postAction) {
        if (returnType == void.class) {
            postAction.accept(code);
            code.return_();
        } else {
            var retKind = TypeKind.from(returnType);
            var resSlot = code.allocateLocal(retKind);
            code.storeLocal(retKind, resSlot);
            postAction.accept(code);
            code.loadLocal(retKind, resSlot);
            code.return_(retKind);
        }
    }

    /** Emits an optional {@code TRACE}-logging guard for unrestricted methods when {@code this.traceEntry} is {@code true}. */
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
     * Emits the entry guard for restricted JDBC methods, branching on {@code this.slowEntry} between zero-allocation
     * {@link AbstractProxyLogic#restrictedEntry()} and {@link #slowRestrictedEntry} (with hook argument write-back).
     */
    private static void emitRestrictedEntry(CodeBuilder code, int tableId, Class<?>[] paramTypes, int methodIdx) {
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

    /** Emits a guarded direct pass-through call to {@code this.target} and returns its typed result. */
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

    /** Emits an unboxed {@code invokeinterface} call against {@code this.target} from local JVM parameter slots. */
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

    /** Wraps {@code tryBody} in a {@code catch (Throwable)} block delegating to {@link #handleException}. */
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

    /** Boxes arguments only when {@code DEBUG} is enabled, invokes {@code handlerMethodName}, and throws the result. */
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
     * {@code baseClass} (e.g. {@code equals}, {@code hashCode}, {@code toString}); interface {@code default}
     * methods return {@code false} so underlying JDBC driver overrides are still proxied.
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

    /** Adapts reflective method {@code m} into a spreader {@link MethodHandle} of type {@code (receiverType, Object[])returnType}. */
    private static MethodHandle adaptSpreaderHandle(Method m, Class<?> receiverType, Class<?> returnType)
            throws IllegalAccessException {
        var mh = LOOKUP.unreflect(m);
        mh = m.getParameterCount() == 0
                ? MethodHandles.dropArguments(mh, 1, Object[].class)
                : mh.asSpreader(Object[].class, m.getParameterCount());
        return mh.asType(MethodType.methodType(returnType, receiverType, Object[].class));
    }

    /** Emits bytecode allocating a boxed {@code Object[]} of method parameters (optionally prefixed with {@code prefixElement}). */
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

    /** Loads a single parameter from {@code slot}, boxing primitives via {@code valueOf}. */
    private static void emitLoadAndBoxParam(CodeBuilder code, Class<?> pt, int slot) {
        if (!pt.isPrimitive()) {
            code.aload(slot);
        } else {
            var spec = PRIM_SPECS.get(pt);
            code.loadLocal(spec.kind, slot);
            code.invokestatic(spec.boxDesc, "valueOf", spec.boxMtd);
        }
    }

    /** Unpacks elements of a hook-processed {@code Object[]} back into the method's JVM parameter local slots. */
    private static void emitUnpackArgsArray(CodeBuilder code, int argsSlot, Class<?>[] paramTypes) {
        for (var i = 0; i < paramTypes.length; i++) {
            var pt = paramTypes[i];
            var slot = code.parameterSlot(i);
            if (!pt.isPrimitive() && pt != Object.class) {
                var targetDesc = cd(pt);
                code.ldc(targetDesc);
                code.aload(argsSlot);
                code.loadConstant(i);
                code.aaload();
                code.invokestatic(CD_BYTECODE_DISPATCH, "checkRefArg", MTD_DISPATCH_CHECK_REF_ARG);
                code.checkcast(targetDesc);
                code.astore(slot);
            } else {
                code.aload(argsSlot);
                code.loadConstant(i);
                code.aaload();
                if (!pt.isPrimitive()) {
                    code.astore(slot);
                } else {
                    var spec = PRIM_SPECS.get(pt);
                    code.invokestatic(CD_BYTECODE_DISPATCH, spec.widenHelper, spec.widenMtd);
                    code.storeLocal(spec.kind, slot);
                }
            }
        }
    }

    /** Converts the boxed {@link Object} returned by {@code executeWithHooks} to {@code rt} and emits the return instruction. */
    private static void emitUnboxOrCastAndReturn(CodeBuilder code, Class<?> rt) {
        if (rt == void.class) {
            code.pop();
            code.return_();
        } else if (!rt.isPrimitive()) {
            if (rt != Object.class) {
                code.checkcast(cd(rt));
            }
            code.areturn();
        } else {
            var spec = PRIM_SPECS.get(rt);
            code.checkcast(spec.boxDesc);
            code.invokevirtual(spec.boxDesc, spec.unboxMethod, spec.unboxMtd);
            code.return_(spec.kind);
        }
    }

    private static ClassDesc cd(Class<?> cls) {
        return cls.describeConstable().orElseThrow();
    }

    private static MethodTypeDesc mtd(Class<?> returnType, Class<?>... paramTypes) {
        return MethodType.methodType(returnType, paramTypes).describeConstable().orElseThrow();
    }

    private static MethodTypeDesc methodTypeDesc(Method m) {
        return mtd(m.getReturnType(), m.getParameterTypes());
    }
}
