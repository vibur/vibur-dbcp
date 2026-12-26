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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.sql.SQLException;

/**
 * Java 10 reflective {@link InvocationHandler} dispatch template shared by all {@code *ReflectiveDispatch} classes.
 *
 * <p>Implements the common reflective entry flow ({@code TRACE} logging, unrestricted {@code Object}/{@code Wrapper}
 * methods, restricted closed/hook entry checks, and reflective {@code Method.invoke} target forwarding) on top of
 * {@link AbstractProxyLogic}.
 *
 * @author Simeon Malchev
 * @param <T> the proxied JDBC interface type
 */
@SuppressWarnings({"IfCanBeSwitch", "StringEquality"})
interface JdbcReflectiveDispatch<T> extends InvocationHandler {

    Object NO_RESULT = new Object();

    @Override
    default Object invoke(Object objProxy, Method method, Object[] args) throws SQLException {
        var logic = (AbstractProxyLogic<?>) this;
        if (logic.traceEntry) {
            logic.traceCall(method, args);
        }
        @SuppressWarnings("unchecked")
        var proxy = (T) objProxy;

        Object unrestrictedResult;
        if (!method.getName().startsWith("get") &&
            (unrestrictedResult = unrestrictedInvoke(proxy, method, args)) != NO_RESULT) {
            return unrestrictedResult;
        }

        if (logic.slowEntry) {
            logic.restrictedEntry(proxy, method, args);
        } else {
            logic.restrictedEntry();
        }

        return restrictedInvoke(proxy, method, args);
    }

    default Object unrestrictedInvoke(T proxy, Method method, Object[] args) throws SQLException {
        var methodName = method.getName();

        if (methodName == "equals") {
            return proxy == args[0];
        }
        if (methodName == "hashCode") {
            return System.identityHashCode(proxy);
        }
        if (methodName == "toString") {
            return toString();
        }
        if (methodName == "unwrap") {
            return ((AbstractProxyLogic<?>) this).doUnwrap((Class<?>) args[0]);
        }
        if (methodName == "isWrapperFor") {
            return ((AbstractProxyLogic<?>) this).doIsWrapperFor((Class<?>) args[0]);
        }

        return NO_RESULT;
    }

    default Object restrictedInvoke(T proxy, Method method, Object[] args) throws SQLException {
        return targetInvoke(method, args);
    }

    default Object targetInvoke(Method method, Object[] args) throws SQLException {
        var logic = (AbstractProxyLogic<?>) this;
        try {
            return method.invoke(logic.target, args);
        } catch (ReflectiveOperationException e) {
            if (e instanceof IllegalAccessException) {
                throw AbstractProxyLogic.unexpectedException(e);
            }
            throw logic.handleException(method, args, e.getCause() != null ? e.getCause() : e);
        }
    }
}
