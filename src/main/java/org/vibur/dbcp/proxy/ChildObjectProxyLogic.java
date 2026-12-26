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

import org.vibur.dbcp.ViburConfig;

/**
 * Shared base logic and state for child JDBC proxies ({@code Statement}, {@code ResultSet}, {@code DatabaseMetaData})
 * holding a reference back to their parent proxy.
 *
 * @author Simeon Malchev
 * @param <P> the parent proxy type
 * @param <T> the underlying child JDBC type
 */
abstract class ChildObjectProxyLogic<P, T> extends AbstractProxyLogic<T> {

    private final P parentProxy;

    ChildObjectProxyLogic(T targetChild, P parentProxy, ViburConfig config, ParentConnection parentConnection) {
        super(targetChild, config, parentConnection);
        assert parentProxy != null;
        assert parentConnection != null;
        this.parentProxy = parentProxy;
    }

    final P parentProxy() {
        return parentProxy;
    }
}
