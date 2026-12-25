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
package org.apache.kafka.clients.admin;

import org.apache.kafka.common.annotation.InterfaceAudience;

import java.util.Collection;
import java.util.Set;

/** Exact match filters for {@link Admin#listClientConnections(ListClientConnectionsOptions)}. */
@InterfaceAudience.Public
public class ListClientConnectionsOptions extends AbstractOptions<ListClientConnectionsOptions> {
    private Collection<Integer> brokerIds = Set.of();
    private String principalFilter;
    private String clientAddressFilter;
    private String listenerFilter;

    /** Target brokers. An empty collection selects all brokers. */
    public ListClientConnectionsOptions brokerIds(Collection<Integer> brokerIds) {
        this.brokerIds = Set.copyOf(brokerIds);
        return this;
    }

    public Collection<Integer> brokerIds() {
        return brokerIds;
    }

    /** Principal including type, for example User:alice. */
    public ListClientConnectionsOptions principalFilter(String principalFilter) {
        this.principalFilter = principalFilter;
        return this;
    }

    public String principalFilter() {
        return principalFilter;
    }

    /** Numeric client IP address. */
    public ListClientConnectionsOptions clientAddressFilter(String clientAddressFilter) {
        this.clientAddressFilter = clientAddressFilter;
        return this;
    }

    public String clientAddressFilter() {
        return clientAddressFilter;
    }

    /** Broker listener name. */
    public ListClientConnectionsOptions listenerFilter(String listenerFilter) {
        this.listenerFilter = listenerFilter;
        return this;
    }

    public String listenerFilter() {
        return listenerFilter;
    }
}
