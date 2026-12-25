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

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.internals.KafkaFutureImpl;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/** Results of listing client connections, grouped by broker. */
@InterfaceAudience.Public
public class ListClientConnectionsResult {
    private final KafkaFuture<Map<Integer, KafkaFuture<Collection<ClientConnectionInfo>>>> brokers;

    ListClientConnectionsResult(KafkaFuture<Map<Integer, KafkaFuture<Collection<ClientConnectionInfo>>>> brokers) {
        this.brokers = brokers;
    }

    /** Individual results remain available when another broker fails. */
    public KafkaFuture<Map<Integer, KafkaFuture<Collection<ClientConnectionInfo>>>> byBrokerId() {
        return brokers;
    }

    /** All connections grouped by broker. Fails if any broker fails. */
    public KafkaFuture<Map<Integer, Collection<ClientConnectionInfo>>> allByBrokerId() {
        KafkaFutureImpl<Map<Integer, Collection<ClientConnectionInfo>>> result = new KafkaFutureImpl<>();
        brokers.whenComplete((futures, error) -> {
            if (error != null) {
                result.completeExceptionally(error);
                return;
            }
            Map<Integer, Collection<ClientConnectionInfo>> connections = new ConcurrentHashMap<>();
            KafkaFuture<?>[] collected = futures.entrySet().stream()
                .map(entry -> entry.getValue().thenApply(list -> connections.put(entry.getKey(), list)))
                .toArray(KafkaFuture<?>[]::new);
            KafkaFuture.allOf(collected).whenComplete((ignored, failure) -> {
                if (failure != null)
                    result.completeExceptionally(failure);
                else
                    result.complete(Map.copyOf(connections));
            });
        });
        return result;
    }

    /** All connections. Fails if any broker fails. */
    public KafkaFuture<Collection<ClientConnectionInfo>> all() {
        return allByBrokerId().thenApply(map -> map.values().stream().flatMap(Collection::stream).collect(Collectors.toList()));
    }
}
