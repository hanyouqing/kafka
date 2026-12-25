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

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.message.ListClientConnectionsResponseData.ConnectionInfo;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.internals.SecurityUtils;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.regex.Pattern;

/** An authenticated connection observed on a broker. */
@InterfaceAudience.Public
public class ClientConnectionInfo {
    private static final Pattern NUMERIC_ADDRESS = Pattern.compile("[0-9.]+|[0-9a-fA-F:.]*:[0-9a-fA-F:.]+(%[0-9]+)?");
    private final int brokerId;
    private final ConnectionInfo data;
    private final InetAddress clientAddress;

    ClientConnectionInfo(int brokerId, ConnectionInfo data) {
        this.brokerId = brokerId;
        this.data = data;
        String address = data.clientAddress();
        if (!NUMERIC_ADDRESS.matcher(address).matches())
            throw new KafkaException("Expected a numeric client address");
        try {
            clientAddress = InetAddress.getByName(address);
        } catch (UnknownHostException e) {
            throw new KafkaException(e);
        }
    }

    public int brokerId() {
        return brokerId;
    }

    public String connectionId() {
        return data.connectionId();
    }

    public KafkaPrincipal principal() {
        return SecurityUtils.parseKafkaPrincipal(data.principal());
    }

    public InetAddress clientAddress() {
        return clientAddress;
    }

    public int clientPort() {
        return data.clientPort();
    }

    public String listenerName() {
        return data.listenerName();
    }

    public SecurityProtocol securityProtocol() {
        return SecurityProtocol.forName(data.securityProtocol());
    }

    public String softwareName() {
        return data.softwareName();
    }

    public String softwareVersion() {
        return data.softwareVersion();
    }

    /** Broker registration time in milliseconds since the Unix epoch. */
    public long connectedSince() {
        return data.connectedSince();
    }
}
