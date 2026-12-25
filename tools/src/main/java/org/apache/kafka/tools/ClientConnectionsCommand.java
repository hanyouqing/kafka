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
package org.apache.kafka.tools;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ClientConnectionInfo;
import org.apache.kafka.clients.admin.ListClientConnectionsOptions;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.Exit;
import org.apache.kafka.server.util.CommandDefaultOptions;
import org.apache.kafka.server.util.CommandLineUtils;

import java.io.IOException;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import joptsimple.OptionSpec;

public class ClientConnectionsCommand {
    public static void main(String[] args) {
        Exit.exit(mainNoExit(args));
    }

    static int mainNoExit(String... args) {
        try {
            Options opts = new Options(args);
            try (Admin admin = Admin.create(opts.properties())) {
                return list(admin, opts.filters());
            }
        } catch (Exception e) {
            System.err.println(e.getMessage());
            return 1;
        }
    }

    static int list(Admin admin, ListClientConnectionsOptions filters) throws ExecutionException, InterruptedException {
        var brokers = admin.listClientConnections(filters).byBrokerId().get();
        System.out.println("BROKER-ID\tCONNECTION-ID\tPRINCIPAL\tCLIENT-ADDRESS\tPORT\tLISTENER\tPROTOCOL\tSOFTWARE\tCONNECTED-SINCE");
        int status = 0;
        for (var broker : brokers.entrySet()) {
            try {
                for (ClientConnectionInfo info : broker.getValue().get()) {
                    String row = String.format("%d\t%s\t%s\t%s\t%d\t%s\t%s\t%s/%s\t%s",
                        info.brokerId(), info.connectionId(), info.principal(), info.clientAddress().getHostAddress(),
                        info.clientPort(), info.listenerName(), info.securityProtocol(), info.softwareName(),
                        info.softwareVersion(), Instant.ofEpochMilli(info.connectedSince()));
                    System.out.println(row.replaceAll("[\\p{Cntrl}&&[^\\t]]", "?"));
                }
            } catch (ExecutionException e) {
                System.err.println("Broker " + broker.getKey() + " failed: " + e.getCause());
                status = 1;
            }
        }
        return status;
    }

    private static class Options extends CommandDefaultOptions {
        private final OptionSpec<String> bootstrap = parser.accepts("bootstrap-server", "Bootstrap servers.").withRequiredArg();
        private final OptionSpec<String> config = parser.accepts("command-config", "Admin properties file.").withRequiredArg();
        private final OptionSpec<Integer> brokers = parser.accepts("broker-id", "Comma-separated broker IDs.")
            .withRequiredArg().ofType(Integer.class).withValuesSeparatedBy(',');
        private final OptionSpec<String> principal = parser.accepts("principal", "Principal, e.g. User:alice.").withRequiredArg();
        private final OptionSpec<String> address = parser.accepts("client-address", "Client IP address.").withRequiredArg();
        private final OptionSpec<String> listener = parser.accepts("listener", "Listener name.").withRequiredArg();

        Options(String[] args) {
            super(args);
            OptionSpec<Void> list = parser.accepts("list", "List authenticated client connections.");
            options = parser.parse(args);
            CommandLineUtils.maybePrintHelpOrVersion(this, "List authenticated client connections.");
            CommandLineUtils.checkRequiredArgs(parser, options, bootstrap, list);
        }

        Properties properties() throws IOException {
            Properties properties = options.has(config) ? Utils.loadProps(options.valueOf(config)) : new Properties();
            properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, options.valueOf(bootstrap));
            return properties;
        }

        ListClientConnectionsOptions filters() {
            return new ListClientConnectionsOptions().brokerIds(options.valuesOf(brokers))
                .principalFilter(options.valueOf(principal)).clientAddressFilter(options.valueOf(address))
                .listenerFilter(options.valueOf(listener));
        }
    }
}
