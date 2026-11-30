/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.client.RaftClient;
import com.fbtberger.raft.client.RaftClientException;
import com.fbtberger.raft.client.ReadMode;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A client that names a retired state machine learns it from the first node it asks, with
 * the reason and the redirect, instead of walking the cluster for a leader that would say
 * the same.
 */
class ClosedStateMachineOverGrpcTest {

    private RaftNode node;
    private Server server;
    private RaftClient client;

    @AfterEach
    void tearDown() {
        if (client != null) client.close();
        if (server != null) server.shutdownNow();
        if (node != null) node.shutdown();
    }

    @Test
    void aRetiredStateMachineIsReportedAsClosedWithItsRedirect() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        Properties props = new Properties();
        props.setProperty("node.id", "n1");
        props.setProperty("node.port", Integer.toString(port));
        props.setProperty("data.dir", "/tmp/raft-closed-test");
        props.setProperty("peer.n1", "localhost:" + port);
        Path cfg = Files.createTempFile("raft-closed-", ".properties");
        try (var out = Files.newOutputStream(cfg)) {
            props.store(out, null);
        }
        StateMachineProvider provider = new StateMachineProvider() {
            @Override
            public String type() {
                return "kv";
            }

            @Override
            public StateMachine open(CatalogEntry entry) {
                return new KeyValueStateMachine();
            }
        };
        node = new RaftNode(RaftConfig.load(cfg), new InMemoryStorage(),
                StateMachineRegistry.of(new KeyValueStateMachine(), List.of(), List.of(provider)),
                addr -> null, RaftMetrics.noop());
        server = ServerBuilder.forPort(port).addService(new RaftClientGrpcService(node)).build().start();
        node.start();
        Await.until("single node becomes leader", 2_000, () -> node.role() == ServerRole.LEADER);
        client = new RaftClient(Map.of("n1", "localhost:" + port));

        client.submit(StateMachineCatalog.NAME, StateMachineCatalog.register("kv.alice", "kv", new byte[0]));
        client.submit("kv.alice", utf8("SET a 1"));
        client.submit(StateMachineCatalog.NAME, StateMachineCatalog.retire("kv.alice", "g2"));

        RaftClientException submit = assertThrows(RaftClientException.class,
                () -> client.submit("kv.alice", utf8("SET a 2")));
        RaftClientException query = assertThrows(RaftClientException.class,
                () -> client.query("kv.alice", utf8("GET a"), Duration.ofSeconds(2), ReadMode.READ_INDEX));
        RaftClientException duplicate = assertThrows(RaftClientException.class,
                () -> client.submit(StateMachineCatalog.NAME, StateMachineCatalog.register("kv.alice", "kv", new byte[0])));

        assertTrue(submit.closed());
        assertEquals("RETIRED", submit.closedReason());
        assertEquals("g2", submit.redirect());
        assertTrue(query.closed());
        assertFalse(duplicate.closed());
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
