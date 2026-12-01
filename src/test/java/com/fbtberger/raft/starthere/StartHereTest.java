/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.starthere;

import com.fbtberger.raft.RaftNode;
import com.fbtberger.raft.ServerRole;
import com.fbtberger.raft.StateMachine;
import com.fbtberger.raft.client.RaftClient;
import com.fbtberger.raft.client.RaftClientException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.io.OutputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Runs the application of docs/start-here.md as the guide describes it: three nodes started
 * from {@link CounterNodeConfiguration}, a {@link RaftClient} over gRPC, the loss of the
 * leader and the return of that node. The guide may only promise what this test shows.
 */
class StartHereTest {

    @TempDir
    Path dir;

    private final Map<String, String> addresses = new LinkedHashMap<>();
    private final Map<String, AnnotationConfigApplicationContext> nodes = new LinkedHashMap<>();

    @AfterEach
    void stopAll() {
        nodes.values().forEach(AnnotationConfigApplicationContext::close);
    }

    @Test
    @Timeout(120)
    @DisplayName("Three counter nodes agree, survive the loss of the leader, and the node catches up when it returns")
    void theCounterClusterOfTheGuide() throws Exception {
        for (String id : new String[] {"n1", "n2", "n3"}) {
            addresses.put(id, "localhost:" + freePort());
        }
        for (String id : addresses.keySet()) {
            start(id);
        }

        try (RaftClient client = new RaftClient(addresses)) {
            assertEquals("5", submit(client, "ADD 5"));
            assertEquals("12", submit(client, "ADD 7"));
            assertEquals("12", text(client.query(new byte[0])));

            String leader = leader();
            nodes.remove(leader).close();

            assertEquals("13", submit(client, "ADD 1"));
            assertEquals("13", text(client.query(new byte[0])));

            start(leader);
            StateMachine returned = nodes.get(leader).getBean(StateMachine.class);
            long deadline = System.nanoTime() + 30_000_000_000L;
            while (!"13".equals(text(returned.read(new byte[0])))) {
                if (System.nanoTime() > deadline) {
                    fail("the returned node did not catch up, counter=" + text(returned.read(new byte[0])));
                }
                Thread.sleep(50);
            }
        }
    }

    private void start(String id) throws Exception {
        Properties props = new Properties();
        props.setProperty("node.id", id);
        props.setProperty("node.port", addresses.get(id).substring("localhost:".length()));
        props.setProperty("data.dir", Files.createDirectories(dir.resolve(id)).toString());
        addresses.forEach((peer, address) -> props.setProperty("peer." + peer, address));
        Path file = dir.resolve(id + ".properties");
        try (OutputStream out = Files.newOutputStream(file)) {
            props.store(out, null);
        }
        System.setProperty("raft.config.path", file.toString());
        try {
            var context = new AnnotationConfigApplicationContext(CounterNodeConfiguration.class);
            nodes.put(id, context);
            context.getBean(RaftNode.class).start();
        } finally {
            System.clearProperty("raft.config.path");
        }
    }

    private String leader() throws InterruptedException {
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (System.nanoTime() < deadline) {
            for (var node : nodes.entrySet()) {
                if (node.getValue().getBean(RaftNode.class).role() == ServerRole.LEADER) {
                    return node.getKey();
                }
            }
            Thread.sleep(50);
        }
        return fail("no leader");
    }

    /** An application retries while the cluster elects a leader; exactly-once makes that safe. */
    private static String submit(RaftClient client, String command) throws InterruptedException {
        RaftClientException last = null;
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (System.nanoTime() < deadline) {
            try {
                byte[] answer = client.submit(command.getBytes(StandardCharsets.UTF_8));
                assertNotNull(answer);
                return text(answer);
            } catch (RaftClientException e) {
                last = e;
                Thread.sleep(100);
            }
        }
        return fail("command not accepted: " + command, last);
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
