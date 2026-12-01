/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import static org.assertj.core.api.Assertions.assertThat;

import com.fbtberger.raft.nondeterminism.example.CreateOrder;
import com.fbtberger.raft.InMemoryStorage;
import com.fbtberger.raft.RaftConfig;
import com.fbtberger.raft.RaftMetrics;
import com.fbtberger.raft.RaftNode;
import com.fbtberger.raft.ServerRole;
import com.fbtberger.raft.StateMachineRegistry;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The whole path through a real {@link RaftNode}: the node's own
 * {@code submitCommand} calls {@code prepare} as leader, appends to a real log,
 * applies, and takes real snapshots. A single node, so the election is
 * immediate and nothing here waits on a network.
 */
class NondeterminismRaftEndToEndTest {

    @TempDir
    Path directory;

    private final List<RaftNode> started = new ArrayList<>();

    @AfterEach
    void shutDown() {
        started.forEach(RaftNode::shutdown);
    }

    @Test
    void aRealLeaderStampsIssuesAndAppliesTheCompletedCommand() throws Exception {
        RecordingStateMachine orders = new RecordingStateMachine();
        RaftNode node = startLeader(new InMemoryStorage(), orders, 1_000);
        NondeterminismResolver resolver = resolverFor(node);
        long before = System.currentTimeMillis();

        resolver.submit(CreateOrder.newBuilder().setCustomer("acme").build());
        resolver.submit(CreateOrder.newBuilder().setCustomer("globex").build());

        assertThat(orders.applied).hasSize(2);
        CreateOrder first = CreateOrder.parseFrom(orders.applied.get(0));
        CreateOrder second = CreateOrder.parseFrom(orders.applied.get(1));
        assertThat(first.getOrderId()).isEqualTo(1);
        assertThat(second.getOrderId()).isEqualTo(2);
        assertThat(first.getCreatedAt()).isBetween(before, System.currentTimeMillis());
        assertThat(second.getCreatedAt()).isGreaterThanOrEqualTo(first.getCreatedAt());
        assertThat(second.getCorrelationId()).isNotEqualTo(first.getCorrelationId());
    }

    @Test
    void sequencesContinueAfterARestartFromARaftSnapshot() throws Exception {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = startLeader(storage, new RecordingStateMachine(), 3);
        NondeterminismResolver resolver = resolverFor(node);
        for (int i = 0; i < 4; i++) {
            resolver.submit(CreateOrder.getDefaultInstance()); // 8 log entries: well past the threshold
        }
        awaitSnapshot(node);
        node.shutdown();
        started.remove(node);

        // Same storage, brand-new state machines: all they know comes from the
        // snapshot and the entries behind it.
        RecordingStateMachine ordersAfterRestart = new RecordingStateMachine();
        RaftNode restarted = startLeader(storage, ordersAfterRestart, 3);
        resolverFor(restarted).submit(CreateOrder.getDefaultInstance());

        CreateOrder newest = CreateOrder.parseFrom(
                ordersAfterRestart.applied.get(ordersAfterRestart.applied.size() - 1));
        assertThat(newest.getOrderId()).isEqualTo(5);
        assertThat(ordersAfterRestart.applied).hasSize(5);
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static NondeterminismResolver resolverFor(RaftNode node) {
        return new NondeterminismResolver(
                (stateMachine, command) -> node.submitCommand(stateMachine, command).get(5, TimeUnit.SECONDS));
    }

    private RaftNode startLeader(InMemoryStorage storage, RecordingStateMachine application,
                                 int snapshotThreshold) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("node.id", "n1");
        properties.setProperty("node.port", "9091");
        properties.setProperty("data.dir", directory.resolve("data").toString());
        properties.setProperty("peer.n1", "localhost:9091");
        properties.setProperty("snapshot.threshold", Integer.toString(snapshotThreshold));
        Path file = Files.createTempFile(directory, "raft-", ".properties");
        try (OutputStream out = Files.newOutputStream(file)) {
            properties.store(out, null);
        }
        // The application state machine and the issuer side by side; Raft routes by name.
        StateMachineRegistry stateMachines = new StateMachineRegistry(application,
                Map.of(ValueIssuerStateMachine.NAME, new ValueIssuerStateMachine()));
        RaftNode node = new RaftNode(RaftConfig.load(file), storage, stateMachines, address -> null,
                RaftMetrics.noop());
        started.add(node);
        node.start();
        await("the single node becomes leader", () -> node.role() == ServerRole.LEADER);
        return node;
    }

    private static void awaitSnapshot(RaftNode node) throws InterruptedException {
        await("Raft takes a snapshot", () -> node.snapshotIndex() > 0);
    }

    private static void await(String what, java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as(what).isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
