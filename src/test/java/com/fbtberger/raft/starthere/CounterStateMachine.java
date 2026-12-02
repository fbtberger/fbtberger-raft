/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.starthere;

import com.fbtberger.raft.StateMachine;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * The whole application of the Start Here guide (docs/start-here.md): one replicated counter.
 *
 * <p>Three methods are required: {@link #apply}, {@link #takeSnapshot} and
 * {@link #restoreSnapshot}. {@link #read} is optional and serves linearizable reads.
 * The class must be deterministic: the same commands in the same order give the same state
 * on every node.
 */
public final class CounterStateMachine implements StateMachine {

    private long value;

    /** Called on every node, in log order, once a command is committed. */
    @Override
    public synchronized byte[] apply(byte[] command) {
        if (command.length == 0) {
            return new byte[0];            // the no-op entry every new leader commits
        }
        String text = new String(command, StandardCharsets.UTF_8);
        if (!text.startsWith("ADD ")) {
            return ("ERR unknown command: " + text).getBytes(StandardCharsets.UTF_8);
        }
        value += Long.parseLong(text.substring(4));
        return Long.toString(value).getBytes(StandardCharsets.UTF_8);
    }

    /** Optional: answers {@code RaftClient.query}; never changes the state. */
    @Override
    public synchronized byte[] read(byte[] query) {
        return Long.toString(value).getBytes(StandardCharsets.UTF_8);
    }

    /** The complete state, so the log before it can be dropped. */
    @Override
    public synchronized byte[] takeSnapshot() {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    /** Replaces the state by a snapshot, at restart or when a node has fallen far behind. */
    @Override
    public synchronized void restoreSnapshot(byte[] snapshot) {
        value = snapshot.length == 0 ? 0 : ByteBuffer.wrap(snapshot).getLong();
    }
}
