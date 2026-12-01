/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import com.fbtberger.raft.StateMachine;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The application state machine of these tests: remembers every non-empty
 * command it applied, in order, and answers with the command itself. Its
 * snapshot is that list.
 */
final class RecordingStateMachine implements StateMachine {

    final List<byte[]> applied = new ArrayList<>();

    /** A copy taken under the lock, for tests in which Raft's applier thread is still running. */
    synchronized List<byte[]> appliedSoFar() {
        return new ArrayList<>(applied);
    }

    @Override
    public synchronized byte[] apply(byte[] command) {
        // A new Raft leader commits an empty no-op; it is not an application command.
        if (command.length > 0) {
            applied.add(command.clone());
        }
        return command;
    }

    @Override
    public synchronized byte[] read(byte[] query) {
        return Integer.toString(applied.size()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    @Override
    public synchronized byte[] takeSnapshot() {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(applied.size());
            for (byte[] command : applied) {
                out.writeInt(command.length);
                out.write(command);
            }
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void restoreSnapshot(byte[] snapshot) {
        applied.clear();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(snapshot))) {
            int size = in.readInt();
            for (int i = 0; i < size; i++) {
                byte[] command = new byte[in.readInt()];
                in.readFully(command);
                applied.add(command);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
