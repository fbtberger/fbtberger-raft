/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.function.Supplier;

/**
 * What a name leads to while the catalog has frozen it: the state machine itself for
 * everything that leaves its state as it is, and a refusal for every command.
 *
 * <p>The state is fixed at the index of the freeze on every server. Queries are answered,
 * the snapshot section is written as before, and the section can be exported to take the
 * state to another group. A command that was already in the log behind the freeze is refused
 * when it is applied, with the same answer on every server.
 */
final class FrozenStateMachine implements StateMachine {

    private final String name;
    private final String redirect;
    private final StateMachine frozen;

    FrozenStateMachine(String name, String redirect, StateMachine frozen) {
        this.name = name;
        this.redirect = redirect;
        this.frozen = frozen;
    }

    /** The state machine that is frozen, to attach again when the freeze is taken back. */
    StateMachine frozen() {
        return frozen;
    }

    private StateMachineClosedException refusal() {
        return new StateMachineClosedException(name, CatalogEntry.Status.FROZEN.name(), redirect);
    }

    @Override
    public byte[] beforeAppend(LeaderAppend append, byte[] command) {
        throw refusal();
    }

    @Override
    public byte[] apply(byte[] command) {
        throw refusal();
    }

    @Override
    public byte[] read(byte[] query) {
        return frozen.read(query);
    }

    @Override
    public byte[] takeSnapshot() {
        return frozen.takeSnapshot();
    }

    @Override
    public Supplier<byte[]> prepareCowSnapshot() {
        return frozen.prepareCowSnapshot();
    }

    @Override
    public void writeSnapshot(OutputStream out) throws IOException {
        frozen.writeSnapshot(out);
    }

    @Override
    public SnapshotWriter prepareSnapshotWriter() {
        return frozen.prepareSnapshotWriter();
    }

    @Override
    public void restoreSnapshot(InputStream in) throws IOException {
        frozen.restoreSnapshot(in);
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
        frozen.restoreSnapshot(snapshot);
    }
}
