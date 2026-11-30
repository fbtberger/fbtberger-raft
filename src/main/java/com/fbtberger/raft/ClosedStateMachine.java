/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * What a name leads to once the catalog has closed it: a state machine with no state that
 * refuses every command and query with the same answer on every server.
 *
 * <p>On the leader the refusal comes before the append, so normally nothing reaches the log.
 * An entry that was already in the log when the name was closed is refused when it is
 * applied; it stays in the log and changes nothing.
 */
final class ClosedStateMachine implements StateMachine {

    private final String name;
    private final String reason;
    private final String redirect;

    ClosedStateMachine(String name, String reason, String redirect) {
        this.name = name;
        this.reason = reason;
        this.redirect = redirect;
    }

    private StateMachineClosedException refusal() {
        return new StateMachineClosedException(name, reason, redirect);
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
        throw refusal();
    }

    @Override
    public byte[] takeSnapshot() {
        return new byte[0];
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
        // Nothing to restore: the catalog's section says that this name is closed.
    }
}
