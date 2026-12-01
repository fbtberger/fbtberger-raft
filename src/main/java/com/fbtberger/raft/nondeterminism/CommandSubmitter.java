/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

/**
 * The resolver's only way to the cluster: hand a command for one of the
 * cluster's state machines to the Raft leader and return what that state
 * machine answered.
 *
 * <p>A port, so the resolver knows nothing about how a command travels. Two
 * bindings exist in practice, and both are one line:
 * <pre>
 *   CommandSubmitter overTheWire = raftClient::submit;                        // a client process
 *   CommandSubmitter inProcess   = (stateMachine, command) -&gt;
 *           raftNode.submitCommand(stateMachine, command).get();              // on a node
 * </pre>
 *
 * <p>The resolver uses two names: {@link ValueIssuerStateMachine#NAME} for the
 * issue command, and {@link #APPLICATION} for the completed command.
 *
 * <p>Whatever the binding does about a changed leader -- follow a hint, retry --
 * is its business. The resolver only requires that a returned result is the
 * result of a <em>committed</em> command.
 */
@FunctionalInterface
public interface CommandSubmitter {

    /** The name of the application state machine, as fbtberger-raft defines it: the empty string. */
    String APPLICATION = "";

    /**
     * Submits {@code command} and blocks until it is committed and applied.
     *
     * @param stateMachine the name the addressed state machine is registered under,
     *                     or {@link #APPLICATION}
     * @param command      the command bytes, exactly as that state machine will see them
     * @return that state machine's result for this command
     * @throws Exception if the command could not be committed
     */
    byte[] submit(String stateMachine, byte[] command) throws Exception;
}
