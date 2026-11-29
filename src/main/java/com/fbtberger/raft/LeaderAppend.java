/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * What the leader does with a command at the moment it is about to append it, by the kind of
 * state machine the command is for. {@code RaftNode} hands itself to the state machine through
 * {@link StateMachine#beforeAppend}, and the state machine answers with the method that is
 * meant for its kind: a plain {@link StateMachine} with {@link #asSubmitted}, a
 * {@link LeaderPreparation} with {@link #prepared}. So the node never asks a state machine
 * what it is; the state machine says so itself.
 *
 * <p>Implemented by {@code RaftNode} only. State machines do not implement it and call
 * nothing else on it.
 */
public interface LeaderAppend {

    /** A state machine without preparation: the command is appended as it was submitted. */
    byte[] asSubmitted(StateMachine stateMachine, byte[] command);

    /**
     * A state machine with {@link LeaderPreparation}: the command is appended as its
     * {@code prepare} returns it.
     */
    byte[] prepared(LeaderPreparation stateMachine, byte[] command);
}
