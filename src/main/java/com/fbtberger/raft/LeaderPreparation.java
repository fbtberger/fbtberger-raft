/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * Implemented, in addition to {@link StateMachine}, by a state machine that needs
 * one look at a command <em>on the leader</em> before the command is appended to
 * the log. What {@link #prepare} returns is what gets appended, replicated and
 * later handed to {@link StateMachine#apply(long, byte[])} on every server --
 * including the leader itself.
 *
 * <p>{@code prepare} is deliberately not part of {@link StateMachine}. Almost no
 * state machine needs it, and one that does not should not carry a method that
 * invites it to put a clock or a random number into its commands. A state machine
 * that implements this interface announces itself to {@code RaftNode} through
 * {@link #beforeAppend}; the node does not inspect its type.
 *
 * <p>This is the only place such a state machine may put something
 * non-deterministic into a command. {@code apply} runs on every server and must
 * compute the same thing everywhere, so it cannot read a clock or draw a random
 * number. The leader can: whatever it writes here is fixed in the log entry, and
 * the followers replicate the value rather than recompute it.
 *
 * <p>Obligations on implementations:
 * <ol>
 *   <li><b>Be fast and do no I/O.</b> {@code RaftNode} calls this under the Raft
 *       lock, between the leadership check and the append.</li>
 *   <li><b>Do not change state.</b> The command is not committed yet and may
 *       never be: a leader that loses its term discards uncommitted entries.
 *       State changes belong in {@code apply}.</li>
 *   <li><b>Do not rely on being called.</b> It runs once per client submission
 *       on the server that was leader at that moment, and never on replay. A
 *       command that needed preparing and did not get it must be recognisable
 *       as such in {@code apply}.</li>
 * </ol>
 *
 * <p>An exception thrown here fails the client's request and appends nothing, and
 * so does a {@code null} result.
 */
public interface LeaderPreparation extends StateMachine {

    /** Returns the command as it is to be appended to the log. */
    byte[] prepare(byte[] command);

    /**
     * What the leader knows about its own leadership at the moment it prepares a command.
     * Both values are read under the Raft lock that also covers the append, so they are true
     * for exactly the log position the prepared command gets.
     *
     * @param term     the term this server leads in. Commands prepared under the same term
     *                 were appended by one unbroken leadership, in the order they were
     *                 prepared. A different term means the leadership was lost in between:
     *                 what was prepared under an earlier term and has not been applied since
     *                 may never be.
     * @param caughtUp whether this leader has applied the first entry of its own term (the
     *                 no-op it appends on election), and with it every entry of earlier terms
     *                 in its log. While this is {@code false} the log may hold entries of an
     *                 earlier leader that this server's state machine has not seen yet. Once
     *                 it is {@code true}, every entry the state machine has not applied was
     *                 appended by this leader in this term.
     */
    record Leadership(long term, boolean caughtUp) {}

    /**
     * Like {@link #prepare(byte[])}, with what the leader knows about its leadership.
     * {@code RaftNode} calls this method; the default hands the command to
     * {@link #prepare(byte[])}.
     *
     * <p>For a state machine that decides here whether a command may be appended at all:
     * one that compares what the command was built on with what it has applied and with
     * what it has prepared since. Such a state machine has to know that no entry of another
     * leader lies unapplied in the log ({@link Leadership#caughtUp()}), and has to forget
     * what it prepared under an earlier term ({@link Leadership#term()}). The bookkeeping it
     * keeps for that is not replicated state: it is lost with the leadership and must be.
     * The obligations above hold here as well; throwing is how the command is refused.
     */
    default byte[] prepare(Leadership leadership, byte[] command) {
        return prepare(command);
    }

    /** This state machine prepares: its half of the double dispatch with {@code RaftNode}. */
    @Override
    default byte[] beforeAppend(LeaderAppend append, byte[] command) {
        return append.prepared(this, command);
    }
}
