/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.client;

/**
 * Thrown by {@link RaftClient} when a command could not be submitted -- either
 * because no reachable node in the cluster currently accepted it as leader, or
 * because the leader that did accept it reported an error applying it. Checked
 * deliberately: a caller talking to a distributed system should decide explicitly
 * whether and how to retry, rather than have that decision made implicitly by
 * letting an unchecked exception propagate.
 */
public final class RaftClientException extends Exception {

    public RaftClientException(String message) {
        super(message);
    }

    public RaftClientException(String message, Throwable cause) {
        super(message, cause);
    }

    private boolean overloaded;

    /** The leader was reached and kept refusing the request because it is overloaded. */
    static RaftClientException overloaded(String message) {
        RaftClientException e = new RaftClientException(message);
        e.overloaded = true;
        return e;
    }

    private String closedReason = "";
    private String redirect = "";

    /** The group's catalog has closed the state machine the request named. */
    static RaftClientException closed(String message, String reason, String redirect) {
        RaftClientException e = new RaftClientException(message);
        e.closedReason = reason;
        e.redirect = redirect;
        return e;
    }

    /**
     * True if the request named a state machine the group has closed, for example a retired
     * one. Every node answers the same and nothing was applied; see {@link #redirect()}.
     */
    public boolean closed() {
        return !closedReason.isEmpty();
    }

    /** Why the state machine is closed, for example {@code RETIRED}; empty if it is not. */
    public String closedReason() {
        return closedReason;
    }

    /** Where the closed state machine's state lives now, if the group knows; else empty. */
    public String redirect() {
        return redirect;
    }

    /**
     * True if the cluster has a leader and it refused the request for load, every time
     * this client asked. Nothing was applied. This is the one failure where trying again
     * straight away makes things worse: slow down, or shed the work.
     */
    public boolean overloaded() {
        return overloaded;
    }
}
