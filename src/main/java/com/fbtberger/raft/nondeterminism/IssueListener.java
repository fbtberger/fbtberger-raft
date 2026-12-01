/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import com.fbtberger.raft.nondeterminism.proto.IssueResult;

/**
 * Told what the issuer did, for metrics. Called from
 * {@link ValueIssuerStateMachine#apply} on every node, once per issue command.
 *
 * <p>An implementation must not influence the result: it is called after the
 * values are fixed, and an exception it throws is logged and swallowed, because
 * an observer that failed on one node only would otherwise diverge the cluster.
 */
public interface IssueListener {

    /** A listener that does nothing. */
    IssueListener NOOP = new IssueListener() { };

    /** Values were issued. {@code result} has status {@code OK}. */
    default void issued(IssueResult result) {
    }

    /** An issue command was refused; nothing was issued. */
    default void refused(IssueResult.Status status) {
    }
}
