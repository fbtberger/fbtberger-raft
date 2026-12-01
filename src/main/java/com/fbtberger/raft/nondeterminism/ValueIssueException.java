/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

/**
 * The cluster did not issue the values a command needs, so the command was not
 * sent. Nothing was applied on the command's behalf; values that were issued
 * and are now unused are merely gaps.
 */
public class ValueIssueException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ValueIssueException(String message) {
        super(message);
    }

    public ValueIssueException(String message, Throwable cause) {
        super(message, cause);
    }
}
