/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * A command or query named a state machine the catalog has closed. Unlike an unknown name this is
 * no installation mistake: every server of the group refuses alike, and the state machine's state
 * is unchanged.
 */
public class StateMachineClosedException extends UnknownStateMachineException {

  private static final long serialVersionUID = 1L;

  private final String reason;
  private final String redirect;

  public StateMachineClosedException(String stateMachine, String reason, String redirect) {
    super(
        stateMachine,
        "state machine '"
            + stateMachine
            + "' is closed: "
            + reason
            + (redirect.isEmpty() ? "" : ", now at '" + redirect + "'"));
    this.reason = reason;
    this.redirect = redirect;
  }

  /** Why it is closed, for example {@code RETIRED}. */
  public String reason() {
    return reason;
  }

  /** Where its state lives now, or the empty string. */
  public String redirect() {
    return redirect;
  }
}
