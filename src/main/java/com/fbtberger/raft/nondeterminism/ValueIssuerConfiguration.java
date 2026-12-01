/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import com.fbtberger.raft.StateMachineRegistration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring wiring for a server node: registers the value issuer with the node's
 * {@code RaftNode} as a state machine of its own, under
 * {@link ValueIssuerStateMachine#NAME}.
 *
 * <pre>
 *   &#64;Configuration
 *   &#64;Import({RaftNodeConfiguration.class, ValueIssuerConfiguration.class,
 *            NondeterminismMetricsConfiguration.class})
 *   class OrdersNodeConfiguration {
 *
 *       &#64;Bean StateMachine stateMachine() {      // the application's, and the only StateMachine bean
 *           return new OrdersStateMachine();
 *       }
 *   }
 * </pre>
 *
 * <p>The issuer is published as a {@link StateMachineRegistration}, not as a
 * {@code StateMachine} bean. The application's state machine therefore stays the
 * only bean of that type: nothing is wrapped and nothing has to be marked
 * primary. fbtberger-raft's {@code RaftNodeConfiguration} collects every
 * registration; a node built by hand passes the issuer to
 * {@code StateMachineRegistry} itself.
 *
 * <p>Every server of the cluster must import this, and every server must run a
 * fbtberger-raft version with named state machines before the first command
 * with a marked field is sent.
 *
 * <p>The {@link IssueListener} comes from
 * {@link NondeterminismMetricsConfiguration} when Micrometer is in use, and is
 * {@link IssueListener#NOOP} otherwise.
 */
@Configuration(proxyBeanMethods = false)
public class ValueIssuerConfiguration {

    @Bean
    public LeaderValueSource leaderValueSource() {
        return LeaderValueSource.system();
    }

    @Bean
    public StateMachineRegistration valueIssuerRegistration(LeaderValueSource source,
                                                           ObjectProvider<IssueListener> listener) {
        return new StateMachineRegistration(ValueIssuerStateMachine.NAME,
                new ValueIssuerStateMachine(source, listener.getIfAvailable(() -> IssueListener.NOOP)));
    }
}
