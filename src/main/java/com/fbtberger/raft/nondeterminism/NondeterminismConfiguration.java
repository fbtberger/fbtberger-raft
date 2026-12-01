/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring wiring for the client side: the resolver.
 *
 * <pre>
 *   &#64;Configuration
 *   &#64;Import(NondeterminismConfiguration.class)
 *   class OrdersClientConfiguration {
 *
 *       &#64;Bean CommandSubmitter commandSubmitter(RaftClient client) {
 *           return client::submit;
 *       }
 *   }
 * </pre>
 *
 * <p>The application supplies the {@link CommandSubmitter}; this class knows
 * nothing about how a command reaches the cluster. A server node imports
 * {@link ValueIssuerConfiguration} instead, or as well.
 *
 * <p>Spring is a compile-only dependency of this library: importing this class
 * is what requires it.
 */
@Configuration(proxyBeanMethods = false)
public class NondeterminismConfiguration {

    @Bean
    public NondeterminismResolver nondeterminismResolver(CommandSubmitter submitter) {
        return new NondeterminismResolver(submitter);
    }
}
