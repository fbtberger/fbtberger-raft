/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Registers the Micrometer counters of the issuer. Import it next to
 * {@link NondeterminismConfiguration} on a server node that has a
 * {@link MeterRegistry}; it is a class of its own so that an application without
 * Micrometer never loads a type that mentions it.
 */
@Configuration(proxyBeanMethods = false)
public class NondeterminismMetricsConfiguration {

    @Bean
    public IssueListener issueListener(MeterRegistry registry) {
        return new MicrometerIssueListener(registry);
    }
}
