/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.starthere;

import com.fbtberger.raft.RaftNodeConfiguration;
import com.fbtberger.raft.StateMachine;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * The Spring wiring of the Start Here guide: the application's state machine as a bean,
 * everything else (storage, transport, client service, metrics, health) from
 * {@link RaftNodeConfiguration}.
 */
@Configuration
@Import(RaftNodeConfiguration.class)
public class CounterNodeConfiguration {

    @Bean
    public StateMachine stateMachine() {
        return new CounterStateMachine();
    }
}
