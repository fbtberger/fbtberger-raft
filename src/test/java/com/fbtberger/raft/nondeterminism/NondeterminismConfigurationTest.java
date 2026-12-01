/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import static org.assertj.core.api.Assertions.assertThat;

import com.fbtberger.raft.nondeterminism.example.CreateOrder;
import com.fbtberger.raft.LeaderPreparation;
import com.fbtberger.raft.StateMachine;
import com.fbtberger.raft.StateMachineRegistration;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/** The wiring as an application would write it: Spring builds everything, nothing is new-ed by hand. */
class NondeterminismConfigurationTest {

    /** A server node's state machines and a client's resolver, in one context. */
    @Configuration(proxyBeanMethods = false)
    @Import({NondeterminismConfiguration.class, ValueIssuerConfiguration.class})
    static class OrdersConfiguration {

        /** The application's state machine: the only StateMachine bean, not primary, not wrapped. */
        @Bean
        RecordingStateMachine orders() {
            return new RecordingStateMachine();
        }

        /**
         * Stands in for RaftClient::submit and for Raft's routing: a command goes to
         * the state machine its name addresses, and the leader prepares it first if
         * that state machine asks for it.
         */
        @Bean
        CommandSubmitter commandSubmitter(StateMachine application, StateMachineRegistration registration) {
            AtomicLong index = new AtomicLong();
            return (name, command) -> {
                if (name.isEmpty()) {
                    return application.apply(index.incrementAndGet(), command);
                }
                assertThat(name).isEqualTo(registration.name());
                StateMachine named = registration.stateMachine();
                return named.apply(index.incrementAndGet(), ((LeaderPreparation) named).prepare(command));
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Import({OrdersConfiguration.class, NondeterminismMetricsConfiguration.class})
    static class OrdersWithMetricsConfiguration {

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Test
    void theImportedConfigurationsWireResolverIssuerAndMetrics() throws Exception {
        try (AnnotationConfigApplicationContext context =
                     new AnnotationConfigApplicationContext(OrdersWithMetricsConfiguration.class)) {
            NondeterminismResolver resolver = context.getBean(NondeterminismResolver.class);
            long before = System.currentTimeMillis();

            resolver.submit(CreateOrder.newBuilder().setCustomer("acme").build());

            CreateOrder applied = CreateOrder.parseFrom(context.getBean(RecordingStateMachine.class).applied.get(0));
            assertThat(applied.getOrderId()).isEqualTo(1);
            assertThat(applied.getCreatedAt()).isBetween(before, System.currentTimeMillis());
            assertThat(context.getBean(IssueListener.class)).isInstanceOf(MicrometerIssueListener.class);
            assertThat(context.getBean(MeterRegistry.class)
                    .get(MicrometerIssueListener.ISSUED).tag("kind", "sequence").counter().count()).isEqualTo(1);
        }
    }

    @Test
    void theIssuerIsARegistrationBesideTheApplicationNotASecondStateMachineBean() {
        try (AnnotationConfigApplicationContext context =
                     new AnnotationConfigApplicationContext(OrdersConfiguration.class)) {
            StateMachineRegistration registration = context.getBean(StateMachineRegistration.class);

            assertThat(registration.name()).isEqualTo(ValueIssuerStateMachine.NAME);
            assertThat(registration.stateMachine()).isInstanceOf(ValueIssuerStateMachine.class);
            assertThat(context.getBeansOfType(StateMachine.class)).containsOnlyKeys("orders");
        }
    }

    @Test
    void withoutMicrometerTheIssuerWorksWithoutAListener() throws Exception {
        try (AnnotationConfigApplicationContext context =
                     new AnnotationConfigApplicationContext(OrdersConfiguration.class)) {
            assertThat(context.getBeansOfType(IssueListener.class)).isEmpty();

            context.getBean(NondeterminismResolver.class).submit(CreateOrder.getDefaultInstance());

            assertThat(context.getBean(RecordingStateMachine.class).applied).hasSize(1);
        }
    }

    @Test
    void twoResolutionsWithTheSystemSourceGetDifferentUuids() {
        try (AnnotationConfigApplicationContext context =
                     new AnnotationConfigApplicationContext(OrdersConfiguration.class)) {
            NondeterminismResolver resolver = context.getBean(NondeterminismResolver.class);

            String first = resolver.resolve(CreateOrder.getDefaultInstance()).getCorrelationId();
            String second = resolver.resolve(CreateOrder.getDefaultInstance()).getCorrelationId();

            assertThat(first).isNotEqualTo(second);
        }
    }
}
