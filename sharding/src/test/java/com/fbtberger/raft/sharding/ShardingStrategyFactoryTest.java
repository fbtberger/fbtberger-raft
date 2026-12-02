/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

package com.fbtberger.raft.sharding;

import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ShardingStrategyFactoryTest {

    /** A strategy of its own, as an application would bring it: everything to the first group. */
    public static final class FirstGroup implements ShardingStrategyFactory {
        @Override
        public ShardingStrategy over(Collection<String> groups) {
            List<String> ids = List.copyOf(groups);
            return new ShardingStrategy() {
                @Override
                public List<String> groups() {
                    return ids;
                }

                @Override
                public String groupFor(String key) {
                    return ids.get(0);
                }
            };
        }
    }

    @Test
    void theDefaultIsRendezvousHashing() {
        ShardingStrategy strategy = ShardingStrategyFactory.rendezvous().over(List.of("g1", "g2", "g3"));
        assertInstanceOf(RendezvousHash.class, strategy);
        RendezvousHash direct = new RendezvousHash(List.of("g3", "g2", "g1"));
        for (int i = 0; i < 200; i++) {
            assertEquals(direct.groupFor("user-" + i), strategy.groupFor("user-" + i));
        }
    }

    @Test
    void noClassNameMeansTheDefault() {
        assertInstanceOf(RendezvousHash.class, ShardingStrategyFactory.named(null).over(List.of("g1")));
        assertInstanceOf(RendezvousHash.class, ShardingStrategyFactory.named(" ").over(List.of("g1")));
    }

    @Test
    void aNamedFactoryReplacesTheAlgorithm() {
        ShardingStrategy strategy = ShardingStrategyFactory.named(FirstGroup.class.getName())
                .over(List.of("g2", "g1"));
        for (int i = 0; i < 50; i++) {
            assertEquals("g2", strategy.groupFor("user-" + i));
        }
    }

    @Test
    void aClassThatIsNoFactoryIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> ShardingStrategyFactory.named(String.class.getName()));
        assertThrows(IllegalArgumentException.class, () -> ShardingStrategyFactory.named("no.such.Factory"));
    }
}
