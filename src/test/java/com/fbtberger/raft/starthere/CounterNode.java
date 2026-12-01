/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.starthere;

import com.fbtberger.raft.RaftNode;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

/** The main class of the Start Here guide: one node of the counter cluster. */
public final class CounterNode {

    private CounterNode() {
    }

    public static void main(String[] args) throws InterruptedException {
        System.setProperty("raft.config.path", args[0]);       // node.properties of this node
        var context = new AnnotationConfigApplicationContext(CounterNodeConfiguration.class);
        context.getBean(RaftNode.class).start();
        Runtime.getRuntime().addShutdownHook(new Thread(context::close));
        Thread.currentThread().join();
    }
}
