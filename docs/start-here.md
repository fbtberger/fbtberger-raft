# Raftwerk – Start Here

This guide shows what you write to turn a Java service into a complete, fault-tolerant
Raft application with Raftwerk, and what Raftwerk does for you. It ends with the optional
interfaces you add only when you need them.

A complete, running example of everything in this guide lives in the test sources and is
run by the build:
`src/test/java/com/fbtberger/raft/starthere/` – `CounterStateMachine`,
`CounterNodeConfiguration`, `CounterNode` and `StartHereTest` (three nodes, a client, the
loss of the leader and the return of that node).

## What you write, what Raftwerk does

| You write | Raftwerk does |
|---|---|
| **One class** implementing `StateMachine`: how a command changes your state, how a snapshot is written and read | Leader election, log replication, commit, crash recovery from its write-ahead log |
| **One Spring `@Configuration`** that registers that class as a bean and imports `RaftNodeConfiguration` | Storage, node-to-node transport (gRPC by default), the client gRPC service, snapshots and log compaction, metrics, health checks |
| **One `node.properties`** per node | Membership changes, leadership transfer, linearizable reads, exactly-once commands |
| **A client** that sends commands with `RaftClient` | Finding the leader, retries, failover between nodes |

That is all a complete Raft application needs: **one interface, one bean, one file per
node.** Everything after step 6 is optional.

## Step 1 – Add the dependency

```kotlin
dependencies {
    implementation("com.fbtberger:fbtberger-raft:1.0.0")
}
```

The artifact keeps its technical name `fbtberger-raft`; the product is called Raftwerk.
Java 17 or later.

## Step 2 – Implement `StateMachine`

`com.fbtberger.raft.StateMachine` is the one interface every Raftwerk application
implements. Three methods are required, one is optional:

| Method | Required | Called |
|---|---|---|
| `byte[] apply(byte[] command)` | yes | on **every** node, in log order, once the command is committed |
| `byte[] takeSnapshot()` | yes | when the log has grown past `snapshot.threshold` entries |
| `void restoreSnapshot(byte[] snapshot)` | yes | at restart, and when a node is too far behind to catch up from the log |
| `byte[] read(byte[] query)` | no | for linearizable reads (`RaftClient.query`); never changes state |

The counter of the example, complete:

```java
public final class CounterStateMachine implements StateMachine {

    private long value;

    @Override
    public synchronized byte[] apply(byte[] command) {
        if (command.length == 0) {
            return new byte[0];            // the no-op entry every new leader commits
        }
        String text = new String(command, UTF_8);
        if (!text.startsWith("ADD ")) {
            return ("ERR unknown command: " + text).getBytes(UTF_8);
        }
        value += Long.parseLong(text.substring(4));
        return Long.toString(value).getBytes(UTF_8);
    }

    @Override
    public synchronized byte[] read(byte[] query) {
        return Long.toString(value).getBytes(UTF_8);
    }

    @Override
    public synchronized byte[] takeSnapshot() {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    @Override
    public synchronized void restoreSnapshot(byte[] snapshot) {
        value = snapshot.length == 0 ? 0 : ByteBuffer.wrap(snapshot).getLong();
    }
}
```

**The rules a state machine must keep** – this is where Raft applications go wrong:

1. **Deterministic.** The same commands in the same order must give the same state and the
   same answer on every node. `apply` never reads a clock, draws a random number, generates
   a UUID or calls another service. If a command needs such a value, let the leader fix it
   into the command (step 7, value issuer).
2. **An empty command is the no-op.** Every new leader commits one; answer it with an empty
   array and change nothing.
3. **Check before, not during, apply.** Business checks (permissions, versions, validation)
   belong in your service *before* it submits the command, or on the leader in
   `LeaderPreparation` (step 7). `apply` may refuse only for technical reasons, such as an
   update of an object that does not exist. A command that reached the log has been agreed
   on; refusing it on some nodes and not on others splits the state.
4. **The snapshot is the whole state.** After `restoreSnapshot` the state machine must be
   exactly what it was when the snapshot was taken; the log before it is deleted.
5. **Commands and snapshots are bytes.** Use any encoding you like; Protobuf is what the
   other fbt Berger services use. Keep the encoding backwards compatible: old log entries are
   replayed by new code.

## Step 3 – Wire it with Spring

Raftwerk is wired by `RaftNodeConfiguration`. Import it and register your state machine
as the `StateMachine` bean; the library's demo state machine then steps aside.

```java
@Configuration
@Import(RaftNodeConfiguration.class)
public class CounterNodeConfiguration {

    @Bean
    public StateMachine stateMachine() {
        return new CounterStateMachine();
    }
}
```

Every other part (storage, transport, token verifier) can be replaced the same way, by a
bean of its type; see step 7.

## Step 4 – Configure each node

One properties file per node. The peers list every voting member, the node itself included.

```properties
node.id=n1
node.port=9091
data.dir=/var/lib/counter/n1
peer.n1=host1:9091
peer.n2=host2:9091
peer.n3=host3:9091

# optional
snapshot.threshold=10000
metrics.port=9100          # /metrics (Prometheus), /health, /ready
```

Three nodes survive the loss of any one. Two data nodes and a witness
(`node.witness=true` on the third: votes and keeps the log, no state machine) do the same
with the state stored twice.

## Step 5 – Start the node

```java
public static void main(String[] args) throws InterruptedException {
    System.setProperty("raft.config.path", args[0]);        // this node's properties
    var context = new AnnotationConfigApplicationContext(CounterNodeConfiguration.class);
    context.getBean(RaftNode.class).start();
    Runtime.getRuntime().addShutdownHook(new Thread(context::close));
    Thread.currentThread().join();
}
```

In a Spring Boot application, set `raft.config.path` in `application.properties`, import the
configuration and call `start()` once the context is ready.

## Step 6 – Send commands

From another process, over gRPC:

```java
try (RaftClient client = new RaftClient(Map.of(
        "n1", "host1:9091", "n2", "host2:9091", "n3", "host3:9091"))) {
    byte[] answer = client.submit("ADD 5".getBytes(UTF_8));   // replicated, then applied
    byte[] value  = client.query(new byte[0]);                // linearizable read
}
```

`RaftClient` finds the leader and follows it through failovers. It tags every command with
a client id and a sequence number, so a command it retries is applied **exactly once**.
Inside a node, `RaftNode.submitCommand(command)` and `RaftNode.query(query)` do the same
without the network.

**Done.** The counter is now a complete Raft application: it keeps answering while any one
of three nodes is down, and a returning node catches up by itself. `StartHereTest` shows
exactly that.

## Step 7 – Optional interfaces, when you need them

| Need | Implement or register | Notes |
|---|---|---|
| Check or complete a command on the leader before it is logged (versions, uniqueness) | `LeaderPreparation` (extends `StateMachine`) | Runs once, on the leader, under the Raft lock: fast, no I/O, no state change. Throwing refuses the command before the append. |
| Timestamps, UUIDs, random numbers, sequence numbers in commands | Annotate the Protobuf fields (`fbtberger/nondeterminism.proto`), use `NondeterminismResolver` on the client, import `ValueIssuerConfiguration` on the node | The leader issues the values and logs them; never issued twice, also after a leader change. |
| Large state | Override `prepareSnapshotWriter()` and `restoreSnapshot(InputStream)` | Snapshots are written and sent in chunks, never as one array. |
| A second domain beside the first | One `StateMachineRegistration(name, stateMachine)` bean per domain; `submitCommand(name, command)` | One state machine, one domain. Each has its own snapshot section. |
| Many state machines created at run time (for example one per user) | `StateMachineProvider` bean (`type()`, `open(CatalogEntry)`) | Raftwerk's catalog registers them through the log, so every node opens the same ones. |
| Users spread over several Raft groups | `ShardingStrategyFactory` bean (package `com.fbtberger.raft.sharding`, small artifact `fbtberger-raft-sharding`) | Default: rendezvous hashing over the group ids. Every front-end, server and the rebalance tool must use the same strategy; changing it on a running system means rebalancing. |
| Clients authenticated by Keycloak | `auth.keycloak.enabled=true`, `auth.keycloak.issuer=…`; or your own `TokenVerifier` bean | Roles `raft-read`, `raft-write`, `raft-admin`. |
| Encrypted node-to-node traffic | `tls.*` properties (mTLS) | Certificates are reloaded without restart. |
| Another transport or storage | `RaftTransportFactory` bean; `raft.storage.type=wal` (default), `bdb` or `memory` | The WAL is the default and recommended. |

## Checklist

- [ ] `StateMachine` implemented: `apply`, `takeSnapshot`, `restoreSnapshot` (and `read` for queries)
- [ ] `apply` is deterministic and treats the empty command as no-op
- [ ] business checks happen before the log, not in `apply`
- [ ] snapshot holds the whole state and round-trips
- [ ] `@Configuration` imports `RaftNodeConfiguration` and registers the `StateMachine` bean
- [ ] one `node.properties` per node, same peer list everywhere
- [ ] `RaftNode.start()` after the context is up
- [ ] clients use `RaftClient` (exactly-once, failover)
- [ ] a test that starts three nodes and stops the leader – copy `StartHereTest`

## Further reading

- `README.md` – everything that is implemented
- `docs/cheatsheet.pdf` – API quick reference
- `docs/architecture.pdf` – system architecture with UML
- `docs/nondeterminism/nondeterminism-spec.md` – the value issuer
