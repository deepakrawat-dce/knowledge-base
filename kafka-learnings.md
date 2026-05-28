# Kafka Notes for System Design Interviews

---

## Level 1: Why Kafka Exists

**Problem without a broker:**
- Service A must know about B, C, D (tight coupling)
- If C is down, A blocks or loses the event
- Adding Service E tomorrow means modifying A
- A is as slow as the slowest consumer

**Kafka solves this** by decoupling producers from consumers via a durable, distributed log.

```
A → [Kafka Topic] → B
                   → C
                   → D
```

A publishes once. Kafka stores it. Each consumer reads at its own pace.

**3 failure modes of direct REST calls:**
1. **Scaling mismatch (backpressure):** Order service produces at 10K/sec, inventory handles 2K/sec. With REST, order service gets 503s. With Kafka, messages queue up and inventory consumes at its own rate.
2. **Cascading failure:** If email service is down, order request thread blocks, thread pool exhausts, orders fail because of email. Kafka makes this impossible — producer's write succeeds regardless of consumer health.
3. **Data loss:** If shipping service is down during REST call, event is gone. Kafka writes to disk, replicates. Messages are still there when the service recovers.

---

## Level 2: Core Architecture

```
Producer → [ Topic: "orders" ]
            ├── Partition 0:  [msg0, msg1, msg4, msg7, ...]
            ├── Partition 1:  [msg2, msg3, msg6, ...]
            └── Partition 2:  [msg5, msg8, ...]
                    ↑
              Stored on Brokers (servers in the Kafka cluster)
                    ↓
           Consumer Group "inventory-service"
            ├── Consumer A  ← reads Partition 0
            ├── Consumer B  ← reads Partition 1
            └── Consumer C  ← reads Partition 2
```

| Concept | Definition |
|---------|-----------|
| **Broker** | A single Kafka server. A cluster has multiple brokers. |
| **Topic** | A named feed (like "orders"). Logical category. |
| **Partition** | A topic split into ordered, immutable, append-only logs. This is where parallelism comes from. |
| **Offset** | Sequential ID (0, 1, 2...) per message in a partition. Consumers track position by offset. |
| **Consumer Group** | Multiple consumers with same group ID share work. Each partition assigned to exactly one consumer in the group. |

**Key rules:**
- One partition → one consumer per group (extras are standby)
- Partition count >= max consumers you ever want in a group
- Same key = same partition = guaranteed order for that key
- `hash(key) % num_partitions` determines partition assignment
- Ordering guaranteed ONLY within a single partition, NOT across partitions
- If key is null, Kafka uses sticky partitioner (round-robin-ish)

**Why no global ordering?** Partitions live on different brokers (different machines). No shared clock, no coordination on write order. Kafka trades global ordering for horizontal scalability.

**When single-partition is worth it:** Financial transactions on single account, event sourcing with strict replay, regulatory audit logs. Low-throughput, correctness-critical cases.

---

## Level 3: Replication & Fault Tolerance

```
Topic: "orders", Partition 0, replication-factor=3

Broker 1:  [P0 - LEADER]     ← all reads/writes go here
Broker 2:  [P0 - FOLLOWER]   ← replicates from leader
Broker 3:  [P0 - FOLLOWER]   ← replicates from leader
```

| Term | Meaning |
|------|---------|
| **Leader** | One broker owns each partition. All reads/writes go here. |
| **Follower** | Replicas that pull data from leader. Exist for durability. |
| **ISR** | In-Sync Replicas — replicas caught up with leader. Lagging followers get kicked out. |

**Replication is PULL, not push.** Followers continuously fetch from leader (like a consumer). Each follower controls its own pace.

### acks setting (producer durability knob)

| Value | Behavior | Use case |
|-------|----------|----------|
| 0 | Fire and forget | Metrics, logs you can lose |
| 1 | Leader writes to local log, confirms | Low-latency, moderate durability |
| all (-1) | Leader waits until all ISR replicas have the message | Payments, critical data |

### The Payment System Config

```
replication-factor = 3
min.insync.replicas = 2
acks = all
```

**Formula:** `min.insync.replicas = replication-factor - 1`

- Normal state: All 3 in ISR, writes replicate to all 3
- One broker dies: ISR = 2, still >= min.insync.replicas, writes continue
- Two brokers die: ISR = 1, < min.insync.replicas, writes rejected (correct behavior — reject rather than risk single-copy loss)

**WRONG:** `min.insync.replicas = 3` with `replication-factor = 3` → one broker down = ALL writes rejected = system down.

**Important:** Kafka does NOT auto-replicate to new brokers when one dies. Cluster runs degraded until broker recovers or operator reassigns manually.

### Write Sequence (acks=all)

1. Producer: `send("orders", key=userId42, value=event)`
2. Client hashes key → determines partition
3. Client looks up leader for that partition → Broker X
4. Message sent to leader
5. Leader appends to local log
6. Followers fetch → write → ACK leader
7. Once ALL ISR members ACK → leader sends success to producer

---

## Level 4: Storage Model (Why Kafka is Fast)

```
Partition 0/
├── 00000000000000000000.log       ← segment file (messages)
├── 00000000000000000000.index     ← offset → position mapping
├── 00000000000000000000.timeindex
├── 00000000000005242880.log       ← next segment (after rollover)
└── ...
```

| Insight | Why it matters |
|---------|---------------|
| **Sequential I/O only** | Append to end of file. Never random writes. Sequential disk I/O is 600MB/s vs random at 100KB/s. |
| **Zero-copy transfer** | `sendfile()` syscall: disk → kernel page cache → network socket. Never touches JVM heap. |
| **Segments** | Logs split into ~1GB segments. Old segments deleted/compacted. Never rewrite a file. |
| **Page cache** | Kafka relies on OS page cache, not JVM memory. Needs lots of RAM but small JVM heap. |

---

## Level 5: Consumer Offsets & Delivery Guarantees

### Offset Commit

Offset commit = "I've processed everything up to and including this offset." It's a high-water mark, not per-message acknowledgment.

### Auto-commit vs Manual commit

| | Auto-commit | Manual commit |
|---|-------------|---------------|
| Risk | **Message loss** | Duplicate processing |
| Mechanism | Commits based on what was *fetched*, not processed | Commits after processing |
| Use case | Metrics, logs (loss OK) | Payments, orders |

**Auto-commit danger:**
- Fetch offsets 0-9, auto-commit fires (commits 9)
- Crash at message 4
- Restart → starts at offset 10 → messages 4-9 LOST

**Manual commit pattern:**
- Process message → commitSync(offset) → process next
- Crash at message 7 → restart at offset 7 → duplicates (fixable with idempotency)

### Delivery Guarantees Summary

| Pattern | Guarantee | When to use |
|---------|-----------|-------------|
| Auto-commit | At-most-once | Logs, metrics |
| Manual commit after processing | At-least-once | Most systems |
| Manual commit + idempotent writes | Effectively exactly-once | Kafka → external DB |
| Kafka Transactions API | True exactly-once | Kafka → Kafka (stream processing) |

### Idempotent Consumer Design (Kafka → DB)

```sql
BEGIN TRANSACTION;
  INSERT INTO payments (user_id, amount) VALUES (42, 100);
  INSERT INTO processed_payments (idempotency_key, offset) VALUES ('pay_abc123', 7);
COMMIT;
-- Then commit Kafka offset
```

Both writes in same transaction. Either both happen or neither.

- **Who generates the idempotency key?** The producer. Business-level natural key (orderId + action).
- **Dedup table growing forever?** TTL it. Retention = 7 days → delete dedup records > 7 days.
- **External API (can't wrap in DB txn)?** Write dedup record PENDING first, call API, update to COMPLETED. On retry, check API with your key.

### Kafka Transactions API (Kafka → Kafka)

```java
producer.initTransactions();
while (true) {
    records = consumer.poll();
    producer.beginTransaction();
    for (record : records) {
        producer.send(outputTopic, transform(record));
    }
    producer.sendOffsetsToTransaction(offsets, consumerGroupId);
    producer.commitTransaction();
}
```

Key configs: `enable.idempotence=true`, `transactional.id="my-app-1"`, consumer `isolation.level=read_committed`.

---

## Level 6: Log Compaction

**Normal retention (delete):** Messages older than X days deleted.

**Log compaction (compact):** Keep latest message for each key, delete older duplicates.

```
BEFORE compaction:
Offset 0: key=user42, value={city: "NYC"}
Offset 2: key=user42, value={city: "LA"}
Offset 4: key=user42, value={city: "Denver"}

AFTER compaction:
Offset 4: key=user42, value={city: "Denver"}
```

- Background log cleaner rewrites segments keeping only latest per key
- Active segment never compacted
- Tombstone: `key=user42, value=null` → user42 removed after compaction

**Use cases:** User profiles, config state, DB CDC, KTable in Kafka Streams.

---

## Level 7: Partition Count Decisions

**Formula:**
```
Partitions = MAX(T/Tp, T/Tc)

T  = target throughput
Tp = throughput per producer per partition
Tc = throughput per consumer per partition
```

**Rules of thumb:**
- Partitions = 2x to 3x max expected consumer count
- Each broker handles ~2,000-4,000 partitions comfortably
- Can always ADD partitions, can NEVER reduce (key hashing changes)
- Don't over-provision wildly

**Too few:** Consumer scaling capped, hot partitions.

**Too many:** More file handles, longer leader election on failure, higher e2e latency, producer batching less effective, rebalancing storms.

---

## Level 8: Consumer Group Rebalancing

When a consumer joins/leaves/crashes → partitions reassigned. **Stop-the-world pause** (all consumers in group pause).

**Why it hurts:** 100 consumers, 1 crashes → all 100 pause for 30+ seconds.

**Mitigations:**
- Sticky assignor — minimize partition movement
- Cooperative rebalancing — only pause affected consumers
- Static group membership (`group.instance.id`) — restarts don't trigger rebalance within session timeout

---

## Level 9: Controller & Broker Failure

**Controller responsibilities:** Elect partition leaders, track live brokers, reassign partitions, maintain metadata.

**KRaft mode (Kafka 3.3+):** Quorum of 3 controller nodes running Raft. One active, others hot standby. Metadata in internal `__cluster_metadata` topic.

**When controller dies:**
1. ~1-5s: Raft election timeout → new controller elected
2. ~2-10s: New controller finds partitions led by dead broker → elects new leaders from ISR
3. ~5-30s: Full recovery, affected consumers resume

**Blast radius:** Only partitions LED by the dead broker are affected. Everything else continues uninterrupted.

**Worst case:** Dead broker was the only ISR member for some partitions → those are unavailable until broker recovers (or `unclean.leader.election.enable=true`, which risks data loss).

---

## Level 10: Producer Configs

### acks
See Level 3.

### batch.size & linger.ms (Throughput vs Latency)

| Scenario | linger.ms | batch.size | Why |
|----------|-----------|-----------|-----|
| Low latency (chat) | 0 | 16KB | Send immediately |
| High throughput (analytics) | 50 | 128KB | Fewer network calls |
| Extreme throughput (logging) | 200 | 512KB | Massive batches |

**Key insight:** Increasing linger.ms from 0 to 20ms can jump throughput from 50K to 400K msgs/sec.

### buffer.memory & max.block.ms

- `buffer.memory` (default 32MB): Total memory for unsent batches. If full, `send()` blocks.
- `max.block.ms` (default 60s): How long `send()` blocks before throwing TimeoutException.
- High-throughput: increase buffer to 64-128MB.
- Latency-sensitive: decrease max.block.ms to fail fast.

### retries & delivery.timeout.ms

- `delivery.timeout.ms` (default 120s): Total time allowed from send() to ACK including all retries.
- **Ordering problem with retries:** Batch 1 fails, Batch 2 succeeds, Batch 1 retries → out of order.
- **Fix:** `enable.idempotence=true` (default since Kafka 3.0) — sequence numbers per partition, broker rejects out-of-order/duplicates.

### compression.type

| Type | Ratio | CPU | Best for |
|------|-------|-----|----------|
| none | 1x | Zero | Low volume |
| lz4 | ~2-3x | Very low | Default for production |
| snappy | ~2x | Low | Good balance |
| zstd | ~4-5x | Moderate | Large messages, network-constrained |
| gzip | ~4x | High | Avoid in high-throughput |

Compression at batch level. Bigger batches + compression = massive wins.

### partitioner.class

- Key present: `murmur2(key) % num_partitions`
- Key null: sticky partitioner (one partition until batch fills, then switches)
- **Adding partitions changes the hash** → ordering breaks for existing keys

---

## Level 11: Consumer Configs

### fetch.min.bytes & fetch.max.wait.ms

| Scenario | fetch.min.bytes | fetch.max.wait.ms |
|----------|----------------|-------------------|
| Low latency (notifications) | 1 | 100 |
| High throughput (batch) | 64KB | 1000 |

### max.poll.records & max.poll.interval.ms

- `max.poll.records` (default 500): Max messages per poll().
- `max.poll.interval.ms` (default 300s): If no poll() within this, consumer assumed dead → REBALANCE.

**Failure scenario:** 500 records × 4s each = 2000s >> 300s → constant rebalancing.

**Fixes:** Reduce max.poll.records, increase max.poll.interval.ms, or decouple fetching from processing via thread pool.

### session.timeout.ms & heartbeat.interval.ms

- `session.timeout.ms` (default 45s): No heartbeat within this → consumer dead → rebalance.
- `heartbeat.interval.ms` (default 3s): Background thread heartbeat frequency.
- Rule: `heartbeat.interval.ms = session.timeout.ms / 3`
- **Different from max.poll.interval.ms** — heartbeats are background thread, poll interval is main thread.

**Key distinction:**
- `session.timeout.ms`: Detects crashed/network-dead consumers (heartbeat stops)
- `max.poll.interval.ms`: Detects stuck consumers (alive but not making progress)

### auto.offset.reset

| Value | Behavior | Use case |
|-------|----------|----------|
| latest (default) | Start from now | Real-time, don't need history |
| earliest | Start from beginning | Need all historical data |
| none | Throw exception | Force explicit handling |

---

## Level 12: Quick Reference Card

```
PRODUCER                           CONSUMER
────────────────────────           ────────────────────────
acks=all         (durability)      enable.auto.commit=false
linger.ms=20     (throughput)      max.poll.records=100
batch.size=128KB (throughput)      max.poll.interval.ms=300s
compression=lz4  (free win)       session.timeout.ms=30s
enable.idempotence=true            auto.offset.reset=earliest
buffer.memory=64MB                 fetch.min.bytes=1
delivery.timeout.ms=120s           isolation.level=read_committed
```

---

## Level 13: Kafka vs Alternatives

| System | Use when | Don't use when |
|--------|----------|---------------|
| **Kafka** | High throughput, durable streams, replay, multiple consumers | Simple task queue, low volume, request-reply |
| **RabbitMQ** | Task distribution, routing logic, low latency per-message, message-level ACK | Millions of msgs/sec, event replay, long retention |
| **SQS** | Simple queue, serverless, no ops | Ordering (FIFO limited to 300/sec), replay |
| **Redis Pub/Sub** | Ephemeral fan-out, fire-and-forget, <1ms latency | Durability, offline consumers catching up |

---

## Design Patterns

### Pattern 1: Kafka + Materialized View (Driver Location)

```
GPS devices → driver_location topic (compacted, key=driver_id)
                    |
          [Location Consumer Group]
                    |
                    ▼
              Redis (GEOADD per driver)
                    |
           ┌────────┴────────┐
           ▼                 ▼
   "where is my driver?"    "find drivers within 2km"
   GET driver:{id}          GEOSEARCH
```

- Kafka = durable stream, source of truth
- Redis = materialized view for point lookups and geo queries
- Redis dies → rebuild from compacted topic in seconds
- No DB needed for current state (only for history/analytics)

### Pattern 2: Fraud Detection System

```
Card network → transaction_topic (60 partitions, key=user_id, acks=all)
                    |
          [Fraud Detection Consumers - Kafka Streams with state store]
                    |
          ┌─────────┴──────────┐
          ▼                    ▼
fraud_alerts topic      cleared_transactions topic
```

State management: Kafka Streams KTable with RocksDB state store (local disk, backed by changelog topic, survives restarts/rebalances).

### Pattern 3: Hot Partition Fix (Custom Partitioner)

```java
public int partition(String topic, Object key, byte[] value, Cluster cluster) {
    String userId = (String) key;
    if (hotUserRouting.containsKey(userId)) {
        return hotUserRouting.get(userId);  // spread whales evenly
    }
    return Math.abs(murmur2(userId)) % cluster.partitionCountForTopic(topic);
}
```

If one user exceeds single-partition capacity: sub-key partitioning with windowed ordering (`key = user_id + ":" + sequence/window_size`).

### Pattern 4: Replay Without Destroying Production

**Problem:** Replay consumer reads cold data → evicts hot data from OS page cache → real-time consumers get latency spikes (page cache pollution).

**Solutions:**
1. **Follower fetching (KIP-392):** Replay reads from follower replicas, leaders keep cache pristine.
2. **Consumer quotas:** Rate-limit replay consumer to 10MB/s.
3. **Tiered storage (KIP-405):** Old data in S3/GCS, recent on local disk. Replay never touches broker disk.

---

## Common Interview Traps

1. **"min.insync.replicas = replication-factor"** → One broker down = all writes rejected. Use RF-1.
2. **"Kafka pushes to followers"** → Wrong. Followers PULL from leader.
3. **"Auto-commit is safe"** → Commits what was fetched, not processed. Data loss on crash.
4. **"More partitions = always better"** → Leader election time, file handles, rebalancing storms.
5. **"Kafka auto-replicates to new brokers"** → No. Cluster runs degraded until operator acts.
6. **"session.timeout.ms detects stuck consumers"** → No. That's max.poll.interval.ms. Session timeout detects dead/network-partitioned consumers.
7. **"Adding partitions is safe"** → Key hash changes. Existing key ordering breaks.
8. **"Kafka can serve point lookups"** → No. Use a materialized view (Redis, RocksDB).
