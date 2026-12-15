# KIP-XXX: Delete Partitions

## Status

- **Current state:** Draft
- **Discussion thread:** (link to dev mailing list thread)
- **JIRA:** KAFKA-XXXXX
- **Pull request:** (link to PR)

## Motivation

### The Problem

Kafka supports increasing the partition count of a topic (`CreatePartitions` API) but provides no mechanism
to decrease it. This asymmetry has been a known limitation since 2012
([KAFKA-347](https://issues.apache.org/jira/browse/KAFKA-347)) and was explicitly requested as a feature in
2014 ([KAFKA-1231](https://issues.apache.org/jira/browse/KAFKA-1231), resolved "Won't Fix" in 2020). The
StackOverflow question "[How to decrease number partitions Kafka
topic?](https://stackoverflow.com/questions/45497878/how-to-decrease-number-partitions-kafka-topic)" has
accumulated 37 votes and over 50,000 views, indicating sustained real-world demand.

Increasing the partition count is therefore a decision that cannot be taken back. A topic that was expanded
for a traffic peak, for consumer parallelism, or by mistake keeps its partitions after the reason is gone.
An operator has three options today:

| Option | Who has to act | What it costs |
|--------|----------------|---------------|
| Keep the partition count and tune the clients | The owner of every producing and consuming application | Every application is reconfigured and restarted. Larger batches are paid for with latency. The partition count, and every limit and charge tied to it, stays as it is. |
| Create a topic with fewer partitions and migrate to it | The cluster operator and the owner of every producing and consuming application | Every client changes its topic name, and the switch is coordinated between them. Committed offsets do not carry over. Topic configurations, and ACLs that name the topic, are created again. Both topics hold data until the old one is deleted. |
| Delete the topic and create it again | The cluster operator | The unconsumed records of all partitions are lost, not only those of the partitions to be removed. The committed offsets of every consumer group are deleted. Topic configurations are created again. Downstream systems (Kafka Streams, Connect, MirrorMaker) fail, and the change requires coordinated downtime. |

None of these reduces the partition count of the topic in place. The first leaves it as it is. The other
two replace the whole topic, including the partitions and the data that a reduction would not touch. The
first two are discussed further under Rejected Alternatives.

### What an Over-Partitioned Topic Costs

A system test of this proposal measures one topic with 20 partitions, after it is expanded to 200 and then
to 2,000 partitions, and after the 1,980 added partitions are deleted again.

The fixed cost of a partition is small. An idle partition replica added two memory-mapped index files, one
open file and about 30 KB of heap to its broker, and the 1,980 added partitions raised the idle CPU usage of
the three brokers together from 0.1 to 0.2 cores. What does grow with the partition count without any
traffic is group state: a consumer that commits automatically writes one offset for every assigned
partition every `auto.commit.interval.ms`, whether or not its position moved. An idle group wrote 4 offset
commits per second with 20 partitions, 44 with 200 and about 400 with 2,000.

The larger cost comes with traffic. A producer fills one batch per partition and sends it after
`linger.ms`, so the same traffic spread over ten times the partitions arrives in batches that hold a
fraction of the records. Every batch carries a fixed header and is compressed on its own, the leader
appends and replicates each batch separately, and a consumer fetches and decompresses each one. The same
records then take more bytes, more CPU time on brokers and consumers, and longer to arrive. The table shows
the same traffic on the same topic at three of the stages, as the range of three runs:

| Same traffic, same topic                           | 20 partitions | 200 partitions | Back to 20 partitions |
|----------------------------------------------------|---------------|----------------|-----------------------|
| Records per batch                                  | 13            | 2.2–2.3        | 13                    |
| Bytes sent per record                              | 145           | 184–185        | 145                   |
| Broker CPU seconds per million records             | 62–64         | 152–156        | 55–62                 |
| Consumer CPU seconds per million records           | 29            | 51–54          | 27–31                 |
| Median latency from send to acknowledgement        | 6 ms          | 45–46 ms       | 5–6 ms                |
| Median latency from record creation to consumption | 6 ms          | 45–46 ms       | 6 ms                  |

With ten times the partitions the same traffic takes about 27% more bytes, 2.4 times the broker CPU time,
1.8 times the consumer CPU time and 7.5 times the median latency, for producers and consumers alike.
Deleting the added partitions returns the same topic to its original values while its consumer groups stay
subscribed, and no record is lost.

The partition count also meets the memory limit of the producer. Each batch in progress holds a buffer of
`batch.size`, 16 KB by default, so the batches for 2,000 partitions can hold 31 MB of the default 32 MB
`buffer.memory`. With 2,000 partitions the default producer spent 94% of the time waiting for buffer space
and delivered between 3,700 and 5,100 of the 40,000 records per second.

The test sends 40,000 records of 200 bytes per second with uniformly distributed keys, zstd compression and
`acks=all`, and otherwise the default producer configuration, to a topic with replication factor 3 on three
brokers. Two consumer groups of two consumers each, one using the classic and one the consumer group
protocol, read the topic throughout, and both received every record. Broker CPU time is the total of the
three brokers and includes replication and serving the consumers; consumer CPU time includes printing a
line for every record. Brokers and clients run as containers on one 16-core machine, so the absolute values
belong to that environment. What the test shows is the difference between the stages.

### Why Kafka Has Never Supported This

The commonly cited reason — "reducing partitions causes data loss" — is imprecise. The true technical
difficulty is rooted in Kafka's ordering model:

**Kafka guarantees message ordering within each partition, but does not guarantee ordering across partitions.**

If data in a removed partition were to be redistributed to the remaining partitions, the ordering guarantee
of the target partitions would be violated. There is no way to merge messages from partition N into
partition M while preserving the total order of both. This is fundamental — not an implementation
limitation, but a semantic impossibility given Kafka's ordering contract.

However, this analysis only applies to a design that attempts to **redistribute data** from removed
partitions into other partitions. It does not apply to a design that **stops new writes, allows consumers to
drain retained data, and removes the partitions after a configured drain interval and transaction-safety
checks**. Normal retention continues during draining.

### Why Partition Removal Is Symmetric With Partition Expansion

Partition expansion (3 → 5) works as follows:

- Existing partitions 0, 1, 2 are untouched — data and ordering preserved
- New partitions 3, 4 are created empty
- Future messages route via `hash(key) % 5` instead of `hash(key) % 3`
- Key affinity breaks: a key previously routed to partition 1 may now route to partition 4

Our partition removal (5 → 3) works identically in reverse:

- Remaining partitions 0, 1, 2 are untouched — data and ordering preserved
- Partitions 3, 4 enter a draining state (reject data writes after a write grace period and allow reads
  until removal is safe)
- Future messages route via `hash(key) % 3` instead of `hash(key) % 5`
- Key affinity breaks: a key previously routed to partition 4 must now route elsewhere

| Property                | Expansion (3→5) | Removal (5→3)                                   |
|-------------------------|-----------------|-------------------------------------------------|
| Existing partition data | Untouched       | Untouched                                       |
| Ordering guarantee      | Preserved       | Preserved                                       |
| Key affinity            | Breaks          | Breaks                                          |
| Data loss               | None            | Removed partition data is deleted after the drain |
| Compacted topics        | Every key keeps its latest value | Keys whose latest value is in a removed partition lose it |

Both operations change key affinity. Removal additionally requires drain-aware producer routing and
shrink-aware consumer assignment, as described in the compatibility plan. Historical data in the draining
partitions is deleted on removal, and normal retention also continues during draining. Operators must
account for these client requirements and the data-loss boundary when choosing to shrink a topic.

The symmetry does not extend to compacted topics. A topic with `cleanup.policy=compact` is used as the
latest value of every key, and its data does not expire. Draining gives consumers time to read a removed
partition, but it does not move that partition's keys anywhere: once the partition is removed, a key whose
latest value was stored there has no value in the topic until it is written again, and a consumer that later
reads the topic from the beginning never sees it. Deleting partitions from a compacted topic is therefore
rejected unless the caller explicitly allows it, as described under Log Compaction.

### Use Cases

1. **Capacity right-sizing** — A topic was provisioned with 256 partitions for anticipated load that never
   materialized. Its traffic is spread over more partitions than it needs, and it pays the costs described
   under What an Over-Partitioned Topic Costs for as long as the topic exists.
2. **Over-partition recovery** — An operator accidentally set partition count too high. Today the only fix
   is to replace the topic, by migrating to a new one or by deleting and recreating it, which disrupts all
   producers and consumers.
3. **Cost and limits in managed services** — Some managed Kafka offerings charge for partitions: Amazon MSK
   Serverless bills an hourly rate for each partition ([pricing](https://aws.amazon.com/msk/pricing/)), and
   Confluent Cloud charges per partition-hour on Basic and Standard clusters of organizations created
   before April 16, 2024
   ([billing reference](https://docs.confluent.io/cloud/current/billing/legacy-billing.html)). Others limit
   them: Amazon MSK publishes a recommended and a maximum number of partition replicas for each broker
   size, and a cluster above the maximum can be prevented from updating its configuration
   ([best practices](https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices.html)). Partitions
   that a topic no longer needs count towards both.
4. **Post-peak scale-down** — A topic was scaled up for a seasonal traffic peak and should be scaled back
   down afterward, mirroring how brokers and consumer instances are scaled down. Until then its normal
   traffic runs in the middle column of the table under What an Over-Partitioned Topic Costs. A topic that
   was reduced can be expanded again for the next peak, as described under Partition ID Reuse.
5. **Multi-tenant platform management** — Platform operators need to reclaim resources from tenants whose
   usage has decreased, without forcing a destructive topic recreation.

In every case the clients must meet the requirements in the compatibility plan: a producer that is not
drain-aware keeps selecting the draining partitions and its writes to them fail once the write grace period
ends, until it is upgraded or the partitions are removed.

### Related Work

[KIP-694: Support Reducing Partitions for Topics](https://cwiki.apache.org/confluence/display/KAFKA/KIP-694%3A+Support+Reducing+Partitions+for+Topics)
proposed partition removal in 2020 and is still under discussion. Its outline is the one this proposal
follows: a `DeletePartitions` RPC, partitions that become read-only before they are deleted, and a
per-partition field in the Metadata response from which clients learn which partitions to avoid. It
describes its use case as clusters close to their partition limit, whose topics mostly carry records without
keys and have short retention. This proposal specifies the cases that it leaves open:

|                                                      | KIP-694 | This proposal |
|------------------------------------------------------|---------|---------------|
| Partitions that are removed                          | Not specified | The tail: the highest partition IDs of the topic |
| Writes in flight when a removal starts               | Not described | Accepted during a write grace period, ten minutes by default, before writes are fenced |
| Deletion of the data                                 | After a delay passed with the request; immediate by default | After a drain interval configured on the topic, one hour by default, and once the leader has confirmed transaction safety |
| Transactions, compacted topics, committed offsets, group assignment, tiered storage | Not described | Specified under Clients and Interaction With Other Features |
| Adding partitions after a removal                    | Not described | Supported, as described under Partition ID Reuse |

The [review of KIP-694](https://mail-archive.com/dev@kafka.apache.org/msg116837.html) on the dev list asked
what clients that do not know the new field would see, who removes a read-only partition and when, and how
removal interacts with adding partitions. This proposal answers them under Compatibility Matrix, Partition
Lifecycle and Partition ID Reuse.

The order of the steps, stop writes, keep serving reads, then remove, is also how Amazon Kinesis Data
Streams reduces the capacity of a stream.
[MergeShards](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_MergeShards.html) closes two
shards to writes and replaces them with one. The closed shards stay readable until their records expire,
and consumers are expected to read them to the end before they read the new shard
([resharding](https://docs.aws.amazon.com/streams/latest/dev/kinesis-using-sdk-java-after-resharding.html)).

## Proposed Changes

Partition deletion is managed entirely by the KRaft controller and proceeds in three steps:

1. **Write grace period** — The partitions are marked as draining in metadata but keep accepting writes for
   `partition.drain.write.grace.ms`. Drain-aware producers stop selecting them at their next metadata
   refresh, so batches and transactions that are already in flight complete normally.
2. **Draining with writes fenced** — The controller then fences writes. The partitions reject new data but
   continue serving reads for `partition.drain.timeout.ms`, counted from the fence, allowing consumers to
   drain remaining data. This is the drain interval.
3. **Seal and removal** — Once the drain interval has elapsed and the current leader has confirmed
   transaction safety, the controller seals the partitions against every append, obtains the offset at which
   each one ended, and removes them from metadata. Their physical storage is then cleaned up.

The active KRaft controller owns every partition lifecycle decision and commits it through the metadata log.
Metadata images distribute the partition registrations, drain deadlines, write fences, seals, and the list
of removed partition IDs to brokers and coordinators. Each broker applies the write fence and the seal to
its replicas and tells the controller, through the `ConfirmPartitionDrain` RPC, when a draining partition
that it leads is safe to remove and, once it is sealed, at which offset it ended. Producers and consumers
use different views of the same retained partition set: producers route new records to active partitions,
and consumers keep reading draining partitions until removal.

The following terms are used throughout. The *retained* partitions of a topic are those that exist in
metadata; each is either *active* or *draining*. The *retained count* and the *active count* are the numbers
of retained and of active partitions. The *tail* of a topic is the set of its highest partition IDs. A
partition ID that was removed and is created again is *recreated*; a draining partition whose drain is
cancelled is *reopened*.

### Partition Lifecycle

The controller owns the state transitions below. It records lifecycle decisions and leader confirmations in
the metadata log. A confirmation applies only to the partition epoch at which the leader made it.

#### States and Transitions

Partition lifecycle state is derived from committed metadata. The names below are descriptive labels and are
not stored as a state field. `REMOVED` describes a previously allocated partition that is no longer present,
rather than a retained partition registration. The step that a draining partition has reached is reported by
`DescribeTopicPartitions` as `DrainState`.

![Partition lifecycle state machine](docs/images/partition-deletion-state-machine.png)

| State | Metadata representation | Behavior |
|-------|-------------------------|----------|
| `ACTIVE` | Partition exists and has no current drain entry. An absent `PartitionDrainingRecord`, or a latest record with `DeadlineMs=-1`, leaves it active. | Accepts data writes and reads under the normal leader and ISR rules. |
| `DRAINING` | Partition exists and its latest `PartitionDrainingRecord` has a non-negative deadline, with no subsequent cancellation or removal. | Allows reads and waits for removal. It passes through three steps, each recorded by the controller: the write grace period (`WritesFenced=false`), in which data writes are accepted; fenced (`WritesFenced=true`), in which data writes are rejected and transaction markers are accepted; and sealed (`Sealed=true`), in which nothing more is appended: data writes are rejected and transaction markers are acknowledged without being written. |
| `REMOVED` | An individual `RemovePartitionRecord`, or a whole-topic `RemoveTopicRecord`, removes the partition from the metadata image. | Cannot serve data or be reopened; its data is gone and cleanup may still be pending. |

The controller validates each transition against the current committed partition set.

| From | To | Trigger | Validation and committed effect |
|------|----|---------|---------------------------------|
| `ACTIVE` | `DRAINING` (writes accepted) | `DeletePartitions` | Validate the reduced target and affected tail; append `PartitionDrainingRecord` with the planned write fence time and a non-negative deadline. A zero write grace period fences writes in the same record. A topic that is already draining can be reduced further; the added partitions start their own drain. |
| `DRAINING` (writes accepted) | `DRAINING` (writes fenced) | Periodic controller check | At or after `WriteFenceMs`, append `PartitionDrainingRecord` with `WritesFenced=true`. If the fence is recorded late, `DeadlineMs` moves later by the same delay. |
| `DRAINING` (writes fenced) | `DRAINING` (sealed) | Periodic controller check | Require the deadline, an eligible descending tail and a leader confirmation of transaction safety made at the partition's current epoch; append `PartitionDrainingRecord` with `Sealed=true`. |
| `DRAINING` (sealed) | `REMOVED` | The leader reports its final log end offset | Record the offset in `PartitionDrainingRecord.FinalOffset`. Once every higher retained ID of the topic is removed, append `RemovePartitionRecord` carrying it. |
| `DRAINING` | `ACTIVE` | `CreatePartitions` | Reopen only retained draining IDs below the requested active target, keeping their logs and offsets; append `PartitionDrainingRecord` with `DeadlineMs=-1`, which also lifts the write fence and the seal. |
| `ACTIVE` or `DRAINING` | `REMOVED` | `DeleteTopics` | Apply the existing whole-topic deletion path with `RemoveTopicRecord`; it supersedes any individual drain. |
| `REMOVED` | `ACTIVE` | `CreatePartitions` | For an ID removed individually from a topic that still exists, create the ID again with a `PartitionRecord` whose `StartLeaderEpoch` and `LeaderEpoch` are one above the leader epoch at which that ID was removed and whose `StartOffset` equals the final offset recorded for it. The partition is empty; nothing of the removed data is restored. |

Every removal waits for the write grace period and the drain deadline and requires the leader's confirmation
of transaction safety. No request option skips any of them. A confirmation stops applying when the
partition's epoch changes. There is no `FAILED` state: a storage cleanup failure after removal leaves the
partition `REMOVED`.

Request authorization, metadata-version checks, mutation quotas, and per-topic record atomicity apply before
accepting a drain. The operation sequences appear under Operations; the removal conditions and recovery
rules follow here.

#### Write Grace Period and Write Fence

A drain starts with a write grace period. `PartitionDrainingRecord` carries two absolute times. Both are
computed when the request is accepted and are unaffected by later configuration changes:

- `WriteFenceMs = now + partition.drain.write.grace.ms` is the earliest time at which writes are fenced.
- `DeadlineMs = WriteFenceMs + partition.drain.timeout.ms` is the earliest time at which the partition may
  be removed.

The two intervals are consecutive rather than overlapping. They therefore need no validation against each
other, and every acknowledged record remains readable for at least `partition.drain.timeout.ms`, however
late in the grace period it was written. Both sums saturate at `Long.MAX_VALUE`.

During the grace period the partition is reported as draining (`IsDraining=true`) and the leader accepts
writes exactly as for an active partition. The period exists so that producers can leave before anything is
rejected: a drain-aware producer stops selecting the partition at its next periodic metadata refresh, and
the batches and transactions it had already directed there complete normally. Fencing at once would instead
make the rejection itself the notification, and every such batch and transaction would fail.

The controller ends the grace period, not the broker. On its periodic check, at or after `WriteFenceMs`, it
appends a `PartitionDrainingRecord` with `WritesFenced=true`. A broker installs the write fence when it
applies that record and never by comparing `WriteFenceMs` with its own clock. The fence is thus committed
metadata: all replicas agree on it, it survives controller failover and snapshots, and the `MetadataOffset`
of a `ConfirmPartitionDrain` request can prove that the leader has applied it. If the fence is recorded
later than `WriteFenceMs`, for example because of a controller failover, the record sets `WriteFenceMs` to
the actual time and moves `DeadlineMs` later by the same amount, preserving the full drain interval.

When the grace period is zero, the record that starts the drain already sets `WritesFenced=true`, and writes
are fenced as soon as brokers apply it. Reopening a partition during its grace period cancels the drain
before any write has been rejected.

#### Clocks and the Periodic Check

`WriteFenceMs` and `DeadlineMs` are wall-clock times in epoch milliseconds. Only the active controller
compares them with a clock, and it uses its own; brokers act on the records that the controller writes. The
controller evaluates draining partitions on a periodic check. The interval of the check is the controller
configuration `partition.drain.check.interval.ms`, 30 seconds by default.

Two consequences are visible to users:

- A write fence or a seal is recorded up to one check interval after it becomes due. This also holds when
  `partition.drain.timeout.ms` is zero: the seal then follows the fence by the leader's confirmation plus up
  to one check interval, not immediately. A deployment that wants such partitions removed sooner lowers
  `partition.drain.check.interval.ms`.
- After a controller failover, the new controller uses its own clock. A difference between the clocks of two
  controllers, or an adjustment of the clock, moves a fence or a removal earlier or later by that amount.
  The intervals are meant to be minutes or longer; deployments that rely on the full interval should keep
  the controller clocks synchronized.

#### Removal Eligibility

The active controller evaluates draining partitions on its periodic check. The deadline is the earliest time
removal may occur. A drain remains DRAINING beyond that time until its current leader confirms it is safe to
remove. A missing leader, an open transaction, an unreplicated transaction completion, and a missing
confirmation or one made at an earlier partition epoch block removal; elapsed time alone never overrides
them.

Within each topic the controller considers actual retained partition IDs in descending order, starting at
the highest ID. It removes only an eligible tail: the first retained partition that is not draining, has not
reached its deadline, or lacks the required safety confirmation stops removal of every lower ID in that
topic. A safe lower partition cannot be removed around a blocked higher partition, so retained partition IDs
remain a contiguous prefix. A blocked topic does not prevent eligible tail removals in other topics.

Describe responses report the step that each draining partition has reached (`DrainState`), together with
`DrainWriteFenceMs` and `DrainDeadlineMs`, so that a drain that is blocked can be diagnosed without access
to controller logs. They do not promise a completion time.

#### Transaction-Safety Confirmation

The leader confirms transaction safety with the `ConfirmPartitionDrain` RPC. Each confirmed partition
carries its `LeaderEpoch`, its `PartitionEpoch`, and the `MetadataOffset` that the broker had applied when
it evaluated the partition. The broker evaluates a partition only after applying the record that fences its
writes and installing the write fence. It confirms when no ISR change is pending, the leader log is fully
replicated (the high watermark equals the log end offset), and there is no ongoing transaction or
unreplicated transaction completion. The fence admits only transaction markers, so no new application data
can arrive while the partition stays at the same epoch.

The controller accepts a confirmation only from the partition's current leader, at the current broker,
leader and partition epochs, and evaluated with metadata that includes the record that fenced its writes. It
writes an accepted confirmation to the metadata log as `PartitionDrainingRecord.ConfirmedPartitionEpoch`, so
the confirmation survives controller failover and snapshots. A confirmation applies only while the partition
is at the confirmed epoch: any leadership or ISR change requires the current leader to confirm again, and a
new drain record or a cancellation discards it. Until a current confirmation exists, the controller keeps
the partition draining, logs why, and retries on later checks; the leader logs what blocks it.

The confirmation does not require the ISR to meet `min.insync.replicas`. A transaction marker cannot be
written while the ISR is below it, so an open transaction keeps blocking the confirmation by itself; once no
transaction is open and the log is fully replicated, nothing in the partition is waiting for replication. A
log that is not yet fully replicated when the ISR falls below the minimum is confirmed only after the ISR
has recovered, because the high watermark does not advance until then.

Topic deletion has no such check, and the transaction coordinator already skips the markers of partitions
that no longer exist. The confirmation is required here because, unlike a deleted topic, a draining
partition is still being read and its ID can be created again. It establishes three things:

- **Every transactional record has an outcome before it is deleted.** No transaction that wrote to the
  partition is left open at removal, so the log that readers saw is never removed while part of it is
  undecided.
- **Records behind an open transaction become readable.** A `read_committed` consumer reads only up to the
  first open transaction, which also hides records that other producers have committed after it. Without the
  confirmation, such records would stay unreadable for the whole drain and then be deleted. The confirmation
  ensures that they become readable before removal; it does not ensure that a consumer has read them, which
  is the purpose of the drain interval. If a transaction ends only after the deadline, removal can follow as
  soon as the completion is replicated.
- **The final offset is well defined for recreation.** With no open transaction and a fully replicated log,
  the offset reported after the seal is the end of what any consumer could have read, and a marker that
  reaches a recreated partition can only belong to a transaction that wrote no data to it.

The cost is that removal depends on the leader: a partition with an open transaction or without a leader is
not removed, and it blocks the lower IDs of its topic. An open transaction ends at its timeout
(`transaction.max.timeout.ms`, 15 minutes by default) or can be aborted with `kafka-transactions.sh abort`.

#### Seal and Final Offset

Once a partition is eligible, removal takes two more steps, which establish the offset at which the
partition ended:

1. **Seal.** When the deadline has passed, the confirmation is current and the partition belongs to the
   eligible tail, the controller appends a `PartitionDrainingRecord` with `Sealed=true`. A leader that
   applies it appends nothing more: it rejects data writes as before and acknowledges transaction markers
   without writing them. Reads continue.
2. **Final offset.** The leader of a sealed partition reports its log end offset with
   `ConfirmPartitionDrain`, once its high watermark has reached that offset. The controller records it as
   `PartitionDrainingRecord.FinalOffset` and appends a `RemovePartitionRecord` with the same offset as soon
   as every higher retained ID of the topic has been removed.

The seal is what makes the reported offset final. A fenced partition can still be added to a transaction
that never writes data to it, and the transaction coordinator writes a marker to the partition when that
transaction ends, so the log of a fenced partition can still grow.

A sealed leader answers such a marker with success and does not write it. The marker has nothing to mark:
the confirmation that precedes the seal established that no transaction with data in the partition is open,
and the write fence has admitted no data since, so a marker that arrives after the seal belongs to a
transaction that wrote nothing to this partition. The transaction coordinator completes that transaction
normally. A partition that stays sealed, for example because a higher ID of its topic has no leader,
therefore holds up no transaction.

A partition normally stays sealed for a few seconds: until the leader's next evaluation, which runs every
two seconds, plus metadata propagation. The controller still seals only when removal is otherwise ready, so
that a partition that is reopened has skipped as few markers as possible.

The leader reports only when its high watermark equals its log end offset, so the final offset is exactly
the offset up to which consumers could read, and a consumer that has read the partition to its end is
positioned at it. Nothing is appended to a sealed partition, so the report waits only for the replication of
what the log already holds: the high watermark reaches the log end as soon as the in-sync replicas have
caught up or the ISR has shrunk. One existing rule can delay this. The high watermark does not advance while
the ISR is smaller than `min.insync.replicas`, so a sealed partition whose log is not fully replicated when
its ISR falls below the minimum reports only after the ISR has grown back to it.

A recorded final offset stays valid. Every in-sync replica has the log up to it and nothing can be appended,
so the log of any later leader ends there, and the controller removes the partition without another report.
If the leader changes before any report, the new leader reports under the same condition.

A sealed partition that has no leader, or whose high watermark is held below the log end by an ISR smaller
than `min.insync.replicas`, cannot report and stays DRAINING. There is no override: the partition is removed
after a replica returns and becomes leader or rejoins the ISR. Until then it can be reopened with
`CreatePartitions`, which lifts the seal, or the topic can be deleted.

#### Partition ID Reuse

Removal proceeds from the highest retained ID downward and stops at a blocked partition, preserving a
contiguous retained prefix. A topic can therefore shrink and grow again, for example 5 → 2 → 5: before
removal, `CreatePartitions` reopens retained draining IDs, keeping their original logs, producer state and
offsets; after removal, it creates the removed IDs again under the same topic UUID.

Topic UUID and partition number are the keys of replica logs, committed offsets, share state and remote
segments, and of whatever external systems store per partition. If a recreated ID were a different partition
that happens to share those keys, state recorded for the removed data would silently apply to unrelated
records. This proposal therefore defines a recreated ID as **the same partition, continuing after all of its
earlier data has been deleted**. Both its leader epochs and its offsets continue from where the removed
partition ended:

- **Leader epoch.** Every removal records the leader epoch that the partition had when it was removed. A
  recreated partition is registered with `PartitionRecord.StartLeaderEpoch` and `LeaderEpoch` both one above
  it, so every leader epoch after the recreation is greater than every leader epoch before the removal.
- **Offset.** Every removal records the final log end offset of the sealed partition. A recreated partition
  is registered with `PartitionRecord.StartOffset` equal to it. A replica that creates an empty log for the
  partition starts the log at `StartOffset`, which is therefore both the log start offset and the offset of
  the first new record: the offsets of each partition ID continue without a gap.

The topic keeps both values for every removed ID in `TopicRecord.RemovedPartitions`, in the metadata log and
across snapshots, because the removed partition itself is no longer present. The entry of an ID is dropped
when the ID is created again, since the values then live in its `PartitionRecord`. The list is also what
identifies a removed ID: an ID that the topic does not have and that has no entry was never allocated, and
it is created with `StartLeaderEpoch = 0` and `StartOffset = 0`.

Every offset that anyone holds for the removed data is consequently at or below the log start offset of the
recreated partition. This is the situation that retention produces whenever it deletes records that a reader
has not reached, and every Kafka component and external system already handles it. No holder of
per-partition state needs to know that a removal took place:

| Holder | Behavior after the ID is created again |
|--------|-----------------------------------------|
| Consumers and other fetchers | A position equal to `StartOffset` continues with the first new record, with no gap and no duplicate. A lower position receives the existing `OFFSET_OUT_OF_RANGE` error and follows `auto.offset.reset`, as it does after retention. This does not depend on the client sending leader epochs. For clients that do, leader epochs keep increasing, so cached metadata is replaced rather than rejected as stale. |
| Committed offsets | The group coordinator removes the committed offsets of a removed partition except those equal to its final offset. A group that had read the partition to its end therefore resumes at `StartOffset` with the first new record, without consulting `auto.offset.reset`. A group that was behind has no committed offset left and follows `auto.offset.reset`, as it would for an out-of-range offset. See Consumer Offset Cleanup. |
| Replicas | A local log whose latest leader epoch is below `StartLeaderEpoch` is never adopted. A broker that observes the recreation in a delta or snapshot deletes the old replica first; at startup such a log is set aside as `.stray`. Independently, a follower whose log ends before the leader's log start offset truncates fully and restarts there under the existing replication protocol. |
| Producers | The recreated partition has no producer state, as a partition in which retention has deleted every record of a producer. Producers that wrote to the ID before continue without a reset, and a Produce request that arrives after the recreation is an ordinary write; see Idempotent Producers. |
| Share coordinator | Share state is initialized at `StartLeaderEpoch`. State with a lower leader epoch is neither readable nor writable and is tombstoned. The group coordinator records, with each partition whose share state it has initialized, the `StartLeaderEpoch` at that time. When a shard is loaded and whenever metadata changes, it compares the recorded value with the partition's current `StartLeaderEpoch` and initializes the partition again if the current one is higher. It therefore detects a recreation even if it observed neither the removal nor the recreation. |
| External systems | A stored offset is below the new log start offset and takes the system's existing out-of-range path. |
| Remote storage | Every remote segment of the removed data ends below `StartOffset` and carries a leader epoch below `StartLeaderEpoch`. Such a segment is never read, since no fetch is served below the log start offset, and it is not part of the new leader's epoch lineage. Deletion on removal is limited to segments below the final offset, and the leader of the recreated partition deletes any that remain; see Remote/Tiered Storage. |

Both values are kept per partition ID rather than as one value for the topic. A recreated partition thus
starts exactly where the removed partition with its ID ended, so a reader that had reached that end, such as
an external system that stores its own offsets, continues with the first new record, and partition offsets
show no unexplained jump. The cost is one entry in `TopicRecord` for each removed ID that has not been
created again.

One limitation remains:

- **`auto.offset.reset=latest`.** A consumer that falls back to this policy starts at the end of the
  recreated partition and does not read the records written to it before then. This is the existing behavior
  for an out-of-range position, not one introduced here. A group that had read the removed partition to its
  end does not fall back, because its committed offset is kept.

#### Unclean Leader Election

A draining partition can elect a leader uncleanly under the existing rules, when
`unclean.leader.election.enable` allows it or an operator requests it. An unclean election discards records
that the previous leader had acknowledged. For a draining partition this has the consequences that it has
for any partition:

- A transaction marker can be among the discarded records, which leaves the new leader with an open
  transaction. A partition that is not sealed then waits: the previous confirmation no longer applies, and
  the new leader cannot confirm until the transaction is aborted, for example with `kafka-transactions.sh
  abort`. A partition that is already sealed is removed without a new confirmation, so the guarantee that
  every transactional record has an outcome before it is deleted does not hold for it.
- The log of the new leader can end below offsets that consumers have read. A final offset that the new
  leader reports is then lower than those offsets. After the ID is created again, a position or a stored
  offset above `StartOffset` refers to new records once the log has grown past it. Clients that validate
  their position with leader epochs detect this and reset; holders of plain offsets do not.

A final offset that was recorded before the election is not affected. This proposal adds no protection
against the two cases above: a deployment that enables unclean leader election already accepts them for
every partition.

#### Metadata Replay and Snapshots

Each `PartitionDrainingRecord` replaces the whole drain state of its partition: the deadline, the write
fence time and state, the leader confirmation, the seal and the final offset. A record that advances one of
them repeats the others. A cancellation (`DeadlineMs=-1`) and a removal clear them all, and a subsequent
drain starts from an empty state. Snapshot records include the complete drain state of every draining
partition, and unrelated deltas retain it.

Snapshot reconciliation compares the previous image with the completed snapshot by topic UUID and partition
ID. If the same topic UUID remains but an old partition ID is omitted, previously hosted replicas receive
local deletion work. Retained partitions use the snapshot's drain state, and the topic's list of removed
partitions identifies the removed IDs. Subsequent ELR clearing in the same metadata delta must preserve a
removal, without reintroducing the removed ID or generating leader, follower, or directory updates that
recreate its replica.

A broker that restores from a snapshot installs the write fence only for drains with `WritesFenced=true` and
the seal only for drains with `Sealed=true`. A snapshot that retains a partition but omits its former drain
clears both, keeping the existing local log when the drain was canceled.

After controller failover, the new active controller restores deadlines, write fences, leader confirmations,
seals and final offsets from the log or snapshot. It needs a new confirmation only for an unsealed partition
whose epoch has changed since the leader confirmed it.

### Broker

Brokers enforce the committed drain state locally, confirm transaction safety to the controller, and stop
replicas after metadata removal. Storage cleanup does not control the authoritative partition state.

#### During Draining

| Mechanism | Behavior | Rationale |
|-----------|----------|-----------|
| Produce requests (data), write grace period | Accepted normally | Drain-aware producers leave at their next metadata refresh without failed sends |
| Produce requests (data), writes fenced | Rejected with `NOT_LEADER_OR_FOLLOWER` | Remaining producers refresh metadata and reroute |
| Produce requests (txn COMMIT/ABORT markers) | Allowed with acks=all and normal min ISR | Preserve transaction marker durability |
| Produce requests (data), partition sealed | Rejected with `NOT_LEADER_OR_FOLLOWER` | Unchanged from the write fence |
| Transaction markers, partition sealed | Acknowledged with success without being written | The marker belongs to a transaction with no data in the partition; the log end stays final and the transaction completes |
| Fetch requests | Served normally | Consumers drain remaining data |
| Follower replication | Continues normally | Leader failover requires caught-up followers |
| ISR management | Unchanged | Standard ISR expand/shrink behavior |
| Leader election | Allowed | Consumers need available leader |
| ListOffsets / OffsetFetch / OffsetCommit | Served normally | Consumers may still commit progress |

#### Drain Confirmation

Every two seconds, a broker evaluates each draining partition that it leads and whose writes are fenced. The
interval is fixed and is not a configuration. The broker evaluates against metadata that it has fully
applied, including the corresponding fences, seals and registrations, never against metadata that it has
received but not yet applied. A partition is evaluated in one of two cases:

- The partition is not sealed and the applied metadata holds no confirmation at its current partition epoch.
  The broker checks transaction safety and logs the reason for a partition that is not safe.
- The partition is sealed and the applied metadata holds no final offset. The broker reports the log end
  offset once the high watermark has reached it.

It sends one `ConfirmPartitionDrain` request, of at most 2000 partitions, with the confirmations and the
final offsets.

The broker keeps no record of what it has sent. A request is repeated until the controller's record of it
reaches the broker, which also covers lost requests, lost responses and rejected requests. Once the record
arrives, the partition is not evaluated again until it falls into one of the two cases above.

Evaluation runs separately from broker heartbeats and uses its own connection to the controller, so
evaluating partitions cannot delay a heartbeat and get the broker fenced. It also does not wait for the
storage cleanup of other partitions, which can take long when remote storage is involved.

#### On Removal

When a broker applies a `RemovePartitionRecord`, or finds that a snapshot omits a partition of a topic UUID
that the snapshot still contains:

1. **Stop replication**: The partition is removed from the replica fetchers, including a move between log
   directories that is in progress.
2. **Stop serving**: The partition stops serving requests. Requests that are waiting on it, such as delayed
   produce and fetch requests, complete through the existing not-leader path, and its metrics are removed.
3. **Delete the local log**: The log directory is renamed with the `.delete` suffix and deleted in the
   background after the configured file delete delay, like the log of a deleted topic.
4. **Delete remote data**: For a topic with remote storage, the broker stops the partition's remote log
   tasks. Whether it also deletes the remote segments follows the ownership rules under Remote/Tiered
   Storage. Remote deletion is limited to segments that end below the partition's final offset.

The partition remains absent from metadata and cannot resume serving if storage cleanup fails. Local log
deletion is queued before remote deletion starts; remote deletion may wait for storage and metadata
operations and does not define when the Admin deletion request succeeds.

#### Offline Broker Recovery

- **Running broker catching up from records**: An explicit removal stops a previously hosted replica and
  enters the standard local/remote cleanup path.
- **Running broker catching up from a snapshot**: A retained topic UUID with omitted old IDs is compared
  against the broker's previous image. Missing replicas are stopped and their local logs are queued for
  deletion; remote cleanup follows the snapshot fallback below.
- **Cold startup without the previous image**: The final metadata image identifies unassigned local logs as
  stray. Existing startup handling moves them aside with a `.stray` suffix, retaining them rather than
  enqueueing normal `.delete` cleanup. This path does not reconstruct historical remote cleanup ownership.
  This proposal adds no durable remote garbage-collection job or object-store scan for such a bootstrap.

### Clients

#### Producer

Automatic routing away from draining partitions requires an updated producer client that understands
`MetadataResponse` v14 and excludes `IsDraining=true` partitions. Applications using such a client do not
need to change their producer calls. After a metadata refresh, newly partitioned records use only active
partitions.

During the write grace period the producer learns of the drain from its periodic metadata refresh
(`metadata.max.age.ms`, 5 minutes by default) rather than from an error. Draining partitions still accept
writes, so batches that were already assigned to them, and transactions that include them, complete
normally. A producer that refreshes within the grace period therefore sees no failed sends. The grace period
should be longer than the producers' `metadata.max.age.ms` plus the time they need to deliver queued
batches.

A producer that still targets a draining partition after its writes are fenced is rerouted by the error
path:

1. Producer sends to a fenced draining partition → `NOT_LEADER_OR_FOLLOWER`
2. `NOT_LEADER_OR_FOLLOWER` is retriable and makes the producer refresh its metadata
3. Metadata refresh returns:
   - **v0–v13**: All retained partitions remain in the list so legacy consumers can read them. These
     versions cannot identify draining partitions, so producers may continue selecting them and receive
     write errors.
   - **v14**: Draining partitions included with `IsDraining=true`; the producer excludes them from the
     partitions it routes to
4. Subsequent sends without an explicit partition use `hash(key) % newActiveCount` or the sticky
   partitioner.

Step 4 applies to drain-aware producers using v14. Legacy producers must be upgraded for automatic rerouting
during draining; otherwise applications must stop targeting the draining tail or accept retries and delivery
failures until physical removal is reflected in metadata. Their writes succeed during the write grace period
and fail once writes are fenced. The same legacy Metadata request serves both producers and consumers, so
the broker cannot safely omit draining partitions only for legacy producers.

Batches already assigned to a draining partition keep their original partition and are delivered normally
during the write grace period. Once writes are fenced they are not repartitioned and may fail after retries
or `delivery.timeout.ms` are exhausted. A metadata refresh only changes routing for records whose partition
has not yet been selected.

A record that the application sends to an explicitly chosen partition is handled like an assigned batch. The
producer neither redirects nor rejects it: it sends the record to the draining partition, where it is
written during the write grace period and rejected with `NOT_LEADER_OR_FOLLOWER` once writes are fenced.
Excluding draining partitions from routing therefore affects only records for which the producer selects the
partition. After removal the ID is unknown to the producer, like any ID beyond the partition count: `send()`
waits up to `max.block.ms` for metadata that contains it and then fails with a `TimeoutException`.

Filtering the writable routing view must not bypass leader-epoch validation or topic-UUID changes. The
producer processes those metadata updates before excluding draining partitions. Responses with older leader
epochs do not replace newer metadata just because a draining partition was excluded from routing. Partition
metadata errors still trigger the normal refresh path. Full and partial updates follow the same rules.

Adaptive unkeyed routing collects load statistics only after queues cover every partition in the current
active set. Queues left over from removed or draining partitions do not count toward that coverage. Existing
handling of missing leaders and broker-availability exclusions remains in effect, and already queued batches
retain their original partitions.

#### Idempotent Producers

Producer state is kept per partition and is part of the partition's log. It is deleted with the log when the
partition is removed, and no other partition is affected. Reopening before removal retains the log and the
producer state.

A recreated ID starts with an empty log at `StartOffset` and no producer state. This is the state of a
partition in which retention has deleted every record of a producer, and the existing rules apply:

- **Idempotent producers, and transactional producers on transaction version 1.** A leader that has no state
  for a producer accepts its next batch at any sequence number. A producer that wrote to the ID before the
  removal therefore continues with its next sequence number and needs no reset.
- **Transactional producers on transaction version 2.** A leader that has no state for such a producer
  accepts only sequence number 0. These producers restart their sequence numbers at 0 after every
  transaction, and every transaction that wrote to the partition ended before the partition was sealed, so
  the first batch that a producer sends to the recreated ID has sequence number 0.

A Produce request that arrives after the recreation is an ordinary write to the partition. A retry of a
batch that the removed partition had already appended is not recognized as a duplicate, because the producer
state that would identify it was deleted with the log. A producer retries a batch for at most
`delivery.timeout.ms`, and a partition rejects data for at least `partition.drain.timeout.ms` before it can
be removed, so this requires a drain interval shorter than the producer's delivery timeout and an immediate
recreation. Transactional batches are additionally subject to the existing transaction verification, which
rejects a batch whose transaction has ended.

#### Transactions

- In-flight transactions that include a draining partition proceed normally during the write grace period.
  Once writes are fenced, data produce is rejected, but COMMIT/ABORT markers bypass the write fence. Markers
  retain `acks=all` and `min.insync.replicas`; an unavailable ISR blocks removal until transaction
  completion is safe.
- After a metadata refresh, newly selected producer routing excludes draining partitions. Stale or
  explicitly addressed transaction requests can still reference them; broker data writes remain rejected
  once writes are fenced.
- A sealed partition acknowledges markers without writing them. Only a transaction that includes the
  partition without having written data to it can still send one, so nothing in the log depends on the
  marker, and the transaction completes normally.
- `WriteTxnMarkers` to removed partitions: broker returns `UNKNOWN_TOPIC_OR_PARTITION`; transaction
  coordinator retries until metadata propagates, then drops the partition from the pending set.
- A transaction that stays open on a fenced partition blocks its removal. It ends when its transaction
  timeout expires, or an operator can abort it with the existing `kafka-transactions.sh abort` command.

#### Consumer

##### During Draining

- Consumer group assignment **still includes** draining partitions
- Consumers fetch and commit offsets normally — draining the remaining data
- No rebalance triggered by entering DRAINING (partition still exists)

##### On Removal

- Fetch returns `UNKNOWN_TOPIC_OR_PARTITION` → metadata refresh → consumer group rebalance
- Assignment updated to exclude removed partitions
- A member that gives up a removed partition can still commit its position for it. The group coordinator
  accepts the commit, so the rebalance is not held up; see Consumer Offset Cleanup.
- **Manually assigned consumers** receive no error. A consumer that uses `assign()` handles
  `UNKNOWN_TOPIC_OR_PARTITION` by refreshing its metadata, and `poll()` returns no records for the removed
  partition, as it does after a topic is deleted. The application has to notice the removal itself, for
  example by comparing its assignment with `partitionsFor()` or `Admin.describeTopics`, and drop the
  partition. If the ID is created again while it is still assigned, the consumer resumes: a position at the
  final offset continues with the first new record, and a lower position follows `auto.offset.reset`.

The updated Uniform consumer and Simple share assignors reconcile prior ownership against the current
partition set before retaining assignments or calculating quotas. Both homogeneous and heterogeneous
subscriptions must cover the remaining partitions without assigning removed IDs. Consumer reconciliation
still follows the revoke, acknowledgement, and stable-assignment sequence; an old ownership report during
revocation does not make a removed ID eligible for a new target assignment.

Legacy consumers keep discovery and reads throughout draining. Physical removal additionally requires an
assignor that handles a reduced partition set. Older classic Sticky and CooperativeSticky client binaries
retain removed ownership and must be upgraded before relying on their post-removal rebalances; keeping
legacy Metadata responses complete cannot repair those client-side assignment algorithms.

### Interaction With Other Features

#### Consumer Offset Cleanup

When a partition is removed, the group coordinator removes its committed and pending transactional offsets,
except those that equal the partition's final offset. The topic's list of removed partitions
(`TopicRecord.RemovedPartitions`) identifies the removed IDs and supplies their final offsets.

An offset other than the final offset refers to deleted data and would be out of range if the ID were
created again, so nothing is lost by removing it. An offset equal to the final offset is the position of a
group that has read the partition to its end. It is kept, so that the group resumes with the first new
record when the ID is created again, instead of depending on `auto.offset.reset`, which with `latest` would
skip the records written before the group is assigned the partition. A kept offset remains until the ID is
created again, the group's offsets expire or are deleted under the existing rules, or the topic is deleted.
Until then, tools that list the offsets of a group show it for a partition that does not exist.

Shard loading and metadata updates reconcile the removed IDs, and scheduled cleanup retries failed writes.
If a shard loads before usable metadata is available, reconciliation waits for the first usable image. An
empty image or an unknown topic alone is not evidence of individual partition deletion; UUID checks respect
the recorded topic UUID when one is present, preventing cleanup against a different topic incarnation.
Offsets remain until tombstones replay successfully. Retention alone is insufficient: offsets for actively
subscribed groups may never expire.

The coordinator applies its own metadata image to commits as well as to cleanup. Members still commit their
positions for a partition while they give it up, so commits for a removed ID keep arriving after the
removal. Rejecting all of them would make every member retry its commit and hold up the rebalance that
follows each removal. While its image lists an ID as removed, the coordinator therefore decides by the
committed offset:

- **An offset at or below the final offset is accepted.** It is a position in the removed data. Cleanup
  removes it afterwards unless it equals the final offset.
- **An offset above the final offset is rejected** with `UNKNOWN_TOPIC_OR_PARTITION`, which clients retry.
  Such an offset can only belong to an ID that has been created again and that the coordinator's image does
  not show yet. Accepting it would let cleanup remove an offset of the new data. The retry succeeds once
  the image shows the ID.

Once its image shows the ID again, commits are accepted under the existing rules and the offsets of the ID
are no longer candidates for cleanup. Cleanup therefore never removes an offset that refers to the data of a
recreated partition.

Brokers pass commits and offset deletions for an ID that the topic lists as removed on to the coordinator
instead of answering them from their own metadata. An ID that was never allocated is still rejected by the
broker with `UNKNOWN_TOPIC_OR_PARTITION`. `OffsetDelete` removes the offsets stored for a removed ID,
including a kept final offset.

The existing rule that the last commit wins is unchanged. If a member commits a lower offset after the final
offset has been committed, the lower offset replaces it and is then removed by cleanup, and the group
follows `auto.offset.reset` when the ID is created again.

Cleanup is housekeeping rather than a correctness requirement. If an ID is created again before cleanup has
completed, the offsets that remain refer to the removed data and are handled as described under Partition ID
Reuse.

#### Share Groups (KIP-932)

Share groups reconcile both assignment/initialization metadata and persisted delivery state:

- The group coordinator removes positively deleted partition IDs from its initializing and initialized sets
  through durable records, retaining whole-topic deletion state. Late initialization callbacks are filtered
  against the current topic UUID and valid IDs; they cannot restore removed IDs or continually trigger new
  rebalance epochs after a shrink has settled.
- The initialization state of each partition records the partition's `StartLeaderEpoch`. When a shard is
  loaded and whenever metadata changes, the group coordinator compares it with the partition's current
  `StartLeaderEpoch`. A higher current value means that the ID was removed and created again, and the
  coordinator initializes its share state again. Detection does not depend on the shard having been loaded
  when the removal or the recreation happened.
- The share coordinator writes tombstones for removed delivery-state entries in `__share_group_state`. Shard
  load and the first usable metadata image reconcile removals whose live notifications were missed. Unknown
  topics, an empty image, and never-allocated IDs do not by themselves prove individual deletion.
- Cleanup changes state and releases its log-pruning fence only when tombstones replay. Failed append and
  rollback preserve retry eligibility. Cold-partition snapshotting also finds removed entries, writes
  tombstones instead of fresh snapshots for them, and allows the coordinator runtime to split large cleanup
  results across log batches, including when all entries were already cold.

Unacknowledged deliveries for removed partitions are abandoned. Retained and draining partitions keep their
delivery state; cleanup does not infer deletion merely from the producer's smaller active partition count.

#### Kafka Streams

Both Streams protocols derive tasks from the remaining source partitions and revoke removed tasks. A
heartbeat may report ownership that was previously assigned to that member while revocation is pending.
Existing changelog topics may retain extra partitions; they must still cover every active task. Repartition
topics keep exact partition counts, and co-partitioned join inputs must still match. Operators must
coordinate join input changes and must not shrink application-managed internal topics.

Revoking the removed tasks is sufficient only for stateless topologies. A stateful application keeps state
per task, and a reduction changes the partition, and therefore the task, to which a key is routed. The task
that receives a key afterwards has none of the state that the removed task built for it, so aggregations
start again for those keys and joins miss their earlier records. The state of a removed task is not
migrated. An increase of the input partition count already has this consequence, and the remedy is the same:
after the partition count of its input topics changes, a stateful application must be reset with the
application reset tool or restarted under a new `application.id`.

The Streams application reset tool validates that CSV reset-plan keys exactly match the selected current
input partitions before any offset query or seek. Stale or incomplete plans fail without partially moving
consumer positions; a valid plan may still include retained draining input partitions.

#### Kafka Connect and MirrorMaker 2

- **Sink connectors**: retain draining reads; post-removal rebalance requires a shrink-aware consumer
  assignor
- **Source connectors**: automatic routing during draining requires an updated, drain-aware producer client
- **MirrorMaker 2**: detects partition deletion on source; does NOT propagate to target. Operators must
  separately delete partitions on target.

#### Remote/Tiered Storage

During DRAINING, remote log copying, retention, and reads continue under their existing rules; previously
written local segments may still be eligible for upload. On permanent removal, remote cleanup is selected by
topic UUID and partition ID:

- For an explicit removal with a valid leader, the replica that was leader immediately before removal
  requests remote deletion. The captured registration includes leadership changes in the same metadata
  delta; an older image's leader is not sufficient to choose the owner. Other replicas stop their tasks
  without deleting the shared remote data.
- A snapshot omission has no captured removal leader. For such a positively identified removal, any
  previously hosted replica may request idempotent remote segment deletion. A concurrent attempt may still
  report a late terminal-metadata error after the objects have already been removed.
- Losing a local replica through ordinary reassignment is not permanent partition removal and must not
  delete the partition's remote data.

Remote segments are keyed by topic UUID and partition ID, and a removed ID can be created again. Remote
deletion is asynchronous and may be requested by a broker that applies the removal late, so it must never
reach a segment written after a recreation. Three rules ensure this:

- **Deletion is bounded by the final offset.** Remote deletion for a removed partition deletes only segments
  whose end offset is below the partition's final offset. The final offset comes from
  `RemovePartitionRecord`, or from `TopicRecord.RemovedPartitions` when the removal is observed as a
  snapshot omission. Every record of the removed partition is below that offset and every record written
  after a recreation is at or above it, so the bound separates the two exactly.
- **A broker that observes the ID as created again requests no remote deletion.** This covers a broker whose
  metadata delta or snapshot contains both the removal and the recreation. The remaining segments then
  belong to the new leader.
- **The leader of a recreated partition deletes the remaining segments.** Every such segment ends below the
  partition's log start offset (`StartOffset`) and has only leader epochs below `StartLeaderEpoch`. The
  existing remote retention of the leader already deletes segments below the log start offset and segments
  whose leader epochs are not in the leader's epoch lineage; no new cleanup task is added.

Remote deletion uses the existing path that stops a partition and deletes its remote data, as topic deletion
does: it cancels the partition's remote tasks, marks each segment as being deleted in the remote log
metadata, deletes the remote objects and marks the deletion as finished. This is not a new independently
scheduled cleanup service. Errors are logged after local deletion has been queued and do not restore the
partition or reverse the controller's removal. Remote objects can remain after a failed attempt: there is no
new durable retry queue or cold-bootstrap object-store sweep. If the ID is created again, the new leader's
remote retention reclaims them as described above; otherwise operators may need to reclaim them through
existing storage management procedures. A replica whose local log cleanup fails does not request remote
deletion.

#### Log Compaction

Removing a partition of a compacted topic permanently deletes the latest value of every key stored in it.
Subsequent records for those keys are routed to the remaining partitions, which hold no earlier value for
them, so the topic no longer contains the state of a key until that key is written again. No drain interval
changes this, because the retained records never expire and are not copied elsewhere.

The controller therefore rejects DeletePartitions for a topic whose effective `cleanup.policy` contains
`compact`, including `compact,delete`, unless the request sets `AllowCompacted=true` for that topic:

| Topic `cleanup.policy` | `AllowCompacted` | Result |
|------------------------|------------------|--------|
| `delete` | either | Accepted; the flag has no effect |
| contains `compact` | `false` (default) | The topic fails with `INVALID_REQUEST` and an error message that names the policy and the flag. No drain is recorded |
| contains `compact` | `true` | Accepted |

The policy is the topic's effective value, including the controller's default when the topic has no
override, and it is evaluated when the request is accepted. The check applies to every DeletePartitions
request for the topic, including validate-only requests. Changing `cleanup.policy` after a drain has been
accepted neither cancels nor blocks that drain. Reopening with CreatePartitions is never affected.
`AllowCompacted` acknowledges the loss of key state and nothing else: it does not shorten the write grace
period or the drain interval, and it does not bypass the transaction-safety confirmation.

Callers should set the flag only when the affected keys can be lost or restored, for example because the
application rewrites them after the shrink or can rebuild the topic from another source.

The log cleaner continues during DRAINING, which keeps the log small. On removal, a compaction that is in
progress is stopped before the log directory is renamed.

#### Reassignment During Draining

Draining does not restrict partition reassignment. `AlterPartitionReassignments` can start or cancel a
reassignment of a draining partition, and `DeletePartitions` can target partitions that are being
reassigned. A drain can last a long time, or indefinitely while removal is blocked, and operators must
remain able to move replicas off a broker during it, for example to decommission the broker.

A draining partition is replicated like any other, so a reassignment needs no special handling:

- Replicas that join receive the drain state, including the write fence, from the same metadata as their
  assignment, and reject data writes if they become leader.
- Every step of a reassignment changes the partition epoch. A leader confirmation applies only to the epoch
  at which it was made, so it is discarded and the current leader confirms again; removal cannot rely on a
  confirmation that predates the reassignment.
- Removal does not wait for a reassignment to finish. Removing the partition removes all of its replicas,
  including those being added, and ends the reassignment, as deleting the topic does.
- Remote data is deleted by the replica that was leader immediately before removal, as specified under
  Remote/Tiered Storage. A replica that loses its assignment through the reassignment does not delete it.

#### Other Interactions

| System | Behavior |
|--------|----------|
| CreatePartitions | Reopens retained draining IDs up to the target, then creates the IDs above the retained count; removed IDs are created again, empty, with leader epochs and offsets that continue after the removed data |
| AlterPartitionReassignments | Allowed for draining partitions, including cancellation; see Reassignment During Draining |
| Reassignment verification | Old plans referencing removed partitions report missing current replicas; verification and throttle cleanup can finish |
| DeletePartitions during reassignment | Allowed; the reassignment continues until it completes, is cancelled, or the partition is removed |
| DeleteTopics | Allowed; supersedes draining (cancels scheduled removal) |
| ElectLeaders | Allowed for draining partitions |
| Internal topics | Every internal topic, such as `__consumer_offsets`, `__transaction_state` and `__share_group_state`, and `__remote_log_metadata` are protected; DeletePartitions returns `INVALID_TOPIC_EXCEPTION` |
| Compacted topics | Rejected with `INVALID_REQUEST` unless the request sets `AllowCompacted=true` |
| Retention policy | Continues running during draining (not paused) |
| Fetch sessions | Incremental fetch returns `UNKNOWN_TOPIC_OR_PARTITION` on removal; client removes partition |
| Static membership (KIP-345) | Partition removal triggers immediate rebalance (metadata change, not member failure) |

### Operations

The workflows below separate the acceptance of a request from the asynchronous removal. They use the public
interfaces defined later; the controller validates and commits every lifecycle change.

#### Delete Partitions

1. The caller names, for each topic, the number of active partitions to keep, through
   `Admin.deletePartitions`. The command-line tool takes it from `--decrease-partitions-to`.
2. The controller authorizes each topic and checks the metadata version, `delete.topic.enable`, the
   protected internal topics, the compacted-topic rule, the count, which must leave at least one active
   partition, and the mutation quota. A validate-only request ends here and changes nothing. A request that
   names the target of a drain that is already in progress succeeds here without further effect.
3. For each accepted topic, the controller writes one `PartitionDrainingRecord` per active partition with an
   ID of the count or higher, with `WriteFenceMs = now + partition.drain.write.grace.ms` and `DeadlineMs =
   WriteFenceMs + partition.drain.timeout.ms`. With a zero grace period the record also sets
   `WritesFenced=true`. Partitions of the topic that are already draining keep their state and their times.
4. A topic is accepted as a whole or not at all. If it fails validation, or its records do not fit into the
   records that one request may write, none of its records are written. Topics that were accepted earlier in
   the same request are unaffected.
5. The request succeeds when the records are committed. Success means that the drain was accepted, not that
   anything has been removed.
6. The partitions then pass through the write grace period, the drain interval, the seal and the removal
   described under Partition Lifecycle. Brokers delete the logs, and the coordinators clean up their state,
   after the removal is committed.

#### Validate a Deletion

The caller sets `DeletePartitionsOptions.validateOnly(true)` or the request's `ValidateOnly` field, or
passes `--validate-only` to the command-line tool. The controller performs the checks of step 2 above
without writing records. A successful validation does not start a drain or reserve the target, and it does
not guarantee that a later request passes against changed metadata.

#### Reopen Draining Partitions

1. The caller uses `CreatePartitions` with a target above the current active count. The command-line tool
   selects this path for a `--partitions` increase, including a target within the retained count.
2. The controller cancels the drains of the retained IDs below the target with `DeadlineMs=-1`. Their logs,
   offsets, producer state and replica assignments remain intact. Higher IDs continue draining.
3. A target above the retained count also creates partitions, with assignments supplied only for those. An
   ID whose removal was already committed is created again, empty, with offsets that continue after the
   removed data. Neither reopening nor recreation recovers removed data.

#### Monitor a Drain

1. The caller uses `Admin.describeTopics` or `kafka-topics.sh --describe` to inspect retained partitions and
   their drains. `DescribeTopicPartitions` v1 supplies the drain state, the write fence time and the
   earliest removal time. The Metadata fallback and descriptions by topic ID report only that a partition is
   draining.
2. During draining, the physical retained count includes draining IDs while the active count excludes them.
   Reaching the deadline does not prove that removal is safe or complete; removal can remain blocked.
3. A partition that is still present after its deadline is blocked. Removal proceeds from the highest
   partition ID, so the highest draining ID of the topic shows the cause. `WRITES_FENCED` means that its
   leader has not confirmed transaction safety: the partition has no leader, a transaction is open, or the
   log is not fully replicated, and the leader's log names the reason. `SEALED` means that the final offset
   has not been reported: the partition has no leader, or its log is not fully replicated while its ISR is
   below `min.insync.replicas`. `READY_FOR_REMOVAL` on a lower ID means only that it waits for a higher one.
   The `PendingDrainRemovals` gauge counts the blocked partitions.
4. Committed removal drops the IDs from the metadata image. Neither acceptance nor metadata absence
   guarantees that every local file or remote object has already been reclaimed.

#### Delete the Topic During a Drain

The existing `DeleteTopics` operation supersedes the drain. Replaying `RemoveTopicRecord` discards the drain
state of the topic's partitions, and later removal checks skip the absent topic.

### Failure Handling

| Layer | Failure | Client Impact | Recovery |
|-------|---------|:---:|----------|
| Controller RemovePartitionRecord write | Fenced mid-write | None | Automatic — new controller re-schedules |
| Controller write-fence record | Controller unavailable or failing over at `WriteFenceMs` | None; writes stay accepted for longer | The next active controller fences on its first check and moves the deadline later by the delay |
| Sealed partition | Leader fails before reporting its final offset | None; markers are still acknowledged | The next leader reports its own final offset. Without a leader the partition stays sealed until one returns, it is reopened, or the topic is deleted |
| Sealed partition | ISR falls below `min.insync.replicas` while the log is not fully replicated | None; markers are still acknowledged and reads continue | The leader reports its final offset once the ISR is back at the minimum and the high watermark has reached the log end. Until then the partition stays sealed, unless it is reopened or the topic is deleted |
| ConfirmPartitionDrain request | Lost request or response, controller failover, or a rejected confirmation | None; the partition stays DRAINING | The leader repeats the confirmation at its next periodic evaluation until the controller's record reaches it. A recorded confirmation survives controller failover |
| Broker log directory rename | Disk error | Partition stays absent from metadata; storage cleanup is incomplete | Existing storage-failure handling; restart can quarantine stale logs as `.stray` rather than guarantee deletion |
| Broker log file deletion | I/O error | Partition stays absent; files may remain | Deletion uses the configured file-delete delay; errors are logged and remaining `.delete` directories are rediscovered on restart |
| Remote storage deletion | Network/throttling | Partition stays absent; remote objects may remain | Error logging; the leader's remote retention reclaims them if the ID is created again, otherwise existing storage management procedures; no new durable retry job |
| Offset tombstone generation | Coordinator unavailable | Stale offsets await cleanup | Reconcile durable removed IDs on load/metadata update and retry tombstone writes |
| Share initialization or delivery cleanup | Append failure, rollback, or missed metadata event | Removed state awaits durable cleanup | Replay-aware retries, load/usable-image reconciliation, and cold delivery-state cleanup with batch splitting |

**Design principle:** Partition removal from metadata is authoritative. Physical storage cleanup is
best-effort; it does not guarantee eventual reclamation after every failure. Cleanup failure cannot recreate
the partition. State that outlives the removal cannot be mistaken for state of an ID that is later created
again: every offset it holds is at or below the `StartOffset` of the recreated partition, and every leader
epoch it holds is below its `StartLeaderEpoch`.

## Public Interfaces

The following inventory covers the new interfaces and the changed behavior of existing interfaces. Protocol
fields, defaults, tags, and versions are defined here even when their lifecycle behavior is also described
in Proposed Changes.

| Surface | Interface changes |
|---------|-------------------|
| Command-line tools | `kafka-topics` alteration and describe output; Streams reset `--from-file` validation; reassignment `--verify` handling of removed IDs. Unix and Windows wrappers use the same contracts. |
| Client and controller messages | New DeletePartitions request/response; Metadata request/response v14; DescribeTopicPartitions request/response v1; new ConfirmPartitionDrain request/response. |
| Existing RPC behavior | CreatePartitions reopening and recreation of removed IDs; draining Produce/Fetch/offset/transaction behavior; reassignment of draining partitions; consumer, share, and Streams assignment reconciliation; whole-topic deletion and leader election interactions. |
| KRaft metadata | TopicRecord v1 with the list of removed partitions; PartitionRecord v3 with the start leader epoch and start offset; new PartitionDrainingRecord and RemovePartitionRecord. |
| Coordinator records | ShareGroupStatePartitionMetadataValue records the start leader epoch of each partition whose share state is initialized. |
| Java SDK | Admin deletion overloads with `PartitionsToDelete`, options and results; KafkaAdminClient and ForwardingAdmin implementations; TopicPartitionInfo additions and the `PartitionDrainState` enum; NewPartitions semantics; TopicConfig constants. |
| Authorization and quotas | Existing topic DELETE permission, the existing `delete.topic.enable` switch and controller mutation rate; strict enforcement from DeletePartitions v0, including validation requests. |
| Configuration and metrics | Topic write grace period and drain interval, each with a broker-level default; the controller's drain check interval; metadata-version gate; three controller metrics and the standard request metrics for DeletePartitions; existing metric contributions during draining and removal. |

### Command-Line Tools

#### kafka-topics

The changes apply to `kafka-topics.sh` and `windows/kafka-topics.bat`.

| Option | Status | Contract |
|--------|--------|----------|
| `--decrease-partitions-to <n>` | New | The number of active partitions that the topic keeps; the partitions with an ID of `n` or higher are deleted. Requires `--alter`. Must be positive and below the topic's active count. Mutually exclusive with `--partitions` and `--replica-assignment`. |
| `--validate-only` | New flag | Requires `--alter` together with `--decrease-partitions-to` and is rejected with any other operation. Sends the request with `ValidateOnly=true` for every matched topic. |
| `--allow-compacted` | New flag | Requires `--alter` together with `--decrease-partitions-to` and is rejected with any other operation. Sets `AllowCompacted` for every matched topic. |
| `--partitions <n>` | Existing | With `--alter`, the target number of active partitions, which can only increase: it reopens draining partitions, creates partitions, or both. An equal target is a no-op. A target below the active count is rejected, as it is today, and never starts a drain. |
| `--replica-assignment` | Existing | With `--alter`, the target must increase the active count. The list has exactly the target number of entries and repeats the replicas of every retained partition below the target; only the entries for partitions that do not exist are sent to CreatePartitions. |

##### Deleting Partitions

`--decrease-partitions-to` is the only option that reduces a topic. Its value is the number of active
partitions that the topic keeps, as in `PartitionsToDelete.decreaseTo` and the `Count` field of the request.
The partitions with an ID of that value or higher are deleted:

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --decrease-partitions-to 7
Initiated partition deletion for topic 'orders' to target count 7. Removal is asynchronous.
```

The tool prints this message only after the controller has accepted the drain. Acceptance is not removal:
the partitions are removed after the write grace period and the drain interval. The tool does not retry a
request that exceeds the mutation quota and reports the error instead.

The tool sends the target as it was given. It does not compute it from a partition count that it has read,
so a change of the partition count that happens at the same time cannot make it delete a different number of
partitions than intended. Repeating the command while the drain is in progress succeeds without further
effect. The tool rejects a value that is not a positive integer, and the controller rejects a target that is
not below the active count. For a topic with ten active partitions:

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --decrease-partitions-to 0
Error while executing topic command : --decrease-partitions-to must be a positive integer

$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --decrease-partitions-to 10
Error while executing topic command : Topic 'orders' has 10 active partitions; a target of 10 would not be a decrease.
```

With `--validate-only`, the controller performs every check of a real request, including authorization,
`delete.topic.enable`, the compacted-topic check, the count and the mutation quota, and records no drain.
Validation reflects the state at that moment; a later real request can still fail.

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --decrease-partitions-to 7 --validate-only
Validated partition deletion for topic 'orders' to target count 7. No change was made.
```

`--allow-compacted` has no effect on topics that are not compacted. The tool does not read topic
configurations: the controller decides for each topic whether the flag was required, so with a topic pattern
a compacted topic can fail while other matched topics are accepted.

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic user-profiles --decrease-partitions-to 3
Error while executing topic command : Topic 'user-profiles' has cleanup.policy=compact. Deleting partitions permanently removes the latest value of the keys stored in them. Use --allow-compacted to delete them anyway.

$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic user-profiles --decrease-partitions-to 3 --allow-compacted
Initiated partition deletion for topic 'user-profiles' to target count 3. Removal is asynchronous.
```

The write grace period and the drain interval come from the topic's configuration. Setting both to zero
fences writes at once and makes removal eligible without waiting for consumers. Removal still requires the
leader's transaction-safety confirmation, and the seal follows it by up to one
`partition.drain.check.interval.ms`, 30 seconds by default:

```bash
bin/kafka-configs.sh --bootstrap-server localhost:9092 \
    --entity-type topics --entity-name orders \
    --alter --add-config partition.drain.write.grace.ms=0,partition.drain.timeout.ms=0
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --alter --topic orders --decrease-partitions-to 7
```

##### Reopening and Creating Partitions

`--partitions` specifies the target number of active partitions. For a topic with five retained partitions
of which IDs 3 and 4 are draining:

| Request | Behavior |
|---------|----------|
| `--partitions 4` | Reopens partition 3 with CreatePartitions |
| `--partitions 5` | Reopens partitions 3 and 4 with CreatePartitions |
| `--partitions 3` | No change; the topic already has three active partitions |
| `--decrease-partitions-to 3` | Names the target of the drain in progress; succeeds without any change |
| `--decrease-partitions-to 2` | Extends the drain: partition 2 starts draining with its own write fence time and deadline; partitions 3 and 4 are unchanged |
| `--decrease-partitions-to 4` | Rejected with `INVALID_PARTITIONS`: it would reopen partition 3, which `--partitions 4` does |

The tool reports whether it reopened partitions, which keep their data, or created partitions, which are
empty. When the target does not exceed the retained count that the tool read, it sends an empty assignment
list, so that the request fails instead of creating empty partitions if a removal was committed in the
meantime:

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --partitions 10
Reopened partitions 7-9 of topic 'orders'. Their data is retained.

$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --partitions 10
Error while executing topic command : Partitions of topic 'orders' were removed while this command ran and cannot be reopened. Run the command again to create them; they will be empty.
```

A target above the retained count reopens the draining partitions and creates the rest, and the tool reports
both. The split is the one that the tool read before the request: if a removal is committed in between, a
partition reported as reopened has been created instead.

`--partitions` never reduces a topic. A mistyped target, such as `7` for `70`, fails instead of draining 63
partitions:

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --partitions 7
Error while executing topic command : Topic 'orders' has 70 active partitions, which is higher than the requested 7. --partitions cannot reduce the partition count. Use --decrease-partitions-to to delete partitions.
```

##### Describing a Drain

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
Topic: orders   TopicId: abc123   PartitionCount: 10   ActivePartitionCount: 7   DrainingPartitionCount: 3   ReplicationFactor: 3
  Partition: 0   Leader: 1   Replicas: 1,2,3   Isr: 1,2,3
  ...
    Partition: 7   Leader: 2   Replicas: 2,3,1   Isr: 2,3,1   DrainState: WRITE_GRACE   DrainWriteFenceMs: 1784124000000 (2026-07-15T14:00:00Z)   DrainDeadlineMs: 1784127600000 (2026-07-15T15:00:00Z)
    Partition: 8   Leader: 3   Replicas: 3,1,2   Isr: 3,1,2   DrainState: WRITE_GRACE   DrainWriteFenceMs: 1784124000000 (2026-07-15T14:00:00Z)   DrainDeadlineMs: 1784127600000 (2026-07-15T15:00:00Z)
    Partition: 9   Leader: 1   Replicas: 1,2,3   Isr: 1,2,3   DrainState: WRITE_GRACE   DrainWriteFenceMs: 1784124000000 (2026-07-15T14:00:00Z)   DrainDeadlineMs: 1784127600000 (2026-07-15T15:00:00Z)
```

`PartitionCount` remains the physical retained count. `ActivePartitionCount` and `DrainingPartitionCount`
are printed only when the topic has draining partitions. A draining partition reports `DrainState`, and
`DrainWriteFenceMs` and `DrainDeadlineMs` in epoch milliseconds, each followed by the same time in ISO 8601
UTC, so that an operator can see at a glance whether the time has passed. When the step or a time is
unavailable, as when describing by topic ID, the tool prints `DrainState: UNKNOWN` and `unknown` for the
time. A partition that is still listed after `DrainDeadlineMs` is blocked, and its `DrainState` shows at
which step, as described under DescribeTopicPartitions.

##### Topic Patterns

With a topic pattern, the tool applies the same target to every matched topic and completes its own check,
of the assignment for reopening, for every matched topic before it sends a request. This does not make the
operation atomic: the controller decides each topic separately, so some topics can fail while others are
accepted. With `--decrease-partitions-to`, for example, a matched topic that already has the target number
of partitions or fewer fails with `INVALID_PARTITIONS`.

#### kafka-streams-application-reset

The changes apply to `kafka-streams-application-reset.sh` and its Windows `.bat` wrapper. The existing CSV
format remains `topic,partition,offset`; `--input-topics`, `--from-file`, and `--dry-run` retain their
existing syntax. The `--from-file` help becomes:

```text
Reset offsets to values defined in CSV file. The plan must contain offsets for exactly the current partitions of the input topics.
```

When resetting a non-empty input selection, the CSV key set must equal the selected input topic partitions
discovered from current consumer metadata. Retained draining partitions remain part of that set; already
removed, missing, or unrelated partition IDs make the plan invalid. Equality is checked before querying
beginning/end offsets or seeking any input partition, and before the later intermediate-partition seeks and
offset commit. The mismatch exception is `IllegalArgumentException` with the following diagnostic format
(set element order is unspecified):

```text
Reset plan must contain offsets for exactly the current input partitions. Missing partitions: [...]; unexpected partitions: [...]
```

The command reports failure through its existing error path. Rejection prevents a partial offset reset; the
existing reset-tool `--force` may already have removed active group members before plan validation. A valid
plan keeps the existing offset-range validation/clamping and dry-run behavior. Existing
no-input/no-current-partition paths still skip input resetting and need not read or validate a CSV.

#### kafka-reassign-partitions

The changes apply to `kafka-reassign-partitions.sh --verify` and its Windows `.bat` wrapper. Existing
options and reassignment JSON fields are retained. When a plan references a removed partition, verification
matches actual partition IDs from the topic description, rather than treating the ID as a list index.

An absent ID has an empty current replica set and no active reassignment; its verification state is
terminal, but it is reported as a replica-set mismatch rather than a successful match. For example:

```text
There is no active reassignment of partition orders-9, but replica set is  rather than 1,2,3.
```

A deleted whole topic follows the same missing-partition result. Verification continues for the rest of the
plan. Existing throttle cleanup remains eligible when no partition reassignments or replica moves remain and
`--preserve-throttles` is absent. An absent ID is not recreated or reassigned by verification.

### Protocol

The API keys, metadata record type IDs and metadata version in this document are those of the reference
implementation. The final values are the next free ones at the time the change is merged.

| API | Key | Request versions | Response versions | Flexible versions | Change |
|-----|----:|------------------|-------------------|-------------------|--------|
| DeletePartitions | 94 | New `0` | New `0` | `0+` | New forwarded topic mutation. |
| Metadata | 3 | `0-13` → `0-14` | `0-13` → `0-14` | `9+` | Partition response adds IsDraining in v14; no new request fields. |
| DescribeTopicPartitions | 75 | `0` → `0-1` | `0` → `0-1` | `0+` | Partition response adds the drain state, write fence time and earliest removal deadline in v1; no new request fields. |
| ConfirmPartitionDrain | 95 | New `0` | New `0` | `0+` | New broker-to-controller RPC on the controller listener; the leader confirms that draining partitions are safe to remove and reports the log end offset of sealed ones. |

#### DeletePartitions (API Key 95)

The API is registered as `ApiKeys.DELETE_PARTITIONS`, with `clusterAction=false` and `forwardable=true`. It
accepts requests on broker and controller listeners; brokers forward them to the active controller.
ApiVersions discovery advertises the supported RPC version, while effective use is independently gated by
the cluster metadata version.

`Topics.Name` is the keyed request entry. Duplicate topic names produce one `INVALID_REQUEST` result for
that name before authorization/mutation; other names may still proceed. Results are per topic, with
independent success or failure, and `Results.Name` is not a keyed response collection field. A topic error
must not leave a partial set of its drain records, while other accepted topics remain valid.

`Count` is the requested number of active partitions. The controller compares it with the topic's active
count and its retained count, which includes draining IDs:

| `Count` | Result |
|---------|--------|
| `0 < Count < activeCount` | Accepted. The active partitions with an ID of `Count` or higher start draining. |
| `Count = activeCount < retainedCount` | Succeeds without any change. The request names the target that the drain in progress already has. |
| `activeCount < Count < retainedCount` | `INVALID_PARTITIONS`. The request would reopen draining partitions, which CreatePartitions does. |
| `Count <= 0` or `Count >= retainedCount` | `INVALID_PARTITIONS`, the error that CreatePartitions returns for a count that is not an increase. |

A topic that is already draining can therefore be reduced further. The partitions that are added to the
drain get their own write fence time and deadline, computed from the topic's configuration when the request
that adds them is accepted. The partitions that are already draining are not changed, and no record is
written for them. Removal still proceeds from the highest retained ID down, each partition under its own
conditions, so the partitions of one topic can be at different steps of the drain.

The second row makes a repeated request idempotent. A request that is sent again after a lost response finds
its own target in place and succeeds, without writing a record and without a charge against the mutation
quota. Once the drain has completed, the same request is an error again (`INVALID_PARTITIONS`), because the
topic then has no partition at or above `Count`.

Reopening is left to CreatePartitions because it is authorized differently: it requires `ALTER`, while
DeletePartitions requires `DELETE`.

A request for one of the following topics returns `INVALID_TOPIC_EXCEPTION`, as a Produce request for an
internal topic does. Kafka locates state in each of them by hashing a key modulo the topic's partition
count, so removing partitions would make existing state unreachable:

| Topic | Keyed by |
|-------|----------|
| `__consumer_offsets` | Group ID |
| `__transaction_state` | Transactional ID |
| `__share_group_state` | Share group, topic and partition |
| `__remote_log_metadata` | User topic partition |

The check covers every topic that Kafka treats as internal, together with `__remote_log_metadata`. An
internal topic that is added to Kafka later, such as `__mirror_state`, is therefore protected without a
change to this rule.

`TimeoutMs` bounds request acceptance, separately from the topic's write grace period and drain interval.
`ValidateOnly` defaults to false and validates without persisting records; it still evaluates mutation
quota. Success confirms acceptance/validation, never completed removal or storage reclamation. Client
throttling applies to v0 responses using `ThrottleTimeMs`. `AllowCompacted` defaults to false; a topic whose
effective `cleanup.policy` contains `compact` is rejected with `INVALID_REQUEST` unless it is true, as
specified under Log Compaction.

##### DeletePartitionsRequest (v0)

```json
{
  "apiKey": 95,
  "type": "request",
  "listeners": [
    "broker",
    "controller"
  ],
  "name": "DeletePartitionsRequest",
  "validVersions": "0",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "Topics",
      "type": "[]DeletePartitionsTopic",
      "versions": "0+",
      "about": "Each topic from which we want to delete partitions.",
      "fields": [
        {
          "name": "Name",
          "type": "string",
          "versions": "0+",
          "mapKey": true,
          "entityType": "topicName",
          "about": "The topic name."
        },
        {
          "name": "Count",
          "type": "int32",
          "versions": "0+",
          "about": "The number of active partitions that the topic keeps. Retained partition IDs greater than or equal to Count are deleted."
        },
        {
          "name": "AllowCompacted",
          "type": "bool",
          "versions": "0+",
          "default": "false",
          "about": "If true, allow deleting partitions of a topic whose cleanup.policy contains compact. The latest value of every key stored in the removed partitions is lost."
        }
      ]
    },
    {
      "name": "TimeoutMs",
      "type": "int32",
      "versions": "0+",
      "about": "The time in ms to wait for controller acceptance, separately from the write grace period and the drain interval."
    },
    {
      "name": "ValidateOnly",
      "type": "bool",
      "versions": "0+",
      "about": "If true, then validate the request, but don't actually delete any partitions."
    }
  ]
}
```

##### DeletePartitionsResponse (v0)

```json
{
  "apiKey": 95,
  "type": "response",
  "name": "DeletePartitionsResponse",
  "validVersions": "0",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "ThrottleTimeMs",
      "type": "int32",
      "versions": "0+",
      "about": "The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."
    },
    {
      "name": "Results",
      "type": "[]DeletePartitionsTopicResult",
      "versions": "0+",
      "about": "The partition deletion results for each topic.",
      "fields": [
        {
          "name": "Name",
          "type": "string",
          "versions": "0+",
          "entityType": "topicName",
          "about": "The topic name."
        },
        {
          "name": "ErrorCode",
          "type": "int16",
          "versions": "0+",
          "about": "The result error, or zero if there was no error."
        },
        {
          "name": "ErrorMessage",
          "type": "string",
          "versions": "0+",
          "nullableVersions": "0+",
          "default": "null",
          "about": "The result message, or null if there was no error."
        }
      ]
    }
  ]
}
```

#### ConfirmPartitionDrain (API Key 96)

A new RPC that a broker sends to the active controller on the controller listener. It requires
`CLUSTER_ACTION` on the cluster resource, like the other broker-to-controller RPCs. BrokerHeartbeat is
unchanged.

**Request:**

```json
{
  "apiKey": 96,
  "type": "request",
  "listeners": [
    "controller"
  ],
  "name": "ConfirmPartitionDrainRequest",
  "validVersions": "0",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "BrokerId",
      "type": "int32",
      "versions": "0+",
      "entityType": "brokerId",
      "about": "The ID of the requesting broker."
    },
    {
      "name": "BrokerEpoch",
      "type": "int64",
      "versions": "0+",
      "default": "-1",
      "about": "The epoch of the requesting broker."
    },
    {
      "name": "Topics",
      "type": "[]TopicData",
      "versions": "0+",
      "about": "The topics with draining partitions that are safe to remove.",
      "fields": [
        {
          "name": "TopicId",
          "type": "uuid",
          "versions": "0+",
          "about": "The topic ID."
        },
        {
          "name": "Partitions",
          "type": "[]PartitionData",
          "versions": "0+",
          "about": "The draining partitions led by this broker that are safe to remove.",
          "fields": [
            {
              "name": "PartitionIndex",
              "type": "int32",
              "versions": "0+",
              "about": "The partition index."
            },
            {
              "name": "LeaderEpoch",
              "type": "int32",
              "versions": "0+",
              "about": "The leader epoch at which the leader evaluated the partition."
            },
            {
              "name": "PartitionEpoch",
              "type": "int32",
              "versions": "0+",
              "about": "The partition epoch at which the leader evaluated the partition."
            },
            {
              "name": "MetadataOffset",
              "type": "int64",
              "versions": "0+",
              "about": "The metadata offset that the leader had applied when it evaluated the partition."
            },
            {
              "name": "LogEndOffset",
              "type": "int64",
              "versions": "0+",
              "default": "-1",
              "about": "The log end offset of a sealed partition, or -1 when the request confirms that an unsealed partition is safe to remove."
            }
          ]
        }
      ]
    }
  ]
}
```

**Response:**

```json
{
  "apiKey": 96,
  "type": "response",
  "name": "ConfirmPartitionDrainResponse",
  "validVersions": "0",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "ThrottleTimeMs",
      "type": "int32",
      "versions": "0+",
      "about": "The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."
    },
    {
      "name": "ErrorCode",
      "type": "int16",
      "versions": "0+",
      "about": "The top level response error code."
    },
    {
      "name": "Topics",
      "type": "[]TopicData",
      "versions": "0+",
      "about": "The responses for each topic.",
      "fields": [
        {
          "name": "TopicId",
          "type": "uuid",
          "versions": "0+",
          "about": "The topic ID."
        },
        {
          "name": "Partitions",
          "type": "[]PartitionData",
          "versions": "0+",
          "about": "The responses for each partition.",
          "fields": [
            {
              "name": "PartitionIndex",
              "type": "int32",
              "versions": "0+",
              "about": "The partition index."
            },
            {
              "name": "ErrorCode",
              "type": "int16",
              "versions": "0+",
              "about": "The partition level error code."
            }
          ]
        }
      ]
    }
  ]
}
```

A request lists partitions of two kinds, distinguished by `LogEndOffset`.

With `LogEndOffset = -1` the leader confirms that a fenced, unsealed partition is safe to remove. A leader
evaluates a partition as safe when all of these hold:

- The topic UUID and leadership match; the drain write fence is installed and leader/partition epochs match
  the fully applied metadata registration.
- The local leader log is available and no ISR update is in flight.
- There is no first unstable offset, including unresolved transactions or an unreplicated completion marker,
  and the high watermark equals the log end offset.

With a non-negative `LogEndOffset` the leader of a sealed partition reports the offset at which its log
ends. It does so only after applying the record that sealed the partition, so that no append can follow the
report, and only when its high watermark equals its log end offset, so that the reported offset is the one
up to which consumers could read.

The controller rejects the whole request with `STALE_BROKER_EPOCH` when the broker epoch is not current. It
answers each partition separately:

| Error | Condition |
|-------|-----------|
| `NONE` | The confirmation or the final offset is recorded, or was already recorded. Repeating a request writes no further record. |
| `UNKNOWN_TOPIC_ID`, `UNKNOWN_TOPIC_OR_PARTITION` | The topic or partition does not exist, for example because it has already been removed. |
| `NOT_CONTROLLER` | The leader or partition epoch in the request is newer than the controller's. |
| `FENCED_LEADER_EPOCH` | The leader epoch in the request is older than the current one. |
| `INVALID_UPDATE_VERSION` | The partition epoch in the request is older than the current one, or `MetadataOffset` precedes the record that the request depends on: the record that fenced the writes of the current drain for a confirmation, or the record that sealed the partition for a final offset. |
| `INVALID_REQUEST` | The requesting broker is not the partition's leader; the partition is not draining; a confirmation is sent for a partition whose writes are not fenced yet; or a final offset is sent for a partition that is not sealed. |

These reuse existing error codes. The broker does not act on an individual error: its next periodic
evaluation uses newer metadata and sends the request again if it is still needed. A recorded confirmation
and a seal are visible in describe responses as `DrainState`.

#### MetadataResponse (v13 → v14)

New field under `MetadataResponsePartition`:

```json
{
  "name": "IsDraining",
  "type": "bool",
  "versions": "14+",
  "default": "false",
  "ignorable": true,
  "about": "True if this partition is draining and eligible for removal after its deadline and transaction safety checks. Draining partitions stop accepting produce requests when their write grace period ends."
}
```

Backward compatibility:

| MetadataResponse version | Draining partition handling |
|:---:|---|
| v0–v13 | All retained partitions are included without drain flags, preserving legacy consumer discovery and reads. Producers need an updated client for automatic rerouting during draining. |
| v14 | All retained partitions are included with `IsDraining=true` on draining IDs. Drain-aware producers exclude them from routing; consumers retain them for reads. |

`MetadataRequest` validVersions bumped from `"0-13"` to `"0-14"`. No new request fields.

#### DescribeTopicPartitionsResponse (v0 → v1)

New fields under `DescribeTopicPartitionsResponsePartition`:

```json
[
  {
    "name": "DrainState",
    "type": "int8",
    "versions": "1+",
    "default": "0",
    "ignorable": true,
    "about": "The step of the drain that this partition has reached: 0 not draining, 1 write grace period, 2 writes fenced, 3 confirmed by the leader, 4 sealed, 5 ready for removal."
  },
  {
    "name": "DrainWriteFenceMs",
    "type": "int64",
    "versions": "1+",
    "default": "-1",
    "ignorable": true,
    "about": "The time in ms from which the partition rejects produce requests, or -1 if not draining. Before the controller records the fence this is the planned time."
  },
  {
    "name": "DrainDeadlineMs",
    "type": "int64",
    "versions": "1+",
    "default": "-1",
    "ignorable": true,
    "about": "The earliest removal timestamp in ms, or -1 if not draining. Transaction safety may delay removal."
  }
]
```

The broker that answers derives `DrainState` from the drain state in its metadata image:

| Value | Name | Meaning | When it persists after `DrainDeadlineMs` |
|:-----:|------|---------|-------------------------------------------|
| 0 | `NOT_DRAINING` | The partition is active. | |
| 1 | `WRITE_GRACE` | Draining; data writes are still accepted. | Does not occur; the grace period ends before the deadline. |
| 2 | `WRITES_FENCED` | Data writes are rejected. The leader has not confirmed transaction safety at the current partition epoch. | The leader cannot confirm: the partition has no leader, a transaction is open, or the log is not fully replicated. The leader's log names the reason. |
| 3 | `CONFIRMED` | Data writes are rejected and the leader has confirmed transaction safety. | The partition waits for a higher partition ID of its topic that is not eligible, or for the controller's next periodic check. |
| 4 | `SEALED` | Nothing more is appended: data writes are rejected and transaction markers are acknowledged without being written. The leader has not reported the final offset. | The partition has no leader to report its final offset, or the leader's high watermark has not reached its log end. |
| 5 | `READY_FOR_REMOVAL` | Sealed, and the final offset is recorded. | The partition waits for the removal of a higher partition ID of its topic. |

`DescribeTopicPartitionsRequest` validVersions bumped from `"0"` to `"0-1"`. No new request fields.

#### Existing RPC Semantics

The following schemas and API versions are unchanged. Their behavior on draining or removed partitions is
part of this proposal's interface contract.

##### CreatePartitions

CreatePartitions uses an absolute **active** target. With five retained IDs and IDs 3 and 4 draining, target
four cancels ID 3's drain, preserving its log, offsets, producer state, and replica assignment. Target five
reopens both. The controller writes cancellation records with `DeadlineMs=-1`, which also lift the write
fence and the seal.

Explicit assignments cover only `max(0, target - retainedCount)` physically new partitions, in ID order. The
request may have an empty assignment list when it only reopens retained partitions. A request with an empty,
non-null assignment list is therefore a reopen-only request: if any ID up to the target has already been
removed, the list does not have the required length and the topic fails with `INVALID_REPLICA_ASSIGNMENT`,
without reopening or creating anything. Targets that do not increase the active count return
`INVALID_PARTITIONS`. Controller mutation quota is charged by `target - activeCount`, including reopened
partitions. Expanding across an individual tail ID that has been permanently removed creates that ID again,
empty, with leader epochs and offsets that continue after the removed data; this RPC cannot restore deleted
data.

##### Data, Coordination, and Lifecycle RPCs

| RPC surface | During draining | After committed removal / interaction |
|-------------|-----------------|---------------------------------------|
| Produce | Accept data normally during the write grace period. Once writes are fenced, reject new application data with `NOT_LEADER_OR_FOLLOWER`; already-appended data keeps its normal acknowledgement path. | Existing unknown-partition error paths apply. Updated routing affects newly selected partitions; assigned batches and explicit IDs retain their selected partition and may fail. |
| Fetch, ListOffsets | Retained draining partitions remain discoverable and readable under existing isolation and retention rules; follower replication continues. | Brokers stop serving removed replicas through the existing unknown-partition paths, including incremental fetch sessions. |
| WriteTxnMarkers | Coordinator transaction markers bypass the write fence and retain `acks=all` and normal minimum-ISR requirements. A sealed partition answers them with success without writing them. | A removed ID returns the existing unknown-partition error; transaction-coordinator metadata retries converge. |
| OffsetCommit, TxnOffsetCommit, OffsetFetch, OffsetDelete | Existing semantics continue for retained draining IDs. | Committed and pending transactional offsets other than the final offset are removed when durable cleanup tombstones replay; offsets equal to the final offset are kept. For an ID that the coordinator's metadata lists as removed, a commit at or below the final offset is accepted, a commit above it returns `UNKNOWN_TOPIC_OR_PARTITION`, and `OffsetDelete` removes the stored offsets. An ID that was never allocated returns `UNKNOWN_TOPIC_OR_PARTITION` as before. Commits for an ID that has been created again are accepted under the existing rules. No new cleanup-completion field or instantaneous disappearance is promised. |
| AlterPartitionReassignments | Draining IDs can be reassigned, and their reassignments cancelled, under the existing rules. DeletePartitions likewise accepts a tail whose partitions are being reassigned. Each change of the partition epoch discards the leader's drain confirmation, which the current leader then renews. | Removal ends any reassignment of the removed ID, as whole-topic deletion does; the ID no longer appears in ListPartitionReassignments. Removed IDs use the existing unknown-partition error. Retained active partitions remain eligible for normal reassignment. |
| JoinGroup, SyncGroup, ConsumerGroupHeartbeat | Assignment includes retained draining partitions. Classic client assignors and server assignors must reconcile the current retained set. | Removed ownership is revoked and no longer appears in new target assignments. Existing revoke/acknowledgement sequencing remains; older classic Sticky/CooperativeSticky clients need the compatibility upgrade. |
| ShareGroupHeartbeat | Retained draining IDs remain assignable; initialization and assignment state use current topic identity. | Durable initialization cleanup and assignment reconciliation remove deleted IDs, fence late callbacks, and avoid repeated rebalances after convergence. |
| ShareFetch, ShareAcknowledge, share-state RPCs | Existing schemas, reads, acknowledgement rules, and error codes remain. | Delivery-state cleanup is durable and replay ordered; removed unacknowledged deliveries are abandoned. No new deletion status field or dedicated share error is added. |
| StreamsGroupHeartbeat | Existing task assignment follows retained source inputs; changelogs may have surplus partitions, while repartition/join counts stay constrained. | Removed source tasks are revoked through existing reconciliation. Previously assigned ownership may still be reported while revocation is pending. |
| DeleteTopics | Existing whole-topic deletion supersedes every drain, discarding its whole drain state. | Uses RemoveTopicRecord and the existing topic deletion contract, rather than individual partition completion accounting. |
| ElectLeaders | Leader election remains allowed for retained draining partitions. | Removal leaves no replica eligible for election; existing absent-partition behavior applies. |

#### Error Codes

| Code | Name | Retriable | Returned By | Condition |
|:----:|------|:---------:|-------------|-----------|
| 3 | `UNKNOWN_TOPIC_OR_PARTITION` | Yes | `DeletePartitions`, `Produce`, `Fetch`, `OffsetCommit`, `TxnOffsetCommit` | Topic does not exist, or partition removed. `OffsetCommit` and `TxnOffsetCommit` return it for a removed partition only when the offset is above the partition's final offset |
| 6 | `NOT_LEADER_OR_FOLLOWER` | Yes | `Produce` | Produce request targets a draining partition whose writes are fenced |
| 17 | `INVALID_TOPIC_EXCEPTION` | No | `DeletePartitions` | Topic is an internal topic, such as `__consumer_offsets`, `__transaction_state` or `__share_group_state`, or is `__remote_log_metadata` |
| 29 | `TOPIC_AUTHORIZATION_FAILED` | No | `DeletePartitions` | Caller lacks DELETE permission on topic |
| 35 | `UNSUPPORTED_VERSION` | No | `DeletePartitions` | MetadataVersion < IBP_4_5_IV2 |
| 37 | `INVALID_PARTITIONS` | No | `CreatePartitions` | Target does not increase the active count |
| 37 | `INVALID_PARTITIONS` | No | `DeletePartitions` | `Count <= 0`, `Count >= retainedCount`, or `Count` between the active and the retained count; the retained count includes draining IDs |
| 42 | `INVALID_REQUEST` | No | `DeletePartitions` | The request repeats a topic name, or the topic's `cleanup.policy` contains `compact` and the request does not set `AllowCompacted` |
| 73 | `TOPIC_DELETION_DISABLED` | No | `DeletePartitions` | `delete.topic.enable` is `false` |
| 89 | `THROTTLING_QUOTA_EXCEEDED` | Yes | `DeletePartitions` | Controller mutation quota exhausted |


This proposal adds no error code and no exception class; every case above uses an existing one. Standard
Kafka transport, timeout, controller-leadership, and authorization errors retain their existing handling;
the table lists the operation-specific cases rather than redefining every common RPC failure.

#### Authorization and Mutation Quotas

DeletePartitions requires the existing `DELETE` ACL operation on each topic, the same operation that
`DeleteTopics` and `DeleteRecords` require. This includes validate-only requests. `ALTER` is neither
required nor sufficient: a principal that was granted `ALTER` in order to add partitions does not gain the
ability to delete data. Unauthorized topics return `TOPIC_AUTHORIZATION_FAILED`; authorized topics in the
same request may proceed. The protected internal topics return `INVALID_TOPIC_EXCEPTION` even for an
otherwise authorized caller. No ACL resource or operation type is added.

| Operation | Topic ACL | Effect on data |
|-----------|-----------|----------------|
| `DeletePartitions`, including `ValidateOnly` | `DELETE` | Removes the targeted partitions and their data |
| `CreatePartitions` reopening a draining partition | `ALTER` (unchanged) | None; the partition keeps its log and offsets |
| `CreatePartitions` creating a removed ID again | `ALTER` (unchanged) | None; the partition is empty, like any added partition |

A principal with `DELETE` but not `ALTER` can therefore start a drain but cannot reopen it, in the same way
that deleting a topic and creating it again need different permissions.

When `delete.topic.enable` is `false` on the controller, every topic in a DeletePartitions request,
including a validate-only request, fails with `TOPIC_DELETION_DISABLED`, and no drain is recorded. The
switch is evaluated when the request is accepted: it does not stop the removal of partitions that are
already draining, and it does not affect reopening with CreatePartitions.

The existing `controller_mutation_rate` quota charges the number of partitions that the request adds to the
drain. Strict enforcement starts at DeletePartitions v0: exhausted quota returns `THROTTLING_QUOTA_EXCEEDED`
with `ThrottleTimeMs`, rather than admitting the mutation permissively. Validate-only requests perform the
same quota evaluation before their generated records are discarded. Admin retries and the CLI's opt-out are
specified in their respective interface sections. Quota settings continue to use the existing
AlterClientQuotas and DescribeClientQuotas interfaces; no new quota key is introduced.

### Cluster Metadata Records

| Record | Type ID | Valid versions | Flexible versions | Format change |
|--------|--------:|----------------|-------------------|---------------|
| TopicRecord | 2 | `0` → `0-1` | `0+` | Version 1 adds the list of removed partitions as tag 0. |
| PartitionRecord | 3 | `0-2` → `0-3` | `0+` | Version 3 adds the start leader epoch as tag 3 and the start offset as tag 4. |
| PartitionDrainingRecord | 31 | New `0` | `0+` | Persist the drain of one partition: deadline or cancellation, write fence, leader confirmation, seal and final offset. |
| RemovePartitionRecord | 32 | New `0` | `0+` | Permanently remove one partition and record its final offset. |

The controller writes `TopicRecord` version 1 and `PartitionRecord` version 3 when the metadata version
supports partition deletion, and the earlier versions otherwise, as it already selects the `PartitionRecord`
version for directory assignment and eligible leader replicas. The fields added in those versions are
tagged, so a record that holds only the defaults is no larger than before.

#### TopicRecord

Version 1 adds one tagged field. `RemovedPartitions` holds, for each ID that was removed from the topic and
has not been created again, the offset and the leader epoch at which the partition ended. Replay adds an
entry for every `RemovePartitionRecord` and drops it when a `PartitionRecord` creates the ID again.
Snapshots write the entries explicitly, because the removed partitions are no longer present. The field is
empty for a topic from which no partition has been removed.

```json
{
  "apiKey": 2,
  "type": "metadata",
  "name": "TopicRecord",
  // Version 1 adds RemovedPartitions.
  "validVersions": "0-1",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "Name",
      "type": "string",
      "versions": "0+",
      "entityType": "topicName",
      "about": "The topic name."
    },
    {
      "name": "TopicId",
      "type": "uuid",
      "versions": "0+",
      "about": "The unique ID of this topic."
    },
    {
      "name": "RemovedPartitions",
      "type": "[]RemovedPartition",
      "versions": "1+",
      "taggedVersions": "1+",
      "tag": 0,
      "about": "The partition IDs that were removed from this topic and have not been created again. Empty by default.",
      "fields": [
        {
          "name": "PartitionId",
          "type": "int32",
          "versions": "1+",
          "about": "The removed partition ID."
        },
        {
          "name": "FinalOffset",
          "type": "int64",
          "versions": "1+",
          "about": "The log end offset of the partition when it was removed. The ID starts at this offset when it is created again."
        },
        {
          "name": "FinalLeaderEpoch",
          "type": "int32",
          "versions": "1+",
          "about": "The leader epoch of the partition when it was removed. The ID starts at the next leader epoch when it is created again."
        }
      ]
    }
  ]
}
```

#### PartitionRecord

Version 3 adds two tagged fields. Both default to 0 and are non-zero only for a partition ID that was
created again after removal. `StartLeaderEpoch` (int32, tag 3) is the first leader epoch of the partition
since it was created again. `StartOffset` (int64, tag 4) is its first offset: a replica that creates an
empty log for the partition starts the log there. `PartitionChangeRecord` changes neither.

```json
[
  {
    "name": "StartLeaderEpoch",
    "type": "int32",
    "versions": "3+",
    "taggedVersions": "3+",
    "tag": 3,
    "default": "0",
    "about": "The first leader epoch of this partition since its ID was last created. It is non-zero only when the partition ID was created again after removal; a replica log whose latest leader epoch is lower holds removed data."
  },
  {
    "name": "StartOffset",
    "type": "int64",
    "versions": "3+",
    "taggedVersions": "3+",
    "tag": 4,
    "default": "0",
    "about": "The first offset of this partition since its ID was last created. It is non-zero only when the partition ID was created again after removal, and is then the final offset of the removed partition that had this ID."
  }
]
```

#### PartitionDrainingRecord (Record ID 31)

Holds the complete drain state of one partition. The controller writes it when `DeletePartitionsRequest` is
accepted and again each time the drain advances: when it fences the partition's writes, records a leader
confirmation, seals the partition, or records the final offset. Each record replaces the previous one and
therefore repeats the fields that did not change. `DeadlineMs=-1` cancels the drain when `CreatePartitions`
reopens the partition before removal; the cancellation is replayed and snapshotted as active state.

```json
{
  "apiKey": 31,
  "type": "metadata",
  "name": "PartitionDrainingRecord",
  "validVersions": "0",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "TopicId",
      "type": "uuid",
      "versions": "0+",
      "about": "The unique ID of the topic whose partitions are being drained."
    },
    {
      "name": "PartitionId",
      "type": "int32",
      "versions": "0+",
      "about": "The partition entering or leaving the draining state."
    },
    {
      "name": "DeadlineMs",
      "type": "int64",
      "versions": "0+",
      "about": "Earliest removal time in epoch milliseconds; -1 cancels draining."
    },
    {
      "name": "WriteFenceMs",
      "type": "int64",
      "versions": "0+",
      "about": "The time in epoch milliseconds from which writes are fenced: the planned time while WritesFenced is false, the time the fence was recorded once it is true. -1 when DeadlineMs is -1."
    },
    {
      "name": "WritesFenced",
      "type": "bool",
      "versions": "0+",
      "about": "Whether brokers reject data writes to the partition. False during the write grace period."
    },
    {
      "name": "ConfirmedPartitionEpoch",
      "type": "int32",
      "versions": "0+",
      "default": "-1",
      "about": "The partition epoch at which the leader confirmed that removal is safe, or -1 if the current drain has no confirmation."
    },
    {
      "name": "Sealed",
      "type": "bool",
      "versions": "0+",
      "about": "Whether brokers append nothing more to the partition: data writes are rejected and transaction markers are acknowledged without being written."
    },
    {
      "name": "FinalOffset",
      "type": "int64",
      "versions": "0+",
      "default": "-1",
      "about": "The log end offset reported by the leader of the sealed partition, or -1 if it has not been reported."
    }
  ]
}
```

#### RemovePartitionRecord (Record ID 32)

Written by the controller for a sealed partition whose final offset is recorded, once every higher retained
ID of the topic has been removed. It permanently removes the partition from all metadata images. Replay adds
an entry for the partition ID to the topic's `RemovedPartitions`, holding `FinalOffset` and the leader epoch
that the partition registration had when it was removed.

```json
{
  "apiKey": 32,
  "type": "metadata",
  "name": "RemovePartitionRecord",
  "validVersions": "0",
  "flexibleVersions": "0+",
  "fields": [
    {
      "name": "TopicId",
      "type": "uuid",
      "versions": "0+",
      "about": "The unique ID of the topic."
    },
    {
      "name": "PartitionId",
      "type": "int32",
      "versions": "0+",
      "about": "The partition ID to permanently remove. After replay, this partition no longer exists in any metadata image."
    },
    {
      "name": "FinalOffset",
      "type": "int64",
      "versions": "0+",
      "about": "The log end offset of the removed partition. The partition ID starts at this offset when it is created again."
    }
  ]
}
```

### Coordinator Records

`ShareGroupStatePartitionMetadataValue` is the record of `__consumer_offsets` in which the group coordinator
keeps the share-group initialization state of each topic. Its `TopicPartitionsInfo` structure gains one
tagged field. `PartitionStartLeaderEpochs` holds, for each entry of `Partitions` and in the same order, the
`StartLeaderEpoch` that the partition had when its share state was initialized. An empty array, the default,
stands for 0 for every partition, which is the value of a partition that has never been created again. The
version of the record does not change; a coordinator that does not know the field ignores it and behaves as
before.

```json
{
  "name": "PartitionStartLeaderEpochs",
  "type": "[]int32",
  "versions": "0+",
  "taggedVersions": "0+",
  "tag": 0,
  "about": "The start leader epoch that each entry of Partitions had when its share-group state was initialized, in the same order. Empty if every start leader epoch is 0."
}
```

### Admin Client

The supported Java interfaces below are in the existing public client packages. Class excerpts list public
API signatures with method bodies omitted. The Admin API takes, for each topic, the number of active
partitions to keep; the DeletePartitions RPC section defines its validation.

#### Admin Deletion Methods

The one-argument overload is a default convenience method; the two-argument overload is abstract:

```java
default DeletePartitionsResult deletePartitions(Map<String, PartitionsToDelete> partitionsToDelete);
DeletePartitionsResult deletePartitions(Map<String, PartitionsToDelete> partitionsToDelete,
                                       DeletePartitionsOptions options);
```

#### PartitionsToDelete

```java
package org.apache.kafka.clients.admin;

public class PartitionsToDelete {
    public static PartitionsToDelete decreaseTo(int totalCount);
    public PartitionsToDelete allowCompacted(boolean allowCompacted);
    public int totalCount();
    public boolean allowCompacted();
}
```

`decreaseTo(totalCount)` names the number of active partitions that the topic keeps, mirroring
`NewPartitions.increaseTo(totalCount)`: the partitions with an ID of `totalCount` or higher are deleted. It
is not the number of partitions to delete. A plain integer would not say which of the two is meant, in an
operation that deletes data.

`allowCompacted(true)` sets the topic's `AllowCompacted` request field. It defaults to false, and without it
the future of a compacted topic fails with `InvalidRequestException`.

#### DeletePartitionsOptions

```java
package org.apache.kafka.clients.admin;

public class DeletePartitionsOptions extends AbstractOptions<DeletePartitionsOptions> {
    public DeletePartitionsOptions();
    public boolean validateOnly();
    public DeletePartitionsOptions validateOnly(boolean validateOnly);
    public DeletePartitionsOptions retryOnQuotaViolation(boolean retryOnQuotaViolation);
    public boolean shouldRetryOnQuotaViolation();
}
```

The existing timeout API is inherited from `AbstractOptions<DeletePartitionsOptions>`, with these effective
signatures; the subclass does not declare new timeout overrides:

```java
public DeletePartitionsOptions timeoutMs(Integer timeoutMs);
public Integer timeoutMs();
```

The inherited timeout defaults to `null`, selecting the Admin default API timeout. `DeletePartitionsOptions`
provides the following options in addition to that timeout:

| Setter | Getter | Default | Behavior |
|--------|--------|---------|----------|
| `validateOnly(boolean)` | `validateOnly()` | `false` | Validate without persisting drain records |
| `retryOnQuotaViolation(boolean)` | `shouldRetryOnQuotaViolation()` | `true` | Retry throttled topics until the original operation deadline |

For example, validating the reduction of a ten-partition topic to seven and then submitting it:

```java
Map<String, PartitionsToDelete> request = Map.of("orders", PartitionsToDelete.decreaseTo(7));
admin.deletePartitions(request, new DeletePartitionsOptions().validateOnly(true)).all().get();
admin.deletePartitions(request).all().get();
```

Null and empty topic names fail their individual futures with `InvalidTopicException` before serialization;
valid topics in the same call are still submitted. Quota retries include only throttled topics, preserve the
request and the options captured at invocation, and keep the original absolute operation deadline.
Successful and permanently failed topics are not resubmitted. When quota retries are disabled, the future
fails with `ThrottlingQuotaExceededException` carrying the server's throttle duration. If the deadline
expires during quota retries, the exception retains the remaining throttle duration.

#### DeletePartitionsResult

```java
package org.apache.kafka.clients.admin;

public class DeletePartitionsResult {
    public Map<String, KafkaFuture<Void>> values();
    public KafkaFuture<Void> all();
}
```

The result constructor is package-private; callers obtain the result through Admin. `values()` exposes
individual topic futures. `all()` succeeds only if every topic succeeds, so a call can succeed for some
topics and fail for others.

The result's `values()` and `all()` futures complete when the controller accepts the drain and commits its
metadata records, or completes validation for `validateOnly(true)`. They do not wait for the write grace
period, the deadline, transaction completion, removal, or storage cleanup. A drain can remain pending
indefinitely when the controller cannot obtain a confirmation or a final offset from the partition's leader.

#### Admin Implementations and ForwardingAdmin

`KafkaAdminClient` implements the two-argument method, and `ForwardingAdmin` adds the same public override:

```java
public DeletePartitionsResult deletePartitions(
    Map<String, PartitionsToDelete> partitionsToDelete,
    DeletePartitionsOptions options);
```

`ForwardingAdmin` delegates the call to its underlying Admin. Its inherited one-argument convenience method
reaches that override. `AdminClient` inherits the new Admin surface; applications continue to use Admin as
their primary interface. Custom Admin implementor compatibility is described in the migration plan.

#### Partition Descriptions

`TopicPartitionInfo` adds the following constructor and accessors:

```java
public TopicPartitionInfo(int partition, Node leader,
                          List<Node> replicas, List<Node> isr,
                          List<Node> elr, List<Node> lastKnownElr,
                          PartitionDrainState drainState, long drainWriteFenceMs, long drainDeadlineMs);
public boolean isDraining();
public PartitionDrainState drainState();
public OptionalLong drainWriteFenceMs();
public OptionalLong drainDeadlineMs();
```

`PartitionDrainState` is a new enum:

```java
package org.apache.kafka.common;

public enum PartitionDrainState {
    NOT_DRAINING,
    WRITE_GRACE,
    WRITES_FENCED,
    CONFIRMED,
        SEALED,
    READY_FOR_REMOVAL,

    UNKNOWN
}
```

The first six values correspond to `DrainState` in DescribeTopicPartitions. `UNKNOWN` means that the
partition is draining but its step is not available, because the description came from the Metadata API or
the broker reported a value that this client does not know. `isDraining()` is true for every value except
`NOT_DRAINING`.

The existing four- and six-argument constructors remain available and default to `NOT_DRAINING` with unknown
times. The four-argument constructor continues to represent unavailable ELR information as null. The six-
and nine-argument constructors also tolerate null ELR lists, preserving unavailable information. A negative
constructor fence time or deadline denotes unavailable information; the protocol sentinel is `-1`. Equality
and hash codes include the drain state, fence time and deadline, and string output includes them for a
draining partition.

`Admin.describeTopics()` preserves the drain state, the write fence time and the earliest removal timestamp
from DescribeTopicPartitions v1 responses, including across pages. Descriptions by topic ID and the Metadata
API fallback report `UNKNOWN` for a partition that the negotiated Metadata version marks as draining, and
`OptionalLong.empty()` for the fence time and the deadline, because Metadata has none of these fields.
Protocol versions without any drain field report `NOT_DRAINING` and unknown times. An empty deadline does
not imply that a draining partition is ready for removal; even a known deadline is only the earliest removal
time.

#### Reopening With CreatePartitions

The existing signatures are retained with active-target semantics:

```java
// Admin
default CreatePartitionsResult createPartitions(Map<String, NewPartitions> newPartitions);
CreatePartitionsResult createPartitions(Map<String, NewPartitions> newPartitions,
                                        CreatePartitionsOptions options);

// NewPartitions
public static NewPartitions increaseTo(int totalCount);
public static NewPartitions increaseTo(int totalCount, List<List<Integer>> newAssignments);
public int totalCount();
public List<List<Integer>> assignments();
```

`totalCount()` reports the target active count, which may be smaller than the retained count while other
partitions drain. `assignments()` contains assignments only for physically new partitions, or `null` for
automatic assignment; reopening never changes existing retained assignments.

`NewPartitions.increaseTo(totalCount)` specifies the target number of active partitions. With five retained
partitions and IDs 3 and 4 draining, a target of four reopens ID 3, and a target of five reopens both IDs.
Reopened partitions retain their logs, offsets, producer state, and replica assignments. Partitions above
the target continue draining. An increase above the retained count also creates physically new partitions. A
previously removed ID among them is created again empty, with offsets that continue after the removed data.

For `NewPartitions.increaseTo(totalCount, newAssignments)`, assignments apply only to physically new
partitions. The required list length is `Math.max(0, totalCount - retainedCount)`, where the retained count
includes draining partitions. A request that only reopens retained partitions can use the no-assignment
overload or an empty assignment list. A target that does not increase the active count fails with
`InvalidPartitionsException`.

A successful result does not say whether a partition was reopened, with its data, or created again, empty.
That depends on whether its removal had been committed when the request arrived. A caller that wants to
cancel a drain and must not create empty partitions in place of removed ones passes an empty assignment
list:

```java
admin.createPartitions(Map.of("orders", NewPartitions.increaseTo(10, List.of()))).all().get();
```

This succeeds only if every partition up to the target still exists and is reopened. If one of them has been
removed, the future fails with `InvalidReplicaAssignmentException` and the topic is unchanged; the caller
then knows that data was deleted and can decide whether to create the partitions again.

### Configuration

#### Topic Configuration

| Config | Type | Default | Valid Values | Description |
|--------|------|---------|--------------|-------------|
| `partition.drain.write.grace.ms` | long | 600000 (10 minutes) | >= 0 | Time after a drain is accepted during which the draining tail partitions still accept writes. Metadata already reports them as draining, so drain-aware producers stop selecting them without failed sends. A value of 0 fences writes immediately. |
| `partition.drain.timeout.ms` | long | 3600000 (1 hour) | >= 0 | The drain interval: the minimum time between the write fence and removal, during which consumers can read while producers cannot write. A value of 0 removes the minimum wait but still requires the leader's transaction-safety confirmation. |

Both are dynamic topic configurations of type LONG, minimum 0, importance MEDIUM. They can be set through
the existing CreateTopics, AlterConfigs and IncrementalAlterConfigs topic configuration fields and
`kafka-configs`, and DescribeConfigs exposes them through the existing topic config surface.

The controller reads the effective value of both when it accepts a `DeletePartitionsRequest` and records the
resulting times in the drain. The effective value is the topic's own setting or, for a topic without one,
the broker-level default described under Broker and Controller Configuration.

A later change affects later requests and never a drain that is already recorded; to change the times of a
drain, reopen the partitions and start the drain again. The two settings are independent and are added, not
compared: removal is eligible `partition.drain.write.grace.ms + partition.drain.timeout.ms` after
acceptance, and no combination of values is invalid. Neither has an upper bound, and the sums saturate at
`Long.MAX_VALUE`. A very large value keeps the partitions in the corresponding step until they are reopened
or the topic is deleted.

The intervals are topic configurations rather than request parameters because they are a policy of the
topic, not of one request. They describe the topic's clients: how often its producers refresh metadata and
how far its consumers may lag. They are also authorized separately: starting a drain requires `DELETE`,
while changing a topic configuration requires `ALTER_CONFIGS`, so a principal that may delete partitions
cannot shorten the time that producers and consumers are given.

Choosing values:

- `partition.drain.write.grace.ms` should exceed the `metadata.max.age.ms` of the topic's producers, 5
  minutes by default, plus the time they need to deliver queued batches. The default of 10 minutes covers
  the default producer configuration.
- `partition.drain.timeout.ms` is the time that a consumer has to finish reading the draining partitions
  after the last write. A consumer that is further behind loses the records it has not read, even if the
  topic's retention would have kept them. The default of one hour covers consumers that keep up or are
  stopped briefly, for example by a deployment. Setting it to the topic's `retention.ms` makes removal wait
  until every record in the draining partitions has passed its retention time.

`TopicConfig` adds the following public constants in `org.apache.kafka.common.config`:

```java
public static final String PARTITION_DRAIN_TIMEOUT_MS_CONFIG = "partition.drain.timeout.ms";
public static final long PARTITION_DRAIN_TIMEOUT_MS_DEFAULT = 3600000L;
public static final String PARTITION_DRAIN_TIMEOUT_MS_DOC =
    "The time in milliseconds to wait " +
    "after the writes of draining tail partitions are fenced before they become eligible for removal. " +
    "Consumers can continue to read while new application writes are rejected. " +
    "Removal waits for pending transactions and their completion markers. " +
    "Transaction markers retain their normal acknowledgement and min.insync.replicas requirements. " +
    "A value of 0 removes the wait but does not bypass transaction safety.";

public static final String PARTITION_DRAIN_WRITE_GRACE_MS_CONFIG = "partition.drain.write.grace.ms";
public static final long PARTITION_DRAIN_WRITE_GRACE_MS_DEFAULT = 600000L;
public static final String PARTITION_DRAIN_WRITE_GRACE_MS_DOC =
    "The time in milliseconds during which tail partitions that have been marked as draining " +
    "still accept writes. Metadata reports them as draining during this time, so that producers " +
    "stop selecting them before writes are rejected. " +
    "It should be longer than the metadata.max.age.ms of the producers that write to the topic. " +
    "A value of 0 rejects writes as soon as the drain is accepted.";
```

The existing `delete.topic.enable` switch applies to DeletePartitions as it does to DeleteTopics: when it is
`false`, DeletePartitions is rejected with `TOPIC_DELETION_DISABLED`. A cluster that disables deletion as a
policy therefore has no other way to delete topic data through this proposal. Acceptance is otherwise
governed by the metadata-version gate, topic DELETE authorization, and operation validation. This proposal
adds no separate partition-deletion enablement switch.

#### Broker and Controller Configuration

Each topic configuration has a broker-level default with the same name, as `min.insync.replicas` and
`unclean.leader.election.enable` have. It applies to every topic that does not set the topic configuration,
so that a platform can set one policy for a cluster.

| Config | Type | Default | Valid Values | Description |
|--------|------|---------|--------------|-------------|
| `partition.drain.write.grace.ms` | long | 600000 (10 minutes) | >= 0 | Default write grace period for topics that do not set `partition.drain.write.grace.ms`. |
| `partition.drain.timeout.ms` | long | 3600000 (1 hour) | >= 0 | Default minimum time between the write fence and removal for topics that do not set `partition.drain.timeout.ms`. |

Both are of type LONG, minimum 0, importance MEDIUM, and can be updated dynamically. The controller resolves
the effective value when it accepts a request, in the existing order for topic configurations that have a
broker-level default:

1. The topic's own setting.
2. The dynamic setting for the node of the active controller.
3. The dynamic cluster-wide default.
4. The static configuration of the active controller.
5. The built-in default.

Because the controller resolves the value, a static setting has an effect only in the configuration of the
controllers; the same setting in the configuration of a broker that is not a controller is ignored. A
dynamic cluster-wide default avoids the difference. This is the existing behavior of the topic
configurations that the controller reads, such as `min.insync.replicas`.

The interval of the controller's periodic check is a new configuration:

| Config | Type | Default | Valid Values | Description |
|--------|------|---------|--------------|-------------|
| `partition.drain.check.interval.ms` | long | 30000 (30 seconds) | >= 1 | The frequency with which the controller checks draining partitions for a write fence, a seal or a removal that has become due. |

It is of type LONG, minimum 1, importance LOW. It is read by the controllers when they start and is not
dynamic; the value in the configuration of a broker that is not a controller has no effect. It follows the
existing controller check intervals `leader.imbalance.check.interval.seconds` and
`delegation.token.expiry.check.interval.ms`. The interval bounds how long after it becomes due a write fence
or a seal is recorded, as described under Clocks and the Periodic Check. It does not change the write grace
period or the drain interval of any drain.

The interval at which a broker evaluates the draining partitions that it leads is fixed at two seconds and
is not a configuration.

#### MetadataVersion

```java
// Add support for partition deletion (DeletePartitions API, PartitionDrainingRecord, RemovePartitionRecord).
IBP_4_5_IV2(36, "4.5", "IV2", true);
```

The `true` flag indicates that the metadata format changes: two new record types and new versions of
`TopicRecord` and `PartitionRecord`.

### Metrics

#### New Controller Metrics

| Name | Type | MBean | Description |
|------|------|-------|-------------|
| `DrainingPartitionCount` | Gauge | `kafka.controller:type=KafkaController,name=DrainingPartitionCount` | Number of draining partitions in all topics. Reported by the active controller; zero on other controllers. |
| `PendingDrainRemovals` | Gauge | `kafka.controller:type=KafkaController,name=PendingDrainRemovals` | Number of draining partitions whose writes are fenced, whose deadline has passed and that have not been removed. It is above zero for a short time at every removal, between the deadline and the removal; a value that stays above zero means that removal is blocked. Reported by the active controller; zero on other controllers. |
| `DrainCompletedTotal` | Meter | `kafka.controller:type=KafkaController,name=DrainCompletedTotal` | Number of individual partition removals committed while this controller was active. |

The gauges are derived from committed metadata, so a controller that becomes active reports the current
values without waiting for another change. `PendingDrainRemovals` compares the recorded deadlines with the
controller's clock whenever it is read, so it does not lag behind by a check interval. A partition whose
write fence is not recorded yet is not counted: recording the fence late moves its deadline later by the
same delay. Cancelling a drain and deleting the topic lower the gauges and do not count as completed
removals.

`DrainCompletedTotal` counts each `RemovePartitionRecord` once, on the controller that was active when the
record was committed. It is local to the controller process: it does not include removals committed while
the controller was a standby, it starts at zero after a restart, and it is not a cluster-wide total.

#### Standard Request Metrics

Registering DeletePartitions also exposes the existing request metric families with
`request=DeletePartitions`. Their names are the standard names below, rather than new metric names prefixed
with DeletePartitions. Meters/histograms follow the standard request-metric registration lifecycle; errors
are tagged by Kafka error name, and request-rate meters additionally include the negotiated version.

| Metric name | Type | MBean | Unit / meaning |
|-------------|------|-------|----------------|
| `RequestsPerSec` | Meter | `kafka.network:type=RequestMetrics,name=RequestsPerSec,request=DeletePartitions,version=0` | Requests received per second for v0. |
| `ErrorsPerSec` | Meter | `kafka.network:type=RequestMetrics,name=ErrorsPerSec,request=DeletePartitions,error={errorName}` | Returned topic/request errors by error code. |
| `RequestQueueTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=RequestQueueTimeMs,request=DeletePartitions` | Time in the request queue, ms. |
| `LocalTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=LocalTimeMs,request=DeletePartitions` | Local processing time, ms. |
| `RemoteTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=RemoteTimeMs,request=DeletePartitions` | Standard remote-wait time metric, ms. |
| `ThrottleTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=ThrottleTimeMs,request=DeletePartitions` | Throttle duration, ms. |
| `ResponseQueueTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=ResponseQueueTimeMs,request=DeletePartitions` | Time in the response queue, ms. |
| `ResponseSendTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=ResponseSendTimeMs,request=DeletePartitions` | Response send time, ms. |
| `TotalTimeMs` | Histogram | `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=DeletePartitions` | Total request processing time, ms. |
| `RequestBytes` | Histogram | `kafka.network:type=RequestMetrics,name=RequestBytes,request=DeletePartitions` | Request size, bytes. |

#### Existing Metrics Behavior

| Metric MBean | During DRAINING | After REMOVAL |
|--------------|-----------------|---------------|
| `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic={topic}` | Draining IDs accept no new application writes once their writes are fenced; active IDs continue contributing. The topic rate does not necessarily become zero, and existing meter counts are retained. | Removed IDs produce no further data; surviving partitions continue contributing. |
| `kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec,topic={topic}` | Consumer reads continue, including draining IDs. | Removed IDs stop contributing; surviving partitions and existing meter history remain. |
| `kafka.server:type=ReplicaManager,name=PartitionCount` | Includes locally retained draining replicas. | Removed local replicas leave the count. |
| `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` | May include draining local leaders with an incomplete ISR. | Removed replicas leave the count. |
| `kafka.controller:type=KafkaController,name=GlobalPartitionCount` | Includes committed retained draining partitions. | Committed removals and snapshot reconciliation exclude removed IDs after publication. |
| `kafka.server:type=FetcherLagMetrics,name=ConsumerLag,clientId={clientId},topic={topic},partition={partition}` | Broker replica fetcher lag continues to be tracked. | The stopped replica fetcher's partition metric is deregistered. |

The last row is a broker fetcher metric. Consumer-client lag metrics retain their existing lifecycle and are
not renamed by this proposal.

## Compatibility, Deprecation, and Migration Plan

### Release Phases

| Phase | MetadataVersion | Stability | Enablement |
|-------|----------------|-----------|------------|
| Early Access | IBP_4_5_IV2 (unstable) | `unstable.feature.versions.enable=true` required | Explicit opt-in. Not for production. |
| General Availability | Future IBP (stable) | Stable, no flags needed | Enabled by default at target MetadataVersion. |

### Compatibility Matrix

| Component | Version Requirement | Notes |
|-----------|-------------------|-------|
| Controller | IBP_4_5_IV2+ | Must support PartitionDrainingRecord, RemovePartitionRecord and the ConfirmPartitionDrain RPC |
| Brokers | IBP_4_5_IV2+ | Must support draining state in metadata image and send ConfirmPartitionDrain for the partitions they lead |
| Admin Client (caller) | 4.5+ | Must support DeletePartitions API key 95 |
| Producers | Drain-aware client using Metadata v14 for automatic rerouting | Legacy clients keep selecting draining IDs, where their writes succeed during the write grace period and fail once writes are fenced; upgrade before relying on transparent rerouting. |
| Consumers (group) | Any version for draining reads; shrink-aware assignor for removal | Older classic Sticky/CooperativeSticky clients require an upgrade to revoke removed ownership correctly. |
| Consumers (manual assign) | Any version | Receive no error for a removed partition. The application, or a framework that assigns partitions itself and stores offsets in its own checkpoints, must detect the removal from metadata and update its assignment. |
| Kafka Streams | Updated clients/coordinator | Surplus changelog partitions accepted; repartition and join input counts remain constrained. Stateful applications must be reset after their input topics are reduced. |
| Kafka Connect | Drain-aware producer for source connectors | Sink consumers retain draining partitions; source routing follows the producer requirement. |
| MirrorMaker 2 | Drain-aware producer when its target shrinks | Detects deletion on source; does NOT propagate to target. |

### Wire Protocol Compatibility

| Client version | Behavior |
|---|---|
| Old client, old API version | Cannot call DeletePartitions (unknown API key → `UnsupportedVersionException`) |
| Old producer (MetadataResponse v0-v13) | Retains the full physical count during draining and may keep selecting draining IDs. Its writes succeed during the write grace period and are rejected afterwards. Upgrade to a drain-aware client for automatic rerouting. |
| Old consumer | Retains discovery and reads during draining. Physical-removal rebalance needs a shrink-aware assignor; older classic Sticky/CooperativeSticky clients require an upgrade. |
| New client (v14 metadata) | Sees `IsDraining=true`; producer routing excludes draining IDs while consumer metadata retains them. |
| Admin describe with DescribeTopicPartitions v1 | Exposes the drain state, the write fence time and the earliest removal deadline, including across pages |
| Admin describe by ID or Metadata fallback | Reports that a partition is draining, with an `UNKNOWN` drain state and unknown times |
| DescribeTopicPartitions v0 | No drain fields; TopicPartitionInfo reports `NOT_DRAINING` and unknown times |
| Broker or controller without ConfirmPartitionDrain | Cannot occur once DeletePartitions is available: the API is gated by IBP_4_5_IV2, which requires every broker and controller to run a supporting version |

### Admin Source and Binary Compatibility

The existing TopicPartitionInfo constructors and accessors are retained; the new constructor, the drain
accessors and the `PartitionDrainState` enum are additive. String and CLI describe output for active
partitions remain unchanged. Callers must account for the new state when comparing partition descriptions.
NewPartitions retains its public signatures, while its documented target count refers to active partitions
and its assignments cover only physically new IDs. The Admin quota retry option defaults to enabled,
matching CreatePartitions; the CLI opts out explicitly. The Admin descriptions and CLI use the draining
protocol fields defined above and add no further wire fields.

The new two-argument `Admin.deletePartitions` method is abstract. Custom implementations of Admin must
implement it when recompiling against the updated interface. Existing binaries can continue invoking
existing methods, but invoking the new method on an implementation that has not added it can fail with
`AbstractMethodError`. ForwardingAdmin subclasses inherit its new delegating implementation. Existing
CreatePartitions/NewPartitions signatures remain, with the active-target semantics defined above.

### Cluster Upgrade Path

1. Rolling upgrade all brokers/controllers to version supporting IBP_4_5_IV2
2. Set MetadataVersion to IBP_4_5_IV2 via `kafka-features.sh --bootstrap-server :9092 upgrade --feature
   metadata.version=33`
3. DeletePartitions API becomes available
4. Upgrade producers that will write to shrinking topics to a drain-aware client using Metadata v14 before
   relying on automatic routing during draining. Legacy consumer discovery remains supported throughout
   draining.
5. Ensure group assignors handle physical partition removal. Upgrade classic Sticky/CooperativeSticky
   clients before shrinking their subscribed topics; legacy Metadata readability alone does not update their
   algorithms.

### Rollback

- Partitions already REMOVED cannot be recovered (data is deleted); creating the ID again yields an empty
  partition whose offsets continue after the removed data
- Reopen retained draining partitions with CreatePartitions before removal. Downgrading across IBP_4_5_IV2
  is rejected because metadata changed; older controllers must not discard draining state, the list of
  removed partitions, or the start leader epoch and start offset of recreated partitions.
- **Recommendation:** Test with non-critical topics first.

## Test Plan

### Unit Tests

**Request validation and authorization**

- All controller validation paths: an invalid count returns `INVALID_PARTITIONS`, a protected internal topic
  returns `INVALID_TOPIC_EXCEPTION`, an unauthorized topic, and a count between the active and the retained
  count of a draining topic returns `INVALID_PARTITIONS`
- A repeated DeletePartitions request with the target of the drain in progress succeeds without writing
  records or charging the mutation quota, for normal and validate-only requests
- A lower count for a draining topic adds partitions to the drain with their own write fence time and
  deadline, charges the quota only for them, and writes no record for the partitions that are already
  draining
- DeletePartitions is authorized by topic DELETE: a principal with only ALTER is rejected for normal and
  validate-only requests, a principal with only DELETE is accepted, and reopening with CreatePartitions
  still requires ALTER
- `delete.topic.enable=false` rejects every topic of a DeletePartitions request with
  `TOPIC_DELETION_DISABLED` without recording a drain, and leaves reopening and already recorded drains
  unaffected
- DeletePartitions v0 enforces strict mutation quota through the actual request handler and exhausted sensor
- Per-topic drain record atomicity when a topic alone exceeds the record limit, or fits alone but exceeds
  the remaining capacity after another accepted topic
- Topic config validation (`partition.drain.write.grace.ms`, `partition.drain.timeout.ms`); the controller
  resolves each from the topic setting, its dynamic node setting, the dynamic cluster-wide default, its
  static configuration and the built-in default, in that order

**Drain lifecycle on the controller**

- State transitions: ACTIVE → write grace period → writes fenced → sealed → REMOVED, reopening from every
  draining step, and REMOVED → ACTIVE by recreation
- Drain deadlines saturate at `Long.MAX_VALUE` without becoming cancellation records
- Write fence time and deadline are consecutive (`DeadlineMs = WriteFenceMs + partition.drain.timeout.ms`)
  for every combination of the two settings, including zero and saturating values; a zero grace period
  fences in the accepting record
- The controller fences at or after `WriteFenceMs`; a late fence moves the deadline by the same delay;
  brokers fence only on `WritesFenced=true`, including after snapshot restore, and never from their own
  clock
- The controller records a write fence and a seal within one `partition.drain.check.interval.ms` after they
  become due, for the default and for a configured interval
- State transitions with expired deadlines blocked by ongoing or unreplicated transaction completion
- Tail removal stops at a blocked highest ID; safe lower IDs remain retained while other topics progress
- Seal: the controller seals only an eligible tail with a current confirmation; a sealed leader rejects
  data, acknowledges transaction markers without writing them, and serves reads; reopening lifts the seal;
  replay and snapshots preserve it
- Final offset: reported only when the high watermark equals the log end offset, also while a follower lags,
  and not while an ISR below `min.insync.replicas` holds the high watermark below the log end; accepted only
  from the leader of a sealed partition that has applied the seal record; a recorded offset survives leader
  changes and controller failover; `RemovePartitionRecord` carries it and adds it, with the partition's
  leader epoch, to `RemovedPartitions`, which snapshots preserve and which loses the entry when the ID is
  created again
- Leader confirmations covering applied drain metadata; stale leader, partition and broker epochs,
  non-leaders, non-draining partitions and confirmations from a previous drain are rejected; a confirmation
  survives controller failover and snapshots but not a leadership or ISR change
- Confirmations are not sent or accepted before the fence record, and a confirmation whose `MetadataOffset`
  precedes the fence record is rejected
- Metadata record replay (PartitionDrainingRecord, RemovePartitionRecord); `TopicRecord` v1 and
  `PartitionRecord` v3 are written only when the metadata version supports partition deletion

**Broker**

- Drain evaluation by the leader does not wait for the storage cleanup of other partitions, reports only a
  metadata offset that it has fully applied, and checks the current fence, epochs and transaction safety
- A partition with no open transaction and a fully replicated log is confirmed while its ISR is below
  `min.insync.replicas`
- Only draining partitions without a confirmation at their current partition epoch are evaluated; already
  confirmed partitions are skipped, and confirmations repeat until their record reaches the broker
- Snapshot omissions generate deletion work for old leader and follower replicas under a retained topic
  UUID; canceled drains resume their retained logs, and coalesced ELR clearing never recreates removed
  replica work or permits a new write
- Remote cleanup uses the pre-removal leader, falls back to prior hosts for snapshot removals, and leaves
  shared remote data intact on reassignment or valid-owner follower cleanup; it deletes only segments below
  the final offset and requests no deletion for an ID that has been created again

**Producer and consumer clients**

- Full/partial producer metadata updates validate epochs and topic UUIDs before writable filtering, preserve
  newer active metadata against older-epoch drain responses, and request refreshes for partition metadata
  errors
- Adaptive routing warmup counts current active queues rather than stale queues, retaining missing-leader
  and broker-availability behavior
- A record sent to an explicitly chosen draining partition is neither redirected nor held back by the
  producer: it is written during the write grace period and fails with the broker's rejection once writes
  are fenced; an explicitly chosen ID that has been removed fails after `max.block.ms`
- Uniform consumer and Simple share assignment shrink with homogeneous and heterogeneous subscriptions,
  including old ownership, retained partition coverage, and consumer revoke/acknowledgement reconciliation
- Legacy Metadata v0/v9/v13 retains readable draining partitions; v14 preserves drain flags; updated classic
  Sticky and CooperativeSticky assignors discard removed ownership

**Group and share coordinators**

- Offset cleanup removes the offsets of a removed ID except those equal to its final offset; while the
  coordinator's image lists an ID as removed, a commit at or below the final offset is accepted, a commit
  above it is rejected with `UNKNOWN_TOPIC_OR_PARTITION` and accepted once the image shows the ID again, and
  `OffsetDelete` removes the stored offsets; brokers pass these requests on for a removed ID and reject an
  ID that was never allocated
- A group coordinator shard that is loaded after an ID was removed and created again initializes its share
  state again, from the recorded start leader epoch alone
- Share initialization cleanup preserves replay/rollback semantics, fences late callbacks and UUID changes,
  and does not keep rebalancing a settled shrink
- Share delivery cleanup handles load, initially empty metadata, missed events, append rollback, and
  retained IDs; real coordinator runtime writes split oversized tombstone results in quiet and mixed cold
  snapshots

**Admin client**

- `PartitionsToDelete.decreaseTo` sends the count to keep and the per-topic `AllowCompacted` flag
- Admin invalid topic names fail individual futures without disrupting valid topics or the I/O thread
- Quota retries resubmit only throttled topics, preserve option snapshots and the original deadline, and
  retain throttle duration on opt-out/timeout
- TopicPartitionInfo constructor compatibility, drain state and time accessors, equality and string output
- DescribeTopics pagination preserves the drain state and times; Metadata fallback and topic-ID paths report
  `UNKNOWN` with unknown times
- CreatePartitions with an empty assignment list reopens retained draining partitions, and fails with
  `INVALID_REPLICA_ASSIGNMENT` without any change when an ID up to the target has been removed

**Command-line tools**

- CLI validation for all matched topics before mutation
- CLI `--validate-only` is rejected without `--decrease-partitions-to`, sends `ValidateOnly=true` for every
  matched topic, reports controller-side rejections and records no drain
- CLI `--allow-compacted` is rejected without `--decrease-partitions-to` and is passed to every matched
  topic
- CLI `--decrease-partitions-to` sends its value unchanged as the target, also when the partition count
  changes at the same time, and a repeated command succeeds
- CLI active/retained count decisions for reopening and no-op; a reopen within the retained count sends an
  empty assignment list and reports the removal when the request fails
- CLI `--partitions` below the active count is rejected and sends no request, for a single topic and for a
  topic pattern
- CLI replica assignments require exact target length with matching retained replicas during reopening
- CLI describe reports active/draining counts, the drain state and known/unknown times, with each time in
  epoch milliseconds and in ISO 8601; acceptance output follows successful futures
- Streams application reset rejects stale or incomplete CSV partition sets before offset queries or seeks,
  preserving valid retained-partition plans and all existing positions on rejection
- Reassignment verification of plans referencing removed partition IDs returns missing current replicas
  without an index error

**Protocol and metrics**

- MetadataResponse v14 serialization with IsDraining field
- DescribeTopicPartitionsResponse v1 with DrainState, DrainWriteFenceMs and DrainDeadlineMs; `DrainState`
  for each step, including a confirmation that was made at an earlier partition epoch and a sealed partition
  before and after its final offset is recorded

- DeletePartitionsRequest/Response serde round-trip
- Drain metrics are reported by the active controller only and start from the committed state after failover
  and snapshot load; `PendingDrainRemovals` counts a partition only after its deadline; cancellation and
  topic deletion are not counted as completed removals

### Integration Tests

**Lifecycle**

- Full lifecycle: delete → write grace period → drain interval → removal → log cleanup verified
- `partition.drain.timeout.ms=0`: no wait after the fence; the transaction-safety confirmation is still
  required
- Multiple topics concurrently: independent drain operations proceed in parallel
- Extending a drain: a topic that is draining from ten partitions to seven is reduced to five; partitions 5
  and 6 pass through their own write grace period and drain interval, removal proceeds from the highest ID,
  and a lower partition whose deadline is earlier waits for the higher ones
- Expansion during drain: partial/full reopen retains logs; expansion beyond retained count creates only new
  IDs
- Partition ID recreation: delete → CreatePartitions creates the removed IDs again, empty, with leader
  epochs above the removed ones and a log that starts at the recorded final offset, including after snapshot
  restore; a consumer positioned at the final offset continues without gap or duplicate; lower positions and
  committed offsets, with and without leader epochs, receive `OFFSET_OUT_OF_RANGE`; a replica holding
  removed data is never adopted; for a topic with remote storage enabled, a removal applied after the
  recreation deletes no segment uploaded by the recreated partition, and the new leader's remote retention
  deletes the remote segments left from the removed data
- Topic deletion during drain: supersedes and cancels drain

**Clients and transactions**

- Write grace period: a drain-aware producer with queued batches and an open transaction on the draining
  tail completes them and moves to active partitions with no failed send; a legacy producer keeps writing
  successfully until the fence and is rejected afterwards; reopening during the grace period rejects no
  write
- Producer convergence: refresh draining metadata → new sends route to active partitions; batches already
  assigned to a draining partition remain on that partition and may fail delivery
- Consumer draining: fetch from draining partition → data received → removal → rebalance
- A manually assigned consumer receives no exception when its partition is removed and resumes at the final
  offset when the ID is created again
- Producers across a recreation: an idempotent producer and transactional producers on transaction versions
  1 and 2 that wrote to an ID before its removal write to the recreated ID without a sequence error
- Transaction handling: open txn → draining → abort marker allowed → transaction resolved
- Marker during the seal: a transaction that includes a fenced partition without data ends while the
  partition is sealed; its marker is acknowledged without being written, the transaction completes, and the
  log end offset does not change
- A sealed partition that cannot be removed, because a higher ID of its topic has no leader, does not keep a
  transaction that includes it from completing

**Failover and restart**

- Controller failover across `WriteFenceMs`: the new controller fences and the full drain interval follows
- Controller failover during drain: the new controller keeps the recorded fence time and deadline
- Controller failover after deadline passed: a confirmed drain is sealed and removed by the new controller;
  an unconfirmed drain keeps waiting for its leader
- Broker restart during/after drain: correct state restored
- Multiple replicas (RF=3): all brokers clean up log dirs on removal

**Reassignment**

- Reassignment during draining: a draining partition is reassigned and the reassignment cancelled, in the
  write grace period and after the fence; new replicas reject writes once fenced; the confirmation is
  renewed after each partition epoch change; removal during a reassignment deletes old and new replicas and
  leaves no reassignment listed
- DeletePartitions on a tail that is being reassigned is accepted and the reassignment completes or is
  removed with the partition

**Validation and policy**

- Protected internal topics, including `__remote_log_metadata`
- Compacted topic protection: `compact` and `compact,delete` topics are rejected with `INVALID_REQUEST` for
  normal and validate-only requests and record no drain; `AllowCompacted=true` accepts them; the controller
  default policy applies to topics without an override; a policy change after acceptance does not affect the
  drain
- Mutation quota: large deleteCount with low quota → THROTTLING_QUOTA_EXCEEDED
- MetadataVersion check: version < IBP_4_5_IV2 → UNSUPPORTED_VERSION
- CLI integration (`--decrease-partitions-to`)

**Coordinators**

- Consumer group offset cleanup: after removal, offsets other than the final offset are tombstoned and an
  offset equal to it is kept; a group that had read to the end resumes with the first new record after the
  ID is created again, with `auto.offset.reset=latest` and `earliest`; a group that was behind follows its
  reset policy
- Commits while giving up a removed partition: members commit their positions without error, and the group
  settles without waiting for a commit to time out, with the classic and the consumer protocol
- Share group state cleanup: delivery state tombstoned after removal

### Failure Tests

- Controller failover mid-drain and after deadline expiry
- Broker offline during removal → recovery and cleanup
- Leader crash during draining → new leader elected, drain continues
- All replicas offline → the drain stays blocked until a replica returns and becomes leader; reopening and
  topic deletion still work
- Follower crash + recovery before/after deadline
- Controlled shutdown of leader during drain
- Unclean leader election during a drain: an unsealed partition waits for a new confirmation; a recorded
  final offset is kept
- JBOD disk failure during drain
- In-flight acks=all produce when writes are fenced (already-appended succeeds)
- Actual WriteTxnMarkers path retains acks=all; min ISR failure retries until recovery; removal waits
- WriteTxnMarkers retry after partition removal (converges via metadata propagation)
- Metadata snapshot taken during drain / after removal
- Fetch session with draining partition removed
- Remote storage deletion failure (does not block local cleanup)
- Duplicate remote cleanup from two previously hosted replicas uses idempotent storage deletion and handles
  terminal metadata transitions

### System Tests

The system test plan covers long-running and mixed-version operation:

- Upgrade producers and classic consumer assignors around a shrink, checking legacy draining reads,
  drain-aware routing, and assignment convergence after physical removal.
- Restart brokers and controllers across metadata snapshots, distinguishing running-broker omission cleanup
  from cold-start `.stray` quarantine and verifying that a recreated ID never adopts a replica that holds
  removed data.
- Inject remote object-store and metadata-service failures during removal, checking continued heartbeat and
  drain-confirmation progress, authoritative metadata absence, and the documented limits on remote
  reclamation.
- Exercise operator tools with cached topology, explicit partition IDs, and stale reset or reassignment
  plans; include surviving-partition reads and writes, and detect removed IDs without partial tool side
  effects.
- Send the same keyed traffic to a topic before an expansion, after it, and after the added partitions are
  deleted while consumer groups of both group protocols stay subscribed. Check that every record is
  consumed, and report batch size, bytes per record, broker and consumer CPU time, and producer and
  end-to-end latency for each stage. The table under What an Over-Partitioned Topic Costs comes from this
  test.

## Rejected Alternatives

### Alternatives to Partition Removal

#### 1. Create a New Topic and Migrate

Create a topic with the smaller partition count, switch producers and consumers to it, and delete the old
topic. This is what operators do today.

**Rejected**: Every producer and consumer has to be reconfigured for the new topic name, and the switch has
to be coordinated between them. Committed offsets do not carry over, topic configurations and the ACLs that
name the topic have to be created again, and both topics hold data until the old one is deleted. It also
replaces every partition, including those that the reduction would have left untouched. DeletePartitions
keeps the topic, its name and UUID, and the data, offsets and ordering of the partitions that remain.

#### 2. Keep the Partition Count and Tune the Clients

Leave the topic as it is and compensate in the clients: a longer `linger.ms` on every producer to restore
the batch size, a larger `buffer.memory` where the producer runs out of buffers, and a larger
`fetch.min.bytes` or a longer commit interval on every consumer to reduce the number of requests.

**Rejected**: These are client configurations, and a running client does not pick up a new value. The
operator of the topic cannot apply them: the owner of every producing and consuming application has to
change its configuration and restart it, and has to do so again when the traffic or the partition count
changes, because the suitable value depends on the traffic of each partition. The change also trades
latency for batch size instead of removing the cause. In one run of the system test described under
Motivation, `linger.ms=50` brought the 200-partition topic back to 148 bytes per record and below the broker
CPU time of the 20-partition topic, but the median producer latency stayed at 41 ms, against 5 ms with 20
partitions. The partition count itself, and the limits and charges that managed services tie to it, do not
change either. Client configuration can accompany a reduction, but it does not replace one.

### API and Tooling

#### 3. Extend CreatePartitions to Support Decrease

Allow `CreatePartitions` with a target count lower than the active count. Reopening retained draining
partitions may already use a target lower than the physical retained count; it increases the active count.

**Rejected**: Violates API semantic contract ("create" implies adding). Introduces deferred behavior into a
synchronous API. Confusing UX.

#### 4. Config-Driven Deletion (target.partition.count)

Set a topic config and let the controller converge.

**Rejected**: Configs should be declarative state, not imperative triggers. Hard to observe progress. No
clear error path. Violates principle that config changes are reversible.

#### 5. Let `--partitions` Reduce the Partition Count

Let `kafka-topics.sh --alter --partitions` accept a target below the active count and start a drain, so that
one option sets the partition count in either direction.

**Rejected**: Today a lower target fails and changes nothing. If it started a drain, a mistyped target would
begin deleting partitions with a command that has never been able to delete data. A reduction therefore
requires `--decrease-partitions-to`, which has no other meaning.

An option that takes the number of partitions to delete (`--delete-partitions 3`) was also rejected. The
tool would have to read the partition count and subtract, and a change of the partition count between the
read and the request would make it delete a different number of partitions than intended. A target count is
what the Admin API and the request take, and repeating it has no further effect.

#### 6. Pass the Intervals in the Request

Carry the write grace period and the drain interval in `DeletePartitionsRequest` instead of reading them
from topic configurations.

**Rejected**: Starting a drain requires topic `DELETE`, while changing a topic configuration requires
`ALTER_CONFIGS`. With topic configurations, whoever administers the configuration of a topic decides how
much time its producers and consumers are given, and a principal that may delete partitions cannot shorten
it. A request parameter would hand that decision to every caller, or need a second setting as a lower bound.
The intervals also describe the topic's clients, which do not change from one request to the next.

Deriving the default drain interval from `retention.ms` was also rejected. It would make removal wait until
every record has passed its retention time, but the default reduction would then take seven days, and the
default would be undefined for a topic with unlimited retention. An operator who wants that guarantee sets
`partition.drain.timeout.ms` to the topic's retention time.

#### 7. Remove Partitions With a Second Command

Let DeletePartitions only start the drain, and remove the partitions when the operator sends a second
request, for example after checking consumer lag. No deadline and no periodic check would be needed.

**Rejected**: A caller that does not send the second request leaves the partitions fenced indefinitely: they
reject writes but still count as partitions of the topic. Every caller, including automation, would have to
schedule the second step, and the leader's confirmation, the seal and the final offset are needed in either
design. The decision stays reversible in this proposal until removal: an operator who finds during the drain
interval that consumers need more time reopens the partitions. An explicit removal request can be added
later for a drain whose interval is set very long.

#### 8. Report Reopened and Created Partitions in the CreatePartitions Response

Add fields to `CreatePartitionsResponse`, and accessors to `CreatePartitionsResult`, that tell the caller
which partitions were reopened with their data and which were created empty.

**Rejected**: It needs a new version of an existing RPC and new Admin result methods, and it informs the
caller only after empty partitions exist. A request with an empty assignment list already lets a caller
require that nothing is created, with the existing request and error code.

### Which Partitions Are Removed and What Happens to Their Data

#### 9. Redistribute Data to Remaining Partitions

Move messages from deleted partitions into surviving partitions.

**Rejected**: Fundamentally violates Kafka's within-partition ordering guarantee. Merging messages from
partition N into partition M breaks the total order of M. This is not an implementation difficulty — it is a
semantic impossibility given Kafka's ordering contract.

#### 10. Allow Deleting Arbitrary (Non-Tail) Partitions

Specify exact partition IDs to delete (e.g., delete partition 3 and 7).

**Rejected for MVP**: Creates partition ID gaps, breaks `hash(key) % count` routing, requires fundamentally
changing the partitioner contract for all producers. Can be added in a future KIP.

### Draining

#### 11. No Drain Interval (Immediate Deletion Only)

Delete partitions immediately without a draining phase.

**Rejected as default**: Causes data loss for consumers that haven't caught up and prevents clean
transaction resolution. However, a drain interval of zero is supported with `partition.drain.timeout.ms=0`;
the transaction-safety confirmation still applies.

#### 12. Drain Until Consumer Lag = 0

Monitor consumer group lag and delete when all consumers have caught up.

**Rejected**: Not all consumers are registered groups (manual assign, Streams internal). Determining "all
consumers" is impossible. A stuck consumer would block deletion indefinitely. A fixed drain interval is
predictable. Can be added as future enhancement.

#### 13. Fence Writes As Soon As the Drain Is Accepted

Reject writes from the moment the drain record is applied, and let the resulting `NOT_LEADER_OR_FOLLOWER`
errors trigger the metadata refresh that reroutes producers.

**Rejected as default**: The rejection becomes the notification. Batches that a producer has already
assigned to a draining partition are not repartitioned, so they fail after `delivery.timeout.ms`, and every
open transaction that includes such a batch must abort, even for fully upgraded clients. A write grace
period lets those clients leave before anything is rejected. Immediate fencing remains available with
`partition.drain.write.grace.ms=0`.

Two variants were also rejected. Measuring both intervals from acceptance, with the grace period required to
be shorter than the drain interval, makes a record written late in the grace period readable for less than
the configured drain interval, and needs cross-validation of two independently alterable topic
configurations. Returning a dedicated error and having the producer repartition the rejected batches avoids
the wait, but a repartitioned batch can arrive after newer records of the same key that were routed directly
to the new partition, it cannot apply to records with an explicitly chosen partition, and every client
library would have to implement it.

#### 14. Block Reassignment of Draining Partitions

Reject `AlterPartitionReassignments` for a draining partition, including cancellation, and reject
`DeletePartitions` for a partition that is being reassigned.

**Rejected**: A drain lasts at least the write grace period plus the drain interval and has no upper bound
while removal is blocked. Blocking reassignment for that time prevents moving replicas off a broker, and so
prevents decommissioning it. The restriction protects nothing: a draining partition is replicated normally,
a leader confirmation is bound to the partition epoch and is renewed after every reassignment step, and
whole-topic deletion already removes partitions that are being reassigned.

### Removal Safety

#### 15. Report Transaction Safety in BrokerHeartbeat

Add a tagged array to `BrokerHeartbeatRequest` in which each leader reports, on every heartbeat, whether
each draining partition it leads is safe to remove. The controller keeps the latest report in memory.

**Rejected**: A periodic full report costs work in proportion to the number of draining partitions for the
whole drain interval, although the controller consults it only after the deadline. Evaluating partitions on
the heartbeat path ties a per-partition check to broker liveness: an evaluation that blocks delays the
heartbeat and can get the broker fenced. Reports held only in controller memory are lost on failover and
must be renewed by every leader. Existing per-partition state changes already use dedicated RPCs whose
result is written to the metadata log (`AlterPartition`, `AssignReplicasToDirs`), while BrokerHeartbeat
carries broker-level state. `ConfirmPartitionDrain` follows that precedent: one request when a partition
becomes safe, recorded durably, and evaluated off the heartbeat path.

#### 16. Force Removal Without Transaction Safety

Let a request option remove a partition after its deadline without the leader's confirmation, for a
partition with an open transaction or without a leader.

**Rejected for this proposal**: A partition without a leader cannot report its final offset, so IDs of that
topic could not safely be created again. The option also needs its own rules for upgrading an existing
drain, for what its target means once part of the tail is removed, and for the command-line tool. The cases
it addresses have other remedies: an open transaction ends at its timeout or can be aborted with
`kafka-transactions.sh abort`, a partition without a leader is removed after a replica returns, and a drain
can be reopened or the topic deleted. A partition whose replicas are permanently lost blocks the removal of
that topic's tail; the topic must then be deleted. The option can be added later as a new request field.

Removing partitions without any confirmation, as topic deletion does, was rejected for the reasons given
under Transaction-Safety Confirmation: records behind an open transaction would be deleted without ever
becoming readable, and the offset at which a partition ended would not be well defined for a later
recreation.

### Authorization and Topic Policy

#### 17. Authorize DeletePartitions With Topic ALTER

Require `ALTER` on the topic, as `CreatePartitions` does, on the grounds that both change the partition
count.

**Rejected**: Topic `ALTER` cannot delete data today. Authorizing DeletePartitions with it would silently
extend every existing `ALTER` grant, typically given so that a principal can add partitions, to data
deletion. `DELETE` already authorizes `DeleteTopics` and `DeleteRecords`, so a principal that holds it can
already delete everything this API can. Requiring both `ALTER` and `DELETE` was also considered and
rejected: a principal with `DELETE` can already delete the whole topic, so the additional `ALTER` check
protects nothing and only adds an ACL to manage.

#### 18. Treat Compacted Topics Like Any Other Topic

Accept DeletePartitions for a compacted topic without any additional acknowledgement and document the
consequence.

**Rejected**: For a topic with `cleanup.policy=delete`, removal discards history that retention would have
discarded anyway. For a compacted topic it discards the only copy of the current state of some keys, and
nothing in the request or the response would tell the caller that the two cases differ. Rejecting compacted
topics outright was also considered and rejected: shrinking is legitimate when the keys are rewritten after
the shrink or the topic can be rebuilt, and those callers would have no alternative to recreating the topic.

### Recreating Removed Partition IDs

#### 19. Never Create a Removed ID Again

Reject `CreatePartitions` when it would create an ID that was removed, so that a topic UUID and a partition
number never identify two sets of data.

**Rejected**: Partition IDs are contiguous from zero, so a topic can grow only by creating the IDs directly
above its current count, which are the removed ones. A topic that was reduced once could never be expanded
again, and reducing a topic after a peak and expanding it for the next one is a main use case. Continuing
the leader epochs and offsets of a removed ID, as described under Partition ID Reuse, prevents state of the
removed data from being applied to the new data without that restriction.

A separate identifier for each creation of a partition ID was also rejected. It would have to be added to
every request, record and storage key that identifies a partition by topic and number today, including
Produce, Fetch, offset commits, remote log metadata and the keys of external systems, and existing clients
would not send it.

#### 20. Start a Recreated Partition at Offset Zero

Create a removed ID again as an unrelated, empty partition that starts at offset 0, and tell the old and the
new data apart by leader epoch alone: the recreated partition starts at a leader epoch above every leader
epoch of the removed one, and each holder of per-partition state discards what carries a lower epoch.

**Rejected**: Topic UUID and partition number identify different data before and after the recreation, which
is the ambiguity that topic IDs removed for topics recreated under the same name. Leader epochs fence only
the holders that carry them. Produce requests, offset commits without a leader epoch, clients that do not
send leader epochs, and offsets stored by external systems would all apply state of the removed data to the
new records, and each needed its own rule, including rejecting offset commits and recording the partition's
start leader epoch with every committed offset. Continuing the offsets makes every such offset one that
precedes the log start, which all of them already handle.

Reporting the log end offset without sealing was also rejected. A fenced partition can receive transaction
markers after the report, so a recreated partition could start below offsets that a consumer has read.

Rejecting transaction markers on a sealed partition, instead of acknowledging them, was also rejected. The
transaction coordinator retries a rejected marker until the partition is removed. The partitions of a tail
are sealed together and removed from the highest ID down, so one sealed partition without a leader would
keep every other sealed partition of its topic from being removed, and every transaction that includes one
of them from completing.

#### 21. Reject Recreation for Topics With Remote Storage

Fail `CreatePartitions` with `INVALID_PARTITIONS` when it would create a removed ID again for a topic with
`remote.storage.enable=true`, so that remote deletion never has to tell removed data from new data.

**Rejected**: The final offset already separates the two, so the restriction is not needed, and it would
make the partition count of a tiered topic impossible to raise again after a reduction.

Deleting the remote data while the partition is sealed, and removing the partition only afterwards, was also
rejected. It makes remote cleanup reliable, since the leader retries it, but removal would then depend on
the availability of the remote store, and the partition would stay sealed for as long as the remote deletion
takes instead of one round trip.

### Metadata Model

#### 22. Store the Drain State in the Partition Registration

Add the drain fields to `PartitionRecord` and change them with `PartitionChangeRecord`, as the ISR, the
leader, the eligible leader replicas, the directories and the reassignment state are.

**Rejected**: Every `PartitionChangeRecord` increments the partition epoch. A leader confirmation is valid
only at the partition epoch at which it was made, so recording it in the partition would invalidate it, and
each step of a drain would make leaders apply the partition again and fail the `AlterPartition` requests
that are in flight. The drain state would also be part of every partition registration, although only the
draining tail of a topic uses it. A separate record keeps a drain independent of the partition epoch and
absent for partitions that are not draining. Its cost is that metadata images hold the drain state next to
the registration instead of inside it.
