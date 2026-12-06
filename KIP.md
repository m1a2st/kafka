# KIP-XXX: Delete Partitions

## Status

- **Current state:** Draft
- **Discussion thread:** (link to dev mailing list thread)
- **JIRA:** KAFKA-XXXXX
- **Pull request:** (link to PR)

## Motivation

### The Problem

Kafka supports increasing the partition count of a topic (`CreatePartitions` API) but provides no mechanism to decrease
it. This asymmetry has been a known limitation since 2012
([KAFKA-347](https://issues.apache.org/jira/browse/KAFKA-347)) and was explicitly requested as a feature in 2014
([KAFKA-1231](https://issues.apache.org/jira/browse/KAFKA-1231), resolved "Won't Fix" in 2020). The StackOverflow
question "[How to decrease number partitions Kafka topic?](https://stackoverflow.com/questions/45497878/how-to-decrease-number-partitions-kafka-topic)"
has accumulated 37 votes and over 50,000 views, indicating sustained real-world demand.

The only workaround today is to delete and recreate the topic, which causes:

- Complete data loss of all unconsumed messages across all partitions (not just the ones being removed)
- Consumer group offset reset across all consumer groups
- Hard failures in downstream systems (Kafka Streams, Connect, MirrorMaker)
- Loss of ACLs, configs, and quotas that must be manually re-applied
- Operational disruption requiring coordinated downtime

### Why Kafka Has Never Supported This

The commonly cited reason — "reducing partitions causes data loss" — is imprecise. The true technical difficulty is
rooted in Kafka's ordering model:

**Kafka guarantees message ordering within each partition, but does not guarantee ordering across partitions.**

If data in a removed partition were to be redistributed to the remaining partitions, the ordering guarantee of the
target partitions would be violated. There is no way to merge messages from partition N into partition M while
preserving the total order of both. This is fundamental — not an implementation limitation, but a semantic
impossibility given Kafka's ordering contract.

However, this analysis only applies to a design that attempts to **redistribute data** from removed partitions into
other partitions. It does not apply to a design that **stops new writes, allows consumers to drain retained data,
and removes the partitions after a configured minimum interval and transaction-safety checks**. Normal retention
continues during draining.

### Why Partition Removal Is Symmetric With Partition Expansion

Partition expansion (3 → 5) works as follows:

- Existing partitions 0, 1, 2 are untouched — data and ordering preserved
- New partitions 3, 4 are created empty
- Future messages route via `hash(key) % 5` instead of `hash(key) % 3`
- Key affinity breaks: a key previously routed to partition 1 may now route to partition 4

Our partition removal (5 → 3) works identically in reverse:

- Remaining partitions 0, 1, 2 are untouched — data and ordering preserved
- Partitions 3, 4 enter a draining state (reject data writes and allow reads until removal is safe or explicitly forced)
- Future messages route via `hash(key) % 3` instead of `hash(key) % 5`
- Key affinity breaks: a key previously routed to partition 4 must now route elsewhere

| Property                | Expansion (3→5) | Removal (5→3)                                   |
|-------------------------|-----------------|-------------------------------------------------|
| Existing partition data | Untouched       | Untouched                                       |
| Ordering guarantee      | Preserved       | Preserved                                       |
| Key affinity            | Breaks          | Breaks                                          |
| Data loss               | None            | Removed partition data is deleted after the drain |

Both operations change key affinity. Removal additionally requires drain-aware producer routing and
shrink-aware consumer assignment, as described in the compatibility plan. Historical data in the draining
partitions is deleted on removal, and normal retention also continues during draining. Operators must account
for these client requirements and the data-loss boundary when choosing to shrink a topic.

### Use Cases

1. **Capacity right-sizing** — A topic was provisioned with 256 partitions for anticipated load that never
   materialized. Each idle partition still costs ~1 MB heap, file handles, and ISR heartbeat overhead per broker.
2. **Over-partition recovery** — An operator accidentally set partition count too high. Today the only fix is to
   delete the entire topic and recreate it, disrupting all producers and consumers.
3. **Cost reduction in cloud environments** — Partition count directly affects billing in managed Kafka offerings.
   Reducing unused partitions saves cost without service interruption.
4. **Post-peak scale-down** — A topic was scaled up for a seasonal traffic peak and should be scaled back down
   afterward, mirroring how brokers and consumer instances are scaled down.
5. **Multi-tenant platform management** — Platform operators need to reclaim resources from tenants whose usage has
   decreased, without forcing a destructive topic recreation.

## Proposed Changes

Partition deletion is a two-phase process managed entirely by the KRaft controller:

1. **Draining** — Partitions stop accepting writes but continue serving reads for a configurable duration
   (`partition.drain.timeout.ms`), allowing consumers to drain remaining data.
2. **Removal** — Once the minimum drain interval has elapsed and the current leader has confirmed
   transaction safety, partitions are removed from metadata and their physical storage is cleaned up. An explicit
   force override bypasses transaction safety after the same interval.

### Architecture

The active KRaft controller owns partition lifecycle decisions in `ReplicationControlManager` and commits
them through the metadata log. Metadata images distribute the partition registrations, drain deadlines,
force overrides, and partition ID allocation history to brokers and coordinators. Each broker's
`ReplicaManager` installs the local write fence and manages replicas, while
`PartitionDrainConfirmationManager` tells the controller, through the `ConfirmPartitionDrain` RPC, when a
draining partition that the broker leads is safe to remove. Producers and consumers use different views of
the same retained partition set: producers route new records to active partitions, and consumers keep
reading draining partitions until removal.

#### Controller

The controller owns the state transitions below. It records lifecycle decisions and leader confirmations
in the metadata log. A confirmation applies only to the partition epoch at which the leader made it.

##### Partition States and Transitions

Partition lifecycle state is derived from committed metadata. The names below are descriptive labels;
this proposal does not add a numeric state enumeration or a wire `State` field. `REMOVED` describes a
previously allocated partition that is no longer present, rather than a retained partition registration.

![Partition lifecycle state machine](docs/images/partition-deletion-state-machine.png)

| State | Metadata representation | Behavior |
|-------|-------------------------|----------|
| `ACTIVE` | Partition exists and has no current drain entry. An absent `PartitionDrainingRecord`, or a latest record with `DeadlineMs=-1`, leaves it active. | Accepts data writes and reads under the normal leader and ISR rules. |
| `DRAINING` | Partition exists and its latest `PartitionDrainingRecord` has a non-negative deadline, with no subsequent cancellation or removal. | Rejects data writes, allows reads and transaction markers, and waits for removal eligibility. |
| `REMOVED` | An individual `RemovePartitionRecord`, or a whole-topic `RemoveTopicRecord`, removes the partition from the metadata image. | Cannot serve data or be reopened; its data is gone and cleanup may still be pending. |

The controller validates each transition against the current committed partition set.

| From | To | Trigger | Validation and committed effect |
|------|----|---------|---------------------------------|
| `ACTIVE` | `DRAINING` | `DeletePartitions` | Validate the reduced target and affected tail; append `PartitionDrainingRecord` with a non-negative deadline and the requested force flag. |
| `DRAINING` | `DRAINING` | Explicit force upgrade | Validate the existing target and retained IDs; persist `Force=true` without changing their original deadlines. Additional newly targeted partitions receive their own minimum interval. |
| `DRAINING` | `ACTIVE` | `CreatePartitions` | Reopen only retained draining IDs below the requested active target, keeping their logs and offsets; append `PartitionDrainingRecord` with `DeadlineMs=-1`, clearing the force override. |
| `DRAINING` | `REMOVED` | Periodic controller removal check | Require the minimum interval and eligible descending tail, plus a leader confirmation of transaction safety made at the partition's current epoch unless force is explicit; append `RemovePartitionRecord`. |
| `ACTIVE` or `DRAINING` | `REMOVED` | `DeleteTopics` | Apply the existing whole-topic deletion path with `RemoveTopicRecord`; it supersedes any individual drain. |
| `REMOVED` | `ACTIVE` (new incarnation) | `CreatePartitions` | For an ID removed individually from a topic that still exists, create the ID again with a `PartitionRecord` whose `StartLeaderEpoch` and `LeaderEpoch` equal the topic's `RecreationLeaderEpoch`. The new incarnation is empty; nothing of the removed partition is restored. |

Every removal waits for the drain deadline: `Force` skips only the transaction-safety confirmation, not
the wait. `Force` and the leader's confirmation are attributes of a drain rather than lifecycle states;
a confirmation stops applying when the partition's epoch changes. There is no `FAILED` state: a storage
cleanup failure after removal leaves the partition `REMOVED`.

Request authorization, metadata-version checks, mutation quotas, and per-topic record atomicity apply
before accepting a drain. The operation sequences appear in Command Workflows; the additional removal
conditions and recovery rules follow here.

##### Removal Eligibility and Transaction Safety

The active controller checks draining partitions on its periodic event loop. The deadline is the earliest time
removal may occur. A normal drain remains DRAINING beyond that time until its current leader confirms it is
safe to remove. A missing leader, an open transaction, an unreplicated transaction completion, and a missing
confirmation or one made at an earlier partition epoch block removal; elapsed time alone never overrides them.

Within each topic the controller considers actual retained partition IDs in descending order, starting at the
highest ID. It removes only an eligible tail: the first retained partition that is not draining, has not reached
its deadline, or lacks required safety confirmation stops removal of every lower ID in that topic. A safe lower
partition cannot be removed around a blocked higher partition, so retained partition IDs remain a contiguous
prefix. A blocked topic does not prevent eligible tail removals in other topics. Force bypasses transaction
safety for the selected drain; it does not bypass the minimum interval or this tail-order requirement.

The leader confirms transaction safety with the `ConfirmPartitionDrain` RPC. Each confirmed partition
carries its `LeaderEpoch`, its `PartitionEpoch`, and the `MetadataOffset` that the broker had applied when it
evaluated the partition. The broker evaluates a partition only after applying the draining metadata and
installing the write fence. It confirms when ISR membership is stable and meets the effective minimum ISR,
the leader log is fully replicated, and there is no ongoing transaction or unreplicated transaction
completion. The fence admits only transaction markers, so no new application data can arrive while the
partition stays at the same epoch.

The controller accepts a confirmation only from the partition's current leader, at the current broker,
leader and partition epochs, and evaluated with metadata that includes the drain record. It writes an accepted
confirmation to the metadata log as `PartitionDrainingRecord.ConfirmedPartitionEpoch`, so the confirmation
survives controller failover and snapshots. A confirmation applies only while the partition is at the
confirmed epoch: any leadership or ISR change requires the current leader to confirm again, and a new drain
record or a cancellation discards it. Until a current confirmation exists, the controller keeps the partition
draining, logs why, and retries on later checks; the leader logs what blocks it. Describe responses retain
`IsDraining` and `DrainDeadlineMs`; they do not add a blocker field or promise a completion time.

With explicit `Force=true`, the controller may remove the partition once the original deadline is reached even
without a leader confirmation. Force can discard unresolved transactional data. It bypasses the removal safety
gate only: transaction markers still use `acks=all` and normal `min.insync.replicas` enforcement.

##### Metadata Replay and Snapshots

`PartitionDrainingRecord.Force` is a tagged boolean (tag 0, default `false`). Controller replay persists the
per-partition override alongside the deadline. `TopicImage.forcedDrainingPartitions()` is an immutable subset
of the currently draining IDs; snapshot records include each partition's force setting. Unrelated deltas retain
it. Cancellation (`DeadlineMs=-1`) and removal clear it; a subsequent normal drain starts with `Force=false`.

`PartitionDrainingRecord.ConfirmedPartitionEpoch` is a tagged int32 (tag 1, default `-1`). Each record
replaces the whole drain state of its partition, so the record that carries a confirmation repeats the
drain's deadline and force setting, and a later record without the field discards the confirmation.
`TopicImage.drainConfirmedPartitionEpochs()` holds the confirmations of the currently draining IDs, and
snapshot records include them.

Snapshot reconciliation compares the previous image with the completed snapshot by topic UUID and partition
ID. If the same topic UUID remains but an old partition ID is omitted, previously hosted replicas receive local
deletion work. Retained partitions use the snapshot's drain state and force settings, and the allocation high
watermark continues to fence removed IDs. Subsequent ELR clearing in the same metadata delta must preserve a
removal, without reintroducing the removed ID or generating leader, follower, or directory updates that recreate
its replica.

A snapshot that retains a partition but omits its former drain also clears the broker's produce fence, keeping
the existing local log when the drain was canceled.

After controller failover, the new active controller restores deadlines, force overrides and leader
confirmations from the log or snapshot. It needs a new confirmation only for a partition whose epoch has
changed since the leader confirmed it. An expired forced drain remains eligible for removal regardless.

##### Partition ID Reuse

Removal proceeds from the highest retained ID downward and stops at a blocked partition, preserving a
contiguous retained prefix. A topic can therefore shrink and grow again, for example 5 → 2 → 5: before
removal, `CreatePartitions` reopens retained draining IDs, keeping their original logs, producer state and
offsets; after removal, it creates the removed IDs again under the same topic UUID.

A recreated ID is a new **incarnation** of the partition. It starts empty and shares nothing with the removed
partition except its topic UUID and partition number, which are also the keys of replica logs, committed
offsets, share state and remote segments. Incarnations are told apart by leader epoch:

- When a partition is removed, the topic's `RecreationLeaderEpoch` becomes at least the removed partition's
  leader epoch plus one. `TopicRecord.RecreationLeaderEpoch` preserves it across snapshots, as
  `TopicRecord.PartitionIdHighWatermark` preserves which IDs have been allocated before.
- A recreated partition is registered with `PartitionRecord.StartLeaderEpoch` and `LeaderEpoch` both equal
  to `RecreationLeaderEpoch`. An ID that has never been allocated keeps `StartLeaderEpoch = 0`.
- Every leader epoch of the new incarnation is therefore greater than every leader epoch of the removed
  ones. State recorded below `StartLeaderEpoch` belongs to a partition that no longer exists.

This single ordering fences each holder of per-partition state:

| Holder | Handling of the removed incarnation |
|--------|--------------------------------------|
| Clients | Leader epochs keep increasing across the recreation, so cached metadata is replaced rather than rejected as stale. Fetch and offset validation requests carrying an old epoch are fenced with the existing leader-epoch errors. |
| Replicas | A local log whose latest leader epoch is below `StartLeaderEpoch` is never adopted. A broker that observes the recreation in a delta or snapshot deletes the old replica first; at startup such a log is set aside as `.stray`. |
| Group coordinator | A commit whose committed leader epoch is below `StartLeaderEpoch` is rejected. An accepted commit records the `StartLeaderEpoch` that the coordinator's metadata held when it was written. Offsets of a removed incarnation are not returned by OffsetFetch and are tombstoned. See Offset Commit Attribution for commits without a leader epoch. |
| Share coordinator | Share state is initialized at `StartLeaderEpoch`. State with a lower leader epoch is neither readable nor writable and is tombstoned. The group coordinator drops the ID from its share initialization state when it observes the removal or the recreation, and then initializes the new incarnation. Its initialization record does not store the incarnation, so a shard that observes neither event, because it was unloaded for the whole interval, keeps treating the ID as initialized until the share group offsets are reset. |
| Remote storage | Segments of the removed incarnation lie outside the leader epoch lineage of the new leader and are reclaimed as unreferenced segments. A broker that observes a recreation does not issue a remote delete for the partition, which could also remove segments of the new incarnation. |

#### Broker

Brokers enforce the committed drain state locally, confirm transaction safety to the controller, and stop
replicas after metadata removal. Storage cleanup does not control the authoritative partition state.

##### During DRAINING

| Mechanism | Behavior | Rationale |
|-----------|----------|-----------|
| Produce requests (data) | Rejected with `NOT_LEADER_OR_FOLLOWER` | Producers refresh metadata and reroute |
| Produce requests (txn COMMIT/ABORT markers) | Allowed with acks=all and normal min ISR | Preserve transaction marker durability |
| Fetch requests | Served normally | Consumers drain remaining data |
| Follower replication | Continues normally | Leader failover requires caught-up followers |
| ISR management | Unchanged | Standard ISR expand/shrink behavior |
| Leader election | Allowed | Consumers need available leader |
| ListOffsets / OffsetFetch / OffsetCommit | Served normally | Consumers may still commit progress |

##### Drain Confirmation

`ReplicaManager` publishes the fully applied metadata image and its local drain candidate set together,
after metadata application has installed the corresponding fences and registrations.
`PartitionDrainConfirmationManager` evaluates that coherent published view rather than metadata-loader
progress. Every `partition.drain.confirmation.interval.ms` it evaluates each draining partition that the broker leads,
that is not forced, and whose confirmation at the current partition epoch is not yet in the applied
metadata. It sends one `ConfirmPartitionDrain` request, of at most 2000 partitions, for those that are safe
to remove, and logs the reason for those that are not.

The manager keeps no record of what it has sent. A confirmation is repeated until the controller's record of
it reaches the broker, which also covers lost requests, lost responses and rejected confirmations. Once the
record arrives, the partition is not evaluated again unless its epoch changes.

The manager runs on its own thread and its own controller channel, so evaluating partitions cannot delay
broker heartbeats. Evaluation does not acquire the global replica-state lock, which may be held during
remote storage cleanup; it retains the partition's own safety locking. A partial metadata application cannot
claim a newer applied offset merely because the loader has received it.

##### On REMOVAL (RemovePartitionRecord received)

When a broker applies an explicit removal, or reconciles a snapshot omission against its previous image:

1. **Stop fetchers**: Remove the partition from both replica and alter-log-directory fetchers.
2. **Stop serving**: Remove the partition from `allPartitions`, delete its in-memory partition state, notify
   listeners, remove metrics, and complete delayed operations through the existing not-leader path.
3. **Queue local log deletion**: `LogManager.asyncDelete()` renames the log directory with a `.delete` suffix
   and queues background file deletion. Log checkpoints are updated to exclude the removed log; replication
   checkpoints follow the existing checkpoint lifecycle.
4. **Stop remote tasks and request eligible remote deletion**: For remote-enabled logs, stop the local remote
   log tasks and select `deleteRemoteLog` according to the permanent-removal ownership rules below.

The partition remains absent from metadata and cannot resume serving if storage cleanup fails. Local log
deletion is queued before the remote cleanup call; remote deletion may wait for storage and metadata operations
and does not define when the Admin deletion request succeeds.

##### Offline Broker Recovery

- **Running broker catching up from records**: An explicit removal stops a previously hosted replica and
  enters the standard local/remote cleanup path.
- **Running broker catching up from a snapshot**: A retained topic UUID with omitted old IDs is compared
  against the broker's previous image. Missing replicas are stopped and their local logs are queued for deletion;
  remote cleanup follows the snapshot fallback below.
- **Cold startup without the previous image**: The final metadata image identifies unassigned local logs as
  stray. Existing startup handling moves them aside with a `.stray` suffix, retaining them rather than enqueueing
  normal `.delete` cleanup. This path does not reconstruct historical remote cleanup ownership. This proposal
  adds no durable remote garbage-collection job or object-store scan for such a bootstrap.

#### Producer

Automatic routing away from draining partitions requires an updated producer client that understands
`MetadataResponse` v14 and excludes `IsDraining=true` partitions. Applications using such a client do not need
to change their producer calls. After a metadata refresh, newly partitioned records use only active partitions:

1. Producer sends to draining partition → `NOT_LEADER_OR_FOLLOWER`
2. `NOT_LEADER_OR_FOLLOWER` extends `RetriableException` → producer calls `metadata.requestUpdate()`
3. Metadata refresh returns:
   - **v0–v13**: All retained partitions remain in the list so legacy consumers can read them. These versions
     cannot identify draining partitions, so producers may continue selecting them and receive write errors.
   - **v14**: Draining partitions included with `IsDraining=true`; `ProducerMetadata` excludes them from the producer's cached partition metadata
4. Subsequent sends without an explicit partition use `hash(key) % newActiveCount` or the sticky partitioner.

Step 4 applies to drain-aware producers using v14. Legacy producers must be upgraded for automatic rerouting
during draining; otherwise applications must stop targeting the draining tail or accept retries and delivery
failures until physical removal is reflected in metadata. The same legacy Metadata request serves both
producers and consumers, so the broker cannot safely omit draining partitions only for legacy producers.

Batches already assigned to a draining partition keep their original partition during retries. They are not
repartitioned and may fail after retries or `delivery.timeout.ms` are exhausted. Explicitly targeting a draining
partition also fails. A metadata refresh only changes routing for records whose partition has not yet been selected.

Filtering the writable routing view must not bypass leader-epoch validation or topic-UUID changes. The producer
processes those metadata updates before excluding draining partitions. Responses with older leader epochs do
not replace newer metadata just because a draining partition was excluded from routing. Partition metadata
errors still trigger the normal refresh path. Full and partial updates follow the same rules.

Adaptive unkeyed routing collects load statistics only after queues cover every partition in the current active
set. Queues left over from removed or draining partitions do not count toward that coverage. Existing handling
of missing leaders and broker-availability exclusions remains in effect, and already queued batches retain their
original partitions.

#### Consumer

##### During DRAINING

- Consumer group assignment **still includes** draining partitions
- Consumers fetch and commit offsets normally — draining the remaining data
- No rebalance triggered by entering DRAINING (partition still exists)

##### On REMOVAL

- Fetch returns `UNKNOWN_TOPIC_OR_PARTITION` → metadata refresh → consumer group rebalance
- Assignment updated to exclude removed partitions
- **Manual-assign consumers** must detect the error and update their assignment at the application level

The updated Uniform consumer and Simple share assignors reconcile prior ownership against the current
partition set before retaining assignments or calculating quotas. Both homogeneous and heterogeneous
subscriptions must cover the remaining partitions without assigning removed IDs. Consumer reconciliation
still follows the revoke, acknowledgement, and stable-assignment sequence; an old ownership report during
revocation does not make a removed ID eligible for a new target assignment.

Legacy consumers keep discovery and reads throughout draining. Physical removal additionally requires an
assignor that handles a reduced partition set. Older classic Sticky and CooperativeSticky client binaries
retain removed ownership and must be upgraded before relying on their post-removal rebalances; keeping
legacy Metadata responses complete cannot repair those client-side assignment algorithms.

### Features Integration

#### Consumer Offset Cleanup

When partitions are removed, the group coordinator writes tombstones for committed and pending transactional
offsets. The durable partition ID high watermark identifies previously allocated IDs missing from the current
metadata image. Shard loading and metadata updates reconcile these deleted IDs, and scheduled cleanup retries
failed writes. The same reconciliation covers an ID that was removed and created again before its offsets
were tombstoned: each `OffsetCommitValue` records the `StartLeaderEpoch` that the coordinator's metadata held
for the partition when the commit was written, and an offset recorded for an earlier incarnation is hidden
from OffsetFetch and tombstoned. Legacy records with an expiration timestamp cannot store the incarnation and
expire on their own. If a shard loads before usable metadata is available, reconciliation waits for the first usable
image. An empty image or an unknown topic alone is not evidence of individual partition deletion; UUID checks
respect the recorded topic UUID when one is present, preventing cleanup against a different topic incarnation.
Offsets remain until tombstones replay successfully.
Retention alone is insufficient: offsets for actively subscribed groups may never expire.

#### Offset Commit Attribution

Only the client knows which incarnation an offset was read from. The coordinator knows only the
`StartLeaderEpoch` in its own metadata image, which says what the partition is now, not what the client
consumed. The committed leader epoch carried by `OffsetCommit` (v6+) and `TxnOffsetCommit` (v2+) is the one
piece of the request that identifies the incarnation, so the coordinator uses it wherever it is present.
Let `S` be the `StartLeaderEpoch` of the partition in the coordinator's image and `E` the committed leader
epoch of the request.

| Request | Coordinator action |
|---------|--------------------|
| `E` present and `E < S` | The offset was read from a removed incarnation. The partition is rejected and nothing is written. `OffsetCommit` returns `UNKNOWN_TOPIC_OR_PARTITION`. `TxnOffsetCommit` returns `TRANSACTION_ABORTABLE` in v4 and above, and `UNKNOWN_TOPIC_OR_PARTITION` in v2 and v3. |
| `E` present and `E >= S` | Accepted and recorded with `partitionStartLeaderEpoch = S`. |
| `E` absent | Accepted and recorded with `partitionStartLeaderEpoch = S`. The request does not identify an incarnation, so the offset is attributed to the one in the coordinator's image. |

Other partitions in the same request are unaffected. Both error codes are already part of these RPCs, so no
request or response version changes. A consumer that receives `UNKNOWN_TOPIC_OR_PARTITION` for such a commit
holds a position on a partition that no longer exists; it loses the partition through the normal assignment
reconciliation and resumes the new incarnation from the offsets committed for it, or from `auto.offset.reset`.
A transactional producer aborts the transaction, since the input it consumed has been deleted.

The coordinator's image may lag behind the client. This is resolved when the offset is read or cleaned up
rather than when it is written, using the image of that time:

- A commit for the current incarnation written under a stale image is recorded with a lower
  `partitionStartLeaderEpoch`. It is kept if its committed leader epoch is at least the current
  `StartLeaderEpoch`.
- A commit for a removed incarnation written under a stale image passes the check above. Its recorded
  `partitionStartLeaderEpoch` and committed leader epoch are both below the current `StartLeaderEpoch` once
  the image catches up, so it is hidden from OffsetFetch and tombstoned.

Commits without a leader epoch cannot be attributed reliably. This covers `OffsetCommit` below v6,
`TxnOffsetCommit` below v2, offsets that an application passes to `commitSync`, `commitAsync` or
`sendOffsetsToTransaction` without a leader epoch, and `Admin.alterConsumerGroupOffsets`. Two outcomes
remain possible for them around the recreation of an ID:

- A client that still holds a position on the removed incarnation commits after the coordinator has seen
  the recreation. The offset is attributed to the new incarnation. A consumer resuming from it skips the
  records below that offset, or resets through `auto.offset.reset` if the offset is beyond the new log.
- A client commits for the new incarnation while the coordinator's image still shows the old one. The offset
  is later treated as belonging to the removed incarnation and is tombstoned, and the consumer falls back to
  `auto.offset.reset`.

Both need a commit that races with the removal and recreation of the same ID. Offsets that the Java consumer
commits from its fetch positions carry a leader epoch and are not affected. Operators who recreate removed
IDs for groups that commit without leader epochs should stop those groups, or reset their offsets for the
recreated partitions, after the recreation.

#### Transaction Handling

- In-flight transactions that include a draining partition: data produce is rejected, but COMMIT/ABORT markers bypass the draining write block. Markers retain `acks=all` and `min.insync.replicas`; an unavailable ISR blocks normal removal until transaction completion is safe. An explicit force request can
  override removal safety after the original deadline.
- After a metadata refresh, newly selected producer routing excludes draining partitions. Stale or explicitly addressed transaction requests can still reference them; broker data writes remain rejected while draining.
- `WriteTxnMarkers` to removed partitions: broker returns `UNKNOWN_TOPIC_OR_PARTITION`; transaction coordinator retries until metadata propagates, then drops the partition from the pending set. The metadata retry path converges; force can discard unresolved transactional data.

#### Idempotent Producers

`ProducerStateManager` is per-partition. When the partition is removed and its log deleted, producer state (`.snapshot` files) are deleted as part of `LogManager.asyncDelete()`. No cross-partition impact. A recreated ID starts with a fresh log and empty producer state. A Produce request or transaction marker that was addressed to the removed incarnation and is delayed past the recreation carries no leader epoch and is therefore appended to the new incarnation like any other request for that topic partition; the producer state that would have deduplicated it was deleted with the old log. Reopening before removal retains the existing log and producer state.

#### Share Groups (KIP-932)

Share groups reconcile both assignment/initialization metadata and persisted delivery state:

- The group coordinator removes positively deleted partition IDs from its initializing and initialized sets
  through durable records, retaining whole-topic deletion state. Late initialization callbacks are filtered
  against the current topic UUID and valid IDs; they cannot restore removed IDs or continually trigger new
  rebalance epochs after a shrink has settled.
- `ShareCoordinatorService` schedules tombstones for removed delivery-state entries in `__share_group_state`.
  Shard load and the first usable metadata image reconcile removals whose live notifications were missed.
  Unknown topics, an empty image, and never-allocated IDs do not by themselves prove individual deletion.
- Cleanup changes state and releases its log-pruning fence only when tombstones replay. Failed append and
  rollback preserve retry eligibility. Cold-partition snapshotting also finds removed entries, writes tombstones
  instead of fresh snapshots for them, and allows the coordinator runtime to split large cleanup results across
  log batches, including when all entries were already cold.

Unacknowledged deliveries for removed partitions are abandoned. Retained and draining partitions keep their
delivery state; cleanup does not infer deletion merely from the producer's smaller active partition count.

#### Kafka Streams

Both Streams protocols derive tasks from the remaining source partitions and revoke removed tasks. A heartbeat may report ownership that was previously assigned to that member while revocation is pending. Existing changelog topics may retain extra partitions; they must still cover every active task. Repartition topics keep exact partition counts, and co-partitioned join inputs must still match. Operators must coordinate join input changes and must not shrink application-managed internal topics.

The Streams application reset tool validates that CSV reset-plan keys exactly match the selected current
input partitions before any offset query or seek. Stale or incomplete plans fail without partially moving
consumer positions; a valid plan may still include retained draining input partitions.

#### Kafka Connect / MirrorMaker 2

- **Sink connectors**: retain draining reads; post-removal rebalance requires a shrink-aware consumer assignor
- **Source connectors**: automatic routing during draining requires an updated, drain-aware producer client
- **MirrorMaker 2**: detects partition deletion on source; does NOT propagate to target. Operators must separately delete partitions on target.

#### Remote/Tiered Storage

During DRAINING, remote log copying, retention, and reads continue under their existing rules; previously
written local segments may still be eligible for upload. On permanent removal, remote cleanup is selected by
topic UUID and partition ID:

- For an explicit removal with a valid leader, the replica that was leader immediately before removal requests
  remote deletion. The captured registration includes leadership changes in the same metadata delta; an older
  image's leader is not sufficient to choose the owner. Other replicas stop their tasks without deleting the
  shared remote data.
- A snapshot omission has no captured removal leader. Similarly, explicit forced removal may occur with no
  leader. For these positively identified removals, any previously hosted replica may request idempotent remote
  segment deletion. A concurrent attempt may still report a late terminal-metadata error after the objects
  have already been removed.
- Losing a local replica through ordinary reassignment is not permanent partition removal and must not delete
  the partition's remote data.

`RemoteLogManager.stopPartitions(deleteRemoteLog=true)` cancels remote tasks, publishes segment-deletion
transitions, deletes remote objects, and waits for metadata operations in the existing stop path. This is not a
new independently scheduled cleanup service. Errors are logged after local deletion has been queued and do not
restore the partition or reverse the controller's removal. Remote objects can remain after a failed attempt:
there is no new durable retry queue or cold-bootstrap object-store sweep, and operators may need to reclaim
those objects through existing storage management procedures. Replicas whose local log cleanup reports an
error skip the remote stop call.

#### Log Compaction

Log cleaner continues during DRAINING (keeps log small). On removal, `cleaner.abortCleaning(topicPartition)` stops any in-progress compaction before directory rename.

#### Interactions With Other Systems

| System | Behavior |
|--------|----------|
| CreatePartitions | Reopens retained draining IDs up to the target, then creates the IDs above the retained count; removed IDs are created again as new incarnations |
| AlterPartitionReassignments | Blocked for draining partitions |
| Reassignment verification | Old plans referencing removed partitions report missing current replicas; verification and throttle cleanup can finish |
| DeletePartitions during reassignment | Rejected (`PARTITION_OPERATION_IN_PROGRESS`) |
| DeleteTopics | Allowed; supersedes draining (cancels scheduled removal) |
| ElectLeaders | Allowed for draining partitions |
| Internal topics | Protected; returns `INVALID_REQUEST` |
| Retention policy | Continues running during draining (not paused) |
| Fetch sessions | Incremental fetch returns `UNKNOWN_TOPIC_OR_PARTITION` on removal; client removes partition |
| Static membership (KIP-345) | Partition removal triggers immediate rebalance (metadata change, not member failure) |

### Command Workflows

The workflows below separate request acceptance from asynchronous removal. Admin and command-line
operations use the public interfaces defined later; the controller remains responsible for validating and
committing lifecycle changes.

#### Delete Partitions

1. The caller supplies an absolute tail boundary through `Admin.deletePartitions`. For a new drain it is
   the requested active target. The CLI may derive it from `--delete-partitions`; a force upgrade follows
   the existing-drain boundary rules defined in Public Interfaces.

2. The controller resolves and authorizes each topic, checks the metadata-version gate, rejects internal topics,
   validates the reduced target `Count` and targeted reassignments, and applies mutation quota. `ValidateOnly`
   performs validation without changing metadata. `Count` must leave at least one active partition.

3. For a new drain, the controller prepares one `PartitionDrainingRecord` per targeted tail partition with an absolute
   deadline equal to `now + partition.drain.timeout.ms`, saturated at `Long.MAX_VALUE`, and the topic request's
   `Force` flag (default `false`). Positive timeout arithmetic must never wrap into the negative cancellation
   sentinel. Success means the drain was accepted; it does not mean physical removal completed.

4. The controller stages a topic's drain records before appending them to the bounded request result. If that
   topic fails validation or its records exceed the remaining result capacity, none of its drain records are
   included. Records for topics already accepted in the same request remain intact; an error response for a topic
   must not leave it partially draining.

5. Brokers apply the committed drain state, reject new data writes, and keep serving reads and transaction
   markers. After the minimum interval, the controller removes the eligible tail using the safety rules above.
   Broker log deletion and coordinator state cleanup follow the committed removal.

#### Validate Partition Deletion

1. The caller sets `DeletePartitionsOptions.validateOnly(true)` or the request's `ValidateOnly` field.
2. The controller validates the topic operation without persisting drain records. Successful validation does
   not start a drain, reserve the target, or guarantee that a later mutation will pass against changed metadata.

#### Force Partition Removal

1. The caller sets `DeletePartitionsOptions.force(true)`. For an existing drain, the CLI requires the
   absolute `--partitions <target> --force` form so that partial removal cannot change the intended target.

2. A normal request cannot replace an existing drain. A force request for the same target may upgrade the existing
   drain by writing `Force=true` while preserving every original deadline. It neither restarts nor shortens the
   minimum drain interval. A force request may include additional validated tail partitions; these receive a new
   minimum interval while existing drains retain their deadlines. After partial
   tail removal, force upgrades visit only the actual retained draining IDs for that target. They neither regenerate
   draining records for removed IDs nor infer retained IDs from the size of the partition map.

3. At or after each applicable deadline, the controller may remove the eligible tail without a leader
   confirmation. Force does not bypass tail ordering, authorize data writes to draining partitions, or weaken
   transaction-marker durability; unresolved transactional data may be discarded.

#### Reopen Draining Partitions

1. The caller uses `CreatePartitions` with an active target larger than the current active count. The CLI
   selects this path for a corresponding `--partitions` increase, including targets within the retained count.
2. The controller cancels drains for retained IDs below that target using `DeadlineMs=-1`. Their logs,
   offsets, producer state, and replica assignments remain intact; higher IDs may continue draining.
3. A target above the retained count creates only physically new partitions, with assignments supplied only
   for those new IDs. An ID whose removal has already committed is created again as a new, empty incarnation;
   neither reopening nor recreation can recover its data.

#### Describe Partition Deletion

1. The caller uses `Admin.describeTopics` or `kafka-topics.sh --describe` to inspect retained partitions and
   their draining state. `DescribeTopicPartitions` v1 also supplies the earliest removal timestamp; Metadata
   fallback or topic-ID descriptions may have an unknown deadline.
2. During draining, the physical retained count includes draining IDs while the active count excludes them.
   Reaching the deadline does not prove that removal is safe or complete; normal removal can remain blocked.
3. Committed removal drops the IDs from the metadata image. Controller logs identify safety blockers, and
   the drain gauges report committed pending cardinality. Neither acceptance nor metadata absence guarantees
   that every local file or remote object has already been reclaimed.

#### Delete Topic During Draining

1. The caller issues the existing `DeleteTopics` operation for the topic.

2. `DeleteTopics` supersedes the drain. Replaying `RemoveTopicRecord` discards its deadlines, force overrides and
   leader confirmations; later removal checks skip the absent topic.

### Failure Handling

| Layer | Failure | Client Impact | Recovery |
|-------|---------|:---:|----------|
| Controller RemovePartitionRecord write | Fenced mid-write | None | Automatic — new controller re-schedules |
| ConfirmPartitionDrain request | Lost request or response, controller failover, or a rejected confirmation | None; the partition stays DRAINING | The leader repeats the confirmation at its next periodic evaluation until the controller's record reaches it. A recorded confirmation survives controller failover |
| Broker log rename (asyncDelete step 1) | Disk error | Partition stays absent from metadata; storage cleanup is incomplete | Existing storage-failure handling; restart can quarantine stale logs as `.stray` rather than guarantee deletion |
| Broker log file deletion (step 2) | I/O error | Partition stays absent; files may remain | Deletion uses the configured file-delete delay; errors are logged and remaining `.delete` directories are rediscovered on restart |
| Remote storage deletion | Network/throttling | Partition stays absent; remote objects may remain | Error logging and existing storage management procedures; no new durable retry job |
| Offset tombstone generation | Coordinator unavailable | Stale offsets await cleanup | Reconcile durable removed IDs on load/metadata update and retry tombstone writes |
| Share initialization or delivery cleanup | Append failure, rollback, or missed metadata event | Removed state awaits durable cleanup | Replay-aware retries, load/usable-image reconciliation, and cold delivery-state cleanup with batch splitting |

**Design principle:** Partition removal from metadata is authoritative. Physical storage cleanup is best-effort;
it does not guarantee eventual reclamation after every failure. Cleanup failure cannot recreate the partition.
State that outlives the removal is not inherited if the ID is later created again: it carries a leader epoch
below the `StartLeaderEpoch` of the new incarnation and is discarded on that basis.

## Public Interfaces

The following inventory covers the new interfaces and the changed behavior of existing interfaces.
Protocol fields, defaults, tags, and versions are defined here even when their lifecycle behavior is
also described in Proposed Changes.

| Surface | Interface changes |
|---------|-------------------|
| Command-line tools | `kafka-topics` alteration and describe output; Streams reset `--from-file` validation; reassignment `--verify` handling of removed IDs. Unix and Windows wrappers use the same contracts. |
| Client and controller messages | New DeletePartitions request/response; Metadata request/response v14; DescribeTopicPartitions request/response v1; new ConfirmPartitionDrain request/response. These are all eight changed client and controller message schemas. |
| Existing RPC behavior | CreatePartitions reopening and allocation fencing; draining Produce/Fetch/offset/transaction behavior; reassignment restrictions; consumer, share, and Streams assignment reconciliation; whole-topic deletion and leader election interactions. |
| KRaft metadata | Tagged TopicRecord allocation watermark and recreation leader epoch; tagged PartitionRecord start leader epoch; new PartitionDrainingRecord and RemovePartitionRecord. These are all four changed metadata schemas. |
| Group coordinator records | Tagged OffsetCommitValue partition start leader epoch. |
| Java SDK | Admin deletion overloads, options and results; KafkaAdminClient and ForwardingAdmin implementations; TopicPartitionInfo additions; NewPartitions semantics; TopicConfig constants; new exceptions. |
| Authorization and quotas | Existing topic ALTER permission and controller mutation rate; strict enforcement from DeletePartitions v0, including validation requests. |
| Configuration and metrics | Topic drain interval, broker drain-confirmation interval and metadata-version gate; three controller metrics and standard request metrics for DeletePartitions; existing metric contributions during draining/removal. |

### Command-Line

#### Topic Management

The changes apply to `kafka-topics.sh` and `windows/kafka-topics.bat`.

| Option | Argument / default | Contract |
|--------|--------------------|----------|
| `--delete-partitions` | Required integer; absent by default | New relative deletion count, subtracted from the observed active count. Requires `--alter`, must be positive, must leave at least one active partition, and is mutually exclusive with `--partitions` and `--replica-assignment`. |
| `--partitions` | Existing required integer argument | With `--alter`, selects an absolute active target: decrease starts draining, increase reopens/expands, and an equal active target is a no-op unless force upgrades a retained drain. |
| `--force` | New no-argument flag; default false | Requires `--alter` and a decrease or an existing drain at its active target. Rejects force reopening/expansion and an unchanged fully active topic. Incompatible with `--replica-assignment` for every operation. |
| `--replica-assignment` | Existing full assignment list | An alter must increase the active count. Reopening preserves all retained assignments below the target and supplies exactly the target number of entries; only physically new entries reach CreatePartitions. |

Validation-only deletion is available through Admin/RPC. The topic tool adds no `--validate-only` flag.

`kafka-topics.sh` gains a `--delete-partitions` option under `--alter`:

```
kafka-topics.sh --bootstrap-server localhost:9092 \
    --alter --topic my-topic \
    --delete-partitions 3
```

Delete the last 3 partitions (enters draining state):

```
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --alter --topic orders \
    --delete-partitions 3
Initiated partition deletion for topic 'orders' to target count 7. Removal is asynchronous.
```

Check draining status via describe:

```
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --describe --topic orders
Topic: orders   TopicId: abc123   PartitionCount: 10   ActivePartitionCount: 7   DrainingPartitionCount: 3   ReplicationFactor: 3
  Partition: 0   Leader: 1   Replicas: 1,2,3   Isr: 1,2,3
  ...
  Partition: 7   Leader: 2   Replicas: 2,3,1   Isr: 2,3,1   Draining: true   DrainDeadlineMs: 1784127600000
  Partition: 8   Leader: 3   Replicas: 3,1,2   Isr: 3,1,2   Draining: true   DrainDeadlineMs: 1784127600000
  Partition: 9   Leader: 1   Replicas: 1,2,3   Isr: 1,2,3   Draining: true   DrainDeadlineMs: 1784127600000
```

Set the minimum interval to zero to make removal eligible without a consumer-drain wait. Normal deletion
still requires the leader's transaction-safety confirmation:

```bash
bin/kafka-configs.sh --bootstrap-server localhost:9092 \
    --entity-type topics --entity-name orders \
    --alter --add-config partition.drain.timeout.ms=0
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --alter --topic orders --delete-partitions 3
```

To explicitly bypass transaction safety after the deadline, pass `--force`. An absolute target also upgrades
an existing drain for the same target while preserving its original deadline:

```bash
# For ten active partitions with no drain in progress:
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --alter --topic orders --delete-partitions 3 --force
# Absolute target form; also upgrades an existing drain to seven active partitions:
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --alter --topic orders --partitions 7 --force
```

`--partitions` specifies the active target count. For five retained partitions with IDs 3 and 4 draining:

| Request | Behavior |
|---------|----------|
| `--partitions 4` | Reopen retained partition 3 with CreatePartitions |
| `--partitions 5` | Reopen retained partitions 3 and 4 with CreatePartitions |
| `--partitions 3` | No mutation; the requested active count already exists |
| `--partitions 3 --force` | Upgrade the existing drain without resetting its deadlines |
| `--partitions 4 --force` | Reject: force cannot reopen partitions |
| `--delete-partitions 1` | Request an active target of two; existing-drain conflicts remain controller-validated |
| `--delete-partitions 1 --force` | Reject: an existing drain requires an absolute force target |

`--delete-partitions N` subtracts N from the active count. Combining that relative form with `--force` when a
drain is already in progress is ambiguous after partial removal, so it is rejected before mutation. Operators
must use `--partitions <target> --force` for an existing drain.

`--delete-partitions` and `--partitions` are mutually exclusive. Relative deletion also rejects
`--replica-assignment`, and an absolute decrease rejects an assignment that would otherwise be ignored.
When reopening or expanding a topic that has draining partitions, a supplied full replica assignment must have
exactly the target number of entries and preserve the replicas of every retained partition below the target.
Only entries beyond the physical retained count are sent as new partition assignments.

With a topic pattern, the CLI completes the count, force, and reopening-assignment checks for every matched
topic before submitting mutations. It disables automatic quota retries for deletion and prints initiation only
after the Admin future succeeds, including for zero-timeout or forced deletion. This confirms acceptance, not completed removal.

Describe keeps `PartitionCount` as the physical retained count and adds `ActivePartitionCount` and
`DrainingPartitionCount` only when draining partitions exist. A draining partition reports `Draining: true`
and `DrainDeadlineMs` in epoch milliseconds, or `unknown` if unavailable. Describing by topic ID uses this
unknown form. Controller logs explain transaction-safety blockers.

For a topic with ten active partitions, local validation reports errors such as:

```text
$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --delete-partitions 0
Error while executing topic command : --delete-partitions must be a positive integer

$ bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --delete-partitions 10
Error while executing topic command : Cannot delete 10 partitions from topic 'orders' which only has 10 active partitions
```

`--delete-partitions` specifies a number to subtract from the active count; `--partitions` specifies an
absolute active target and may decrease, reopen, or expand the topic as described above.

For a topic pattern, preflight validation completes for every matched topic before any mutation is sent.
This does not make the multi-topic operation atomic: the tool submits planned increases first and planned
deletions second, and individual Admin topic futures may still fail. Force is a transaction-safety override
for deletion; the reset tool's existing `--force` below has a different meaning.

#### Streams Application Reset

The changes apply to `kafka-streams-application-reset.sh` and its Windows `.bat` wrapper. The existing
CSV format remains `topic,partition,offset`; `--input-topics`, `--from-file`, and `--dry-run` retain their
existing syntax. The `--from-file` help becomes:

```text
Reset offsets to values defined in CSV file. The plan must contain offsets for exactly the current partitions of the input topics.
```

When resetting a non-empty input selection, the CSV key set must equal the selected input topic
partitions discovered from current consumer metadata.
Retained draining partitions remain part of that set; already removed, missing, or unrelated partition IDs
make the plan invalid. Equality is checked before querying beginning/end offsets or seeking any input
partition, and before the later intermediate-partition seeks and offset commit. The mismatch exception is
`IllegalArgumentException` with the following diagnostic format (set element order is unspecified):

```text
Reset plan must contain offsets for exactly the current input partitions. Missing partitions: [...]; unexpected partitions: [...]
```

The command reports failure through its existing error path. Rejection prevents a partial offset reset;
the existing reset-tool `--force` may already have removed active group members before plan validation.
A valid plan keeps the existing offset-range validation/clamping and dry-run behavior.
Existing no-input/no-current-partition paths still skip input resetting and need not read or validate a CSV.

#### Partition Reassignment Verification

The changes apply to `kafka-reassign-partitions.sh --verify` and its Windows `.bat` wrapper. Existing options
and reassignment JSON fields are retained. When a plan references a removed partition, verification matches
actual partition IDs from the topic description, rather than treating the ID as a list index.

An absent ID has an empty current replica set and no active reassignment; its verification state is terminal,
but it is reported as a replica-set mismatch rather than a successful match. For example:

```text
There is no active reassignment of partition orders-9, but replica set is  rather than 1,2,3.
```

A deleted whole topic follows the same missing-partition result. Verification continues for the rest of the
plan. Existing throttle cleanup remains eligible when no partition reassignments or replica moves remain
and `--preserve-throttles` is absent. An absent ID is not recreated or reassigned by verification.

### Protocol Changes

| API | Key | Request versions | Response versions | Flexible versions | Change |
|-----|----:|------------------|-------------------|-------------------|--------|
| DeletePartitions | 94 | New `0` | New `0` | `0+` | New forwarded topic mutation. |
| Metadata | 3 | `0-13` → `0-14` | `0-13` → `0-14` | `9+` | Partition response adds IsDraining in v14; no new request fields. |
| DescribeTopicPartitions | 75 | `0` → `0-1` | `0` → `0-1` | `0+` | Partition response adds state and earliest removal deadline in v1; no new request fields. |
| ConfirmPartitionDrain | 95 | New `0` | New `0` | `0+` | New broker-to-controller RPC on the controller listener; the leader confirms that draining partitions are safe to remove. |

#### DeletePartitions (API Key 94)

The API is registered as `ApiKeys.DELETE_PARTITIONS`, with `clusterAction=false` and `forwardable=true`.
It accepts requests on broker and controller listeners; brokers forward them to the active controller.
ApiVersions discovery advertises the supported RPC version, while effective use is independently gated
by the cluster metadata version.

`Topics.Name` is the keyed request entry. Duplicate topic names produce one `INVALID_REQUEST` result
for that name before authorization/mutation; other names may still proceed. Results are per topic, with
independent success or failure, and `Results.Name` is not a keyed response collection field. A topic error
must not leave a partial set of its drain records, while other accepted topics remain valid.

`Count` is an absolute tail boundary: retained partition IDs greater than or equal to it are targeted.
For a new drain this produces the requested active count. The request requires `0 < Count < retainedCount`
and a valid contiguous retained prefix; `retainedCount` includes draining IDs. A forced request may upgrade
only a subset of an existing drain and does not cancel any other drain or guarantee that the active count
becomes `Count`. For retained IDs 0–4 with 3 and 4 draining, `Count=4, Force=true` upgrades only ID 4 and
leaves ID 3 draining; active count stays three. Use CreatePartitions to reopen retained partitions.
The CLI applies stricter validation and rejects force targets above its observed active count.

`TimeoutMs` bounds request acceptance, separately from the topic's minimum drain interval. `ValidateOnly`
defaults to false and validates without persisting records; it still evaluates mutation quota. `Force`
defaults to false and bypasses transaction-safety confirmation only after each applicable deadline, retaining
tail ordering and transaction-marker durability. Success confirms acceptance/validation, never completed
removal or storage reclamation. Client throttling applies to v0 responses using `ThrottleTimeMs`.
Already-forced retained IDs keep their existing state without generating another drain record. A repeated
force request can therefore succeed without a new metadata append, while still evaluating quota for its
targeted retained tail.

##### DeletePartitionsRequest (v0)

```json
{
  "apiKey": 94,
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
          "about": "The absolute tail boundary. Retained partition IDs greater than or equal to Count are targeted; force does not cancel other drains."
        },
        {
          "name": "Force",
          "type": "bool",
          "versions": "0+",
          "taggedVersions": "0+",
          "tag": 0,
          "default": "false",
          "about": "If true, remove draining partitions after the deadline even when transactions are pending."
        }
      ]
    },
    {
      "name": "TimeoutMs",
      "type": "int32",
      "versions": "0+",
      "about": "The time in ms to wait for controller acceptance, separately from the minimum drain interval."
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
  "apiKey": 94,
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

#### MetadataResponse (v13 → v14)

New field under `MetadataResponsePartition`:

```json
{
  "name": "IsDraining",
  "type": "bool",
  "versions": "14+",
  "default": "false",
  "ignorable": true,
  "about": "True if this partition is draining and eligible for removal after its deadline and transaction safety checks. Draining partitions do not accept produce requests."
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
    "name": "IsDraining",
    "type": "bool",
    "versions": "1+",
    "default": "false",
    "ignorable": true,
    "about": "True if this partition is in the draining state."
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

`DescribeTopicPartitionsRequest` validVersions bumped from `"0"` to `"0-1"`. No new request fields.

#### ConfirmPartitionDrain (API Key 95)

A new RPC that a broker sends to the active controller on the controller listener. It requires
`CLUSTER_ACTION` on the cluster resource, like the other broker-to-controller RPCs. BrokerHeartbeat is
unchanged.

**Request:**

```json
{
  "apiKey": 95,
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
  "apiKey": 95,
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

A request lists only partitions that the leader considers safe to remove. A leader evaluates a partition as
safe when all of these hold:

- The topic UUID and leadership match; the drain write fence is installed and leader/partition epochs
  match the fully applied metadata registration.
- The local leader log is available, no ISR update is in flight, and the current ISR meets the effective
  `min.insync.replicas` requirement.
- There is no first unstable offset, including unresolved transactions or an unreplicated completion
  marker, and the high watermark equals the log end offset.

The controller rejects the whole request with `STALE_BROKER_EPOCH` when the broker epoch is not current.
It answers each partition separately:

| Error | Condition |
|-------|-----------|
| `NONE` | The confirmation is recorded, or was already recorded for this partition epoch. Repeating a confirmation writes no further record. |
| `UNKNOWN_TOPIC_ID`, `UNKNOWN_TOPIC_OR_PARTITION` | The topic or partition does not exist, for example because it has already been removed. |
| `NOT_CONTROLLER` | The leader or partition epoch in the request is newer than the controller's. |
| `FENCED_LEADER_EPOCH` | The leader epoch in the request is older than the current one. |
| `INVALID_UPDATE_VERSION` | The partition epoch in the request is older than the current one, or `MetadataOffset` precedes the record that started the current drain. |
| `INVALID_REQUEST` | The requesting broker is not the partition's leader, or the partition is not draining. |

These reuse existing error codes. The broker does not act on an individual error: its next periodic
evaluation uses newer metadata and sends a confirmation again if one is still needed. Describe responses
continue to expose only `IsDraining` and `DrainDeadlineMs`; they add no confirmation or blocker field.

#### Existing RPC Semantics

The following schemas and API versions are unchanged. Their behavior on draining or removed partitions
is part of this proposal's interface contract.

##### CreatePartitions

CreatePartitions uses an absolute **active** target. With five retained IDs and IDs 3 and 4 draining, target
four cancels ID 3's drain, preserving its log, offsets, producer state, and replica assignment. Target five
reopens both. The controller writes cancellation records with `DeadlineMs=-1`; force state is cleared.

Explicit assignments cover only `max(0, target - retainedCount)` physically new partitions, in ID order.
The request may have an empty assignment list when it only reopens retained partitions. Targets that do
not increase the active count return `INVALID_PARTITIONS`. Controller mutation quota is charged by
`target - activeCount`, including reopened partitions. Expanding across an individual tail ID that has been
permanently removed creates that ID again as a new, empty incarnation; this RPC cannot restore deleted data.

##### Data, Coordination, and Lifecycle RPCs

| RPC surface | During draining | After committed removal / interaction |
|-------------|-----------------|---------------------------------------|
| Produce | Reject new application data with `NOT_LEADER_OR_FOLLOWER`; already-appended data keeps its normal acknowledgement path. | Existing unknown-partition error paths apply. Updated routing affects newly selected partitions; assigned batches and explicit IDs retain their selected partition and may fail. |
| Fetch, ListOffsets | Retained draining partitions remain discoverable and readable under existing isolation and retention rules; follower replication continues. | Brokers stop serving removed replicas through the existing unknown-partition paths, including incremental fetch sessions. |
| WriteTxnMarkers | Coordinator transaction markers bypass the drain data-write fence and retain `acks=all` and normal minimum-ISR requirements. | A removed ID returns the existing unknown-partition error; transaction-coordinator metadata retries converge. Force may discard unresolved data. |
| OffsetCommit, TxnOffsetCommit, OffsetFetch | Existing commit/fetch semantics continue for retained draining IDs. | Committed and pending transactional offsets are removed only when durable cleanup tombstones replay. A commit whose committed leader epoch is below the partition's `StartLeaderEpoch` is rejected as described in Offset Commit Attribution; other coordinator validation and errors remain. No new cleanup-completion field or instantaneous disappearance is promised. |
| AlterPartitionReassignments | Return `PARTITION_OPERATION_IN_PROGRESS` for a targeted draining ID, including reassignment cancellation requests. Conversely, DeletePartitions rejects targeted in-progress reassignments. | Removed IDs use the existing unknown-partition error. Retained active partitions remain eligible for normal reassignment. |
| JoinGroup, SyncGroup, ConsumerGroupHeartbeat | Assignment includes retained draining partitions. Classic client assignors and server assignors must reconcile the current retained set. | Removed ownership is revoked and no longer appears in new target assignments. Existing revoke/acknowledgement sequencing remains; older classic Sticky/CooperativeSticky clients need the compatibility upgrade. |
| ShareGroupHeartbeat | Retained draining IDs remain assignable; initialization and assignment state use current topic identity. | Durable initialization cleanup and assignment reconciliation remove deleted IDs, fence late callbacks, and avoid repeated rebalances after convergence. |
| ShareFetch, ShareAcknowledge, share-state RPCs | Existing schemas, reads, acknowledgement rules, and error codes remain. | Delivery-state cleanup is durable and replay ordered; removed unacknowledged deliveries are abandoned. No new deletion status field or dedicated share error is added. |
| StreamsGroupHeartbeat | Existing task assignment follows retained source inputs; changelogs may have surplus partitions, while repartition/join counts stay constrained. | Removed source tasks are revoked through existing reconciliation. Previously assigned ownership may still be reported while revocation is pending. |
| DeleteTopics | Existing whole-topic deletion supersedes every drain, clearing deadlines, force overrides, and leader confirmations. | Uses RemoveTopicRecord and the existing topic deletion contract, rather than individual partition completion accounting. |
| ElectLeaders | Leader election remains allowed for retained draining partitions. | Removal leaves no replica eligible for election; existing absent-partition behavior applies. |

#### Authorization and Mutation Quotas

DeletePartitions requires the existing `ALTER` ACL operation on each topic, not the `DELETE` operation.
Unauthorized topics return `TOPIC_AUTHORIZATION_FAILED`; authorized topics in the same request may proceed.
Internal topics return `INVALID_REQUEST` even for an otherwise authorized caller. No ACL resource or
operation type is added.

The existing `controller_mutation_rate` quota charges the number of targeted retained tail partitions,
including force-upgrade validation. Strict enforcement starts at DeletePartitions v0: exhausted quota
returns `THROTTLING_QUOTA_EXCEEDED` with `ThrottleTimeMs`, rather than admitting the mutation permissively.
Validate-only requests perform the same quota evaluation before their generated records are discarded.
Admin retries and the CLI's opt-out are specified in their respective interface sections.
Quota settings continue to use the existing AlterClientQuotas and DescribeClientQuotas interfaces; no new
quota key is introduced.

#### Cluster Metadata Records

| Record | Type ID | Valid versions | Flexible versions | Format change |
|--------|--------:|----------------|-------------------|---------------|
| TopicRecord | 2 | Unchanged `0` | `0+` | Add allocation watermark as tag 0 and recreation leader epoch as tag 1. |
| PartitionRecord | 3 | Unchanged `0-2` | `0+` | Add start leader epoch as tag 3. |
| PartitionDrainingRecord | 29 | New `0` | `0+` | Persist drain deadline/cancellation, tagged force override and tagged leader confirmation. |
| RemovePartitionRecord | 30 | New `0` | `0+` | Permanently remove one partition. |

##### TopicRecord

`TopicRecord` gains two tagged int32 fields, both defaulting to 0. `PartitionIdHighWatermark` records which IDs have been allocated: replay infers it from partition creation records, and snapshots preserve it explicitly when the highest IDs have been removed. `RecreationLeaderEpoch` is the start leader epoch for a recreated ID: replay raises it to the removed partition's leader epoch plus one on every `RemovePartitionRecord`, and snapshots preserve it explicitly because the removed partitions are no longer present.

```json
{
  "apiKey": 2,
  "type": "metadata",
  "name": "TopicRecord",
  "validVersions": "0",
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
      "name": "PartitionIdHighWatermark",
      "type": "int32",
      "versions": "0+",
      "taggedVersions": "0+",
      "tag": 0,
      "default": "0",
      "about": "Highest allocated partition ID plus one. Snapshots preserve this after partition removal to identify removed partition IDs."
    },
    {
      "name": "RecreationLeaderEpoch",
      "type": "int32",
      "versions": "0+",
      "taggedVersions": "0+",
      "tag": 1,
      "default": "0",
      "about": "The start leader epoch assigned to a recreated partition ID: one more than the highest leader epoch of any partition removed from this topic."
    }
  ]
}
```

##### PartitionRecord

`PartitionRecord` gains the tagged int32 field `StartLeaderEpoch` (tag 3, default 0) in all versions. It is
the first leader epoch of the partition incarnation and is non-zero only for a partition ID that was created
again after removal. `PartitionChangeRecord` never changes it.

```json
{
  "name": "StartLeaderEpoch",
  "type": "int32",
  "versions": "0+",
  "taggedVersions": "0+",
  "tag": 3,
  "default": "0",
  "about": "The first leader epoch of this partition incarnation. It is non-zero only when the partition ID was recreated after removal; replica logs, offsets and share state from an earlier leader epoch belong to a removed incarnation."
}
```

##### OffsetCommitValue

The group coordinator record `OffsetCommitValue` gains the tagged int32 field `partitionStartLeaderEpoch`
(tag 1, default 0) in version 4 and above: the `StartLeaderEpoch` that the coordinator's metadata image held
for the partition when the commit was written. It is the coordinator's view rather than the client's, so
readers combine it with the committed leader epoch as described in Offset Commit Attribution.

##### PartitionDrainingRecord (Record ID 29)

Written per partition when `DeletePartitionsRequest` is accepted. A non-negative `DeadlineMs` starts draining; `DeadlineMs=-1` cancels draining when `CreatePartitions` reopens a partition before removal. The cancellation is replayed and snapshotted as active state. The tagged `Force` flag defaults to `false`,
survives replay and snapshots, and is cleared by cancellation or removal.

```json
{
  "apiKey": 29,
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
      "name": "Force",
      "type": "bool",
      "versions": "0+",
      "taggedVersions": "0+",
      "tag": 0,
      "default": "false",
      "about": "Whether removal may bypass transaction safety checks."
    },
    {
      "name": "ConfirmedPartitionEpoch",
      "type": "int32",
      "versions": "0+",
      "taggedVersions": "0+",
      "tag": 1,
      "default": "-1",
      "about": "The partition epoch at which the leader confirmed that removal is safe, or -1 if the current drain has no confirmation."
    }
  ]
}
```

##### RemovePartitionRecord (Record ID 30)

Written by the controller once the earliest removal time is reached and either transaction safety is confirmed
or an explicit force override applies. Permanently removes the partition from all metadata images.

```json
{
  "apiKey": 30,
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
    }
  ]
}
```

#### Error Codes

| Code | Name | Retriable | Returned By | Condition |
|:----:|------|:---------:|-------------|-----------|
| 3 | `UNKNOWN_TOPIC_OR_PARTITION` | Yes | `DeletePartitions`, `Produce`, `Fetch` | Topic does not exist, or partition removed |
| 3 | `UNKNOWN_TOPIC_OR_PARTITION` | Yes | `OffsetCommit`, `TxnOffsetCommit` v2–v3 | Committed leader epoch is below the partition's `StartLeaderEpoch`: the offset belongs to a removed incarnation |
| 120 | `TRANSACTION_ABORTABLE` | No | `TxnOffsetCommit` v4+ | Committed leader epoch is below the partition's `StartLeaderEpoch`: the offset belongs to a removed incarnation |
| 6 | `NOT_LEADER_OR_FOLLOWER` | Yes | `Produce` | Produce request targets a draining partition |
| 29 | `TOPIC_AUTHORIZATION_FAILED` | No | `DeletePartitions` | Caller lacks ALTER permission on topic |
| 37 | `INVALID_PARTITIONS` | No | `CreatePartitions` | Target does not increase the active count |
| 35 | `UNSUPPORTED_VERSION` | No | `DeletePartitions` | MetadataVersion < IBP_4_4_IV2 |
| 42 | `INVALID_REQUEST` | No | `DeletePartitions` | Topic is internal (`__consumer_offsets`, `__transaction_state`, etc.), or the request repeats a topic name |
| 89 | `THROTTLING_QUOTA_EXCEEDED` | Yes | `DeletePartitions` | Controller mutation quota exhausted |
| 136 | `PARTITION_OPERATION_IN_PROGRESS` | No | `DeletePartitions`, `AlterPartitionReassignments` | Conflicting existing drain or targeted reassignment, including a reassignment cancellation targeting a draining ID; force may upgrade selected retained drains |
| 137 | `INVALID_DELETE_PARTITION_COUNT` | No | `DeletePartitions` | Absolute `Count <= 0`, `Count >= retainedCount`, or the retained prefix is invalid; retained count includes draining IDs |

New exception classes:

```java
package org.apache.kafka.common.errors;

public class PartitionOperationInProgressException extends ApiException {
    public PartitionOperationInProgressException(String message);
    public PartitionOperationInProgressException(String message, Throwable cause);
}

public class InvalidDeletePartitionCountException extends ApiException {
    public InvalidDeletePartitionCountException(String message);
    public InvalidDeletePartitionCountException(String message, Throwable cause);
}
```

Both new exception classes extend `ApiException` and are non-retriable. Standard Kafka transport,
timeout, controller-leadership, and authorization errors retain their existing handling; the table lists
the operation-specific cases rather than redefining every common RPC failure.

### Admin Client

The supported Java interfaces below are in the existing public client packages. Class excerpts list
public API signatures with method bodies omitted. The Admin API takes absolute tail boundaries; the
DeletePartitions RPC section defines their effect on new and existing drains.

#### Admin Deletion Methods

The one-argument overload is a default convenience method; the two-argument overload is abstract:

```java
default DeletePartitionsResult deletePartitions(Map<String, Integer> partitionCounts);
DeletePartitionsResult deletePartitions(Map<String, Integer> partitionCounts,
                                       DeletePartitionsOptions options);
```

#### DeletePartitionsOptions

```java
package org.apache.kafka.clients.admin;

public class DeletePartitionsOptions extends AbstractOptions<DeletePartitionsOptions> {
    public DeletePartitionsOptions();
    public boolean validateOnly();
    public DeletePartitionsOptions validateOnly(boolean validateOnly);
    public boolean force();
    public DeletePartitionsOptions force(boolean force);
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

The inherited timeout defaults to `null`, selecting the Admin default API timeout.
`DeletePartitionsOptions` provides the following options in addition to that timeout:

| Setter | Getter | Default | Behavior |
|--------|--------|---------|----------|
| `validateOnly(boolean)` | `validateOnly()` | `false` | Validate without persisting drain records |
| `force(boolean)` | `force()` | `false` | Set each requested topic's tagged `Force` field |
| `retryOnQuotaViolation(boolean)` | `shouldRetryOnQuotaViolation()` | `true` | Retry throttled topics until the original operation deadline |

For example, reducing a ten-partition topic to seven with the explicit transaction-safety override is:

```java
admin.deletePartitions(Map.of("orders", 7), new DeletePartitionsOptions().force(true)).all().get();
```

Null and empty topic names fail their individual futures with `InvalidTopicException` before serialization;
valid topics in the same call are still submitted. Quota retries include only throttled topics, preserve the
force and validation flags captured at invocation, and keep the original absolute operation deadline.
Successful and permanently failed topics are not resubmitted. When quota retries are disabled, the future
fails with `ThrottlingQuotaExceededException` carrying the server's throttle duration. If the deadline expires
during quota retries, the exception retains the remaining throttle duration.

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

The result's `values()` and `all()` futures complete when the controller accepts the drain or force upgrade
and commits any required metadata records, or completes validation for `validateOnly(true)`. They do not wait for the deadline, transaction
completion, removal, or storage cleanup. Without force, a drain can remain pending indefinitely when the
controller cannot obtain a confirmation from its current leader. With force, the configured minimum interval
still applies, and unresolved transactional data may be discarded.
An already-forced retained target can be accepted without generating additional records, as specified in
the RPC contract.

#### Admin Implementations and ForwardingAdmin

`KafkaAdminClient` implements the two-argument method, and `ForwardingAdmin` adds the same public override:

```java
public DeletePartitionsResult deletePartitions(
    Map<String, Integer> partitionCounts,
    DeletePartitionsOptions options);
```

`ForwardingAdmin` delegates the call to its underlying Admin. Its inherited one-argument convenience
method reaches that override. `AdminClient` inherits the new Admin surface; applications continue to use
Admin as their primary interface. Custom Admin implementor compatibility is described in the migration plan.

#### Partition Descriptions

`TopicPartitionInfo` adds the following constructor and accessors:

```java
public TopicPartitionInfo(int partition, Node leader,
                          List<Node> replicas, List<Node> isr,
                          List<Node> elr, List<Node> lastKnownElr,
                          boolean isDraining, long drainDeadlineMs);
public boolean isDraining();
public OptionalLong drainDeadlineMs();
```

The existing four- and six-argument constructors remain available and default to `isDraining=false` with an
unknown deadline. The four-argument constructor continues to represent unavailable ELR information as null.
The six- and eight-argument constructors also tolerate null ELR lists, preserving unavailable information.
A negative constructor deadline denotes unavailable information; the protocol sentinel is `-1`. Equality and hash codes include draining
state and deadline, and string output includes them when present.

`Admin.describeTopics()` preserves draining state and the earliest removal timestamp from
DescribeTopicPartitions v1 responses, including across pages. Descriptions by topic ID and the Metadata API
fallback preserve `IsDraining` when the negotiated Metadata version supplies it, but return
`OptionalLong.empty()` for the deadline because Metadata has no deadline field. Protocol versions without
these fields report the active/unknown defaults. An empty deadline does not imply that a draining partition
is ready for removal; even a known deadline is only the earliest removal time.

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
Reopened partitions retain their logs, offsets, producer state, and replica assignments. Partitions above the
target continue draining. An increase above the retained count also creates physically new partitions, provided
any previously removed ID among them being created again as a new, empty incarnation.

For `NewPartitions.increaseTo(totalCount, newAssignments)`, assignments apply only to physically new
partitions. The required list length is `Math.max(0, totalCount - retainedCount)`, where the retained count
includes draining partitions. A request that only reopens retained partitions can use the no-assignment
overload or an empty assignment list. A target that does not increase the active count fails with
`InvalidPartitionsException`.

### Configuration

#### Topic Configuration

| Config | Type | Default | Valid Values | Description |
|--------|------|---------|--------------|-------------|
| `partition.drain.timeout.ms` | long | 3600000 (1 hour) | >= 0 | Minimum time after marking tail partitions as draining before removal is eligible. Consumers can read while producers cannot write. A value of 0 removes the minimum wait but still requires transaction safety unless force is explicit. Config is only read at the time `DeletePartitionsRequest` is processed; changing it after draining starts has no effect on the existing deadline. |

The setting is a dynamic topic configuration of type LONG, minimum 0, importance MEDIUM, with default
3,600,000 ms. It can be set through the existing CreateTopics, AlterConfigs, or IncrementalAlterConfigs
topic configuration fields and `kafka-configs`; DescribeConfigs exposes it through the existing topic
config surface. No new broker-default synonym is introduced. Changes affect later drain requests, not
deadlines already recorded.

`TopicConfig` adds the following public constants in `org.apache.kafka.common.config`:

```java
public static final String PARTITION_DRAIN_TIMEOUT_MS_CONFIG = "partition.drain.timeout.ms";
public static final long PARTITION_DRAIN_TIMEOUT_MS_DEFAULT = 3600000L;
public static final String PARTITION_DRAIN_TIMEOUT_MS_DOC =
    "The time in milliseconds to wait " +
    "after marking tail partitions as draining before they become eligible for removal. " +
    "Consumers can continue to read while new application writes are rejected. " +
    "Removal waits for pending transactions and their completion markers unless force is explicitly enabled. " +
    "Transaction markers retain their normal acknowledgement and min.insync.replicas requirements. " +
    "A value of 0 skips the consumer grace period but does not bypass transaction safety.";
```

The existing `delete.topic.enable` switch applies to DeleteTopics. DeletePartitions does not consult that
switch: its acceptance is governed by the metadata-version gate, topic ALTER authorization, and operation
validation. This proposal adds no separate partition-deletion enablement switch.

#### Broker Configuration

| Config | Type | Default | Valid Values | Description |
|--------|------|---------|--------------|-------------|
| `partition.drain.confirmation.interval.ms` | long | 2000 (2 seconds) | >= 1 | Interval at which a broker evaluates the draining partitions that it leads and that the controller has not yet recorded as safe to remove, and confirms the safe ones with `ConfirmPartitionDrain`. |

The setting is a read-only broker configuration of type LONG, minimum 1, importance LOW; changing it requires
a broker restart. It bounds two delays: how soon after becoming safe a partition is confirmed, and how soon a
lost or rejected confirmation is sent again. It does not affect the drain deadline, and a partition that was
confirmed before its deadline is removed without waiting for another evaluation. Confirmed and forced
partitions are not evaluated, so the cost of a short interval is limited to partitions that are still blocked.

`ReplicationConfigs` in `org.apache.kafka.server.config` adds:

```java
public static final String PARTITION_DRAIN_CONFIRMATION_INTERVAL_MS_CONFIG = "partition.drain.confirmation.interval.ms";
public static final long PARTITION_DRAIN_CONFIRMATION_INTERVAL_MS_DEFAULT = 2000L;
```

#### MetadataVersion

```java
// Add support for partition deletion (DeletePartitions API, PartitionDrainingRecord, RemovePartitionRecord).
IBP_4_4_IV2(33, "4.4", "IV2", true);
```

Feature gate method:

```java
public boolean isDeletePartitionsSupported() {
    return this.isAtLeast(IBP_4_4_IV2);
}
```

The `true` flag indicates metadata format changed (new record types).

### Metrics

#### New Controller Metrics

| Name | Type | MBean | Description |
|------|------|-------|-------------|
| `DrainingPartitionCount` | Gauge | `kafka.controller:type=KafkaController,name=DrainingPartitionCount` | Number of partitions currently in DRAINING state across all topics on the active controller; zero on standby controllers or while leadership is unknown. |
| `PendingDrainRemovals` | Gauge | `kafka.controller:type=KafkaController,name=PendingDrainRemovals` | Number of DRAINING partitions awaiting committed removal, including those waiting for their deadline, transaction safety, or metadata commit. Has the same current cardinality and controller scope as DrainingPartitionCount. |
| `DrainCompletedTotal` | Meter | `kafka.controller:type=KafkaController,name=DrainCompletedTotal` | Process-local cumulative count of committed individual partition removals observed while this controller is active, including forced removals. |

Controller scope follows the metadata loader's leadership notifications at publication time. Standby
controllers keep the committed drain state current, so both gauges restore that state on activation
without waiting for another metadata update. Drain cancellation and whole-topic deletion clear the
corresponding pending state without incrementing `DrainCompletedTotal`. Each explicit
`RemovePartitionRecord` that removes a present partition increments the meter when published while
active, even when its drain record or a subsequent whole-topic deletion is coalesced into the same
publication. Repeated removal of an already absent partition does not increment it.

Snapshots and publisher initialization set the gauges without reconstructing historical completions.
The meter retains its count across leadership changes in the same process, but does not count removals
observed while standby or backfill them on activation. Restarting the process resets the meter; after
failover, the new active controller continues its own process-local count. It is not a durable
cluster-wide completion total.

#### Standard Request Metrics

Registering DeletePartitions also exposes the existing request metric families with `request=DeletePartitions`.
Their names are the standard names below, rather than new metric names prefixed with DeletePartitions.
Meters/histograms follow the standard request-metric registration lifecycle; errors are tagged by Kafka
error name, and request-rate meters additionally include the negotiated version.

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
| `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic={topic}` | Draining IDs accept no new application writes; active IDs continue contributing. The topic rate does not necessarily become zero, and existing meter counts are retained. | Removed IDs produce no further data; surviving partitions continue contributing. |
| `kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec,topic={topic}` | Consumer reads continue, including draining IDs. | Removed IDs stop contributing; surviving partitions and existing meter history remain. |
| `kafka.server:type=ReplicaManager,name=PartitionCount` | Includes locally retained draining replicas. | Removed local replicas leave the count. |
| `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` | May include draining local leaders with an incomplete ISR. | Removed replicas leave the count. |
| `kafka.controller:type=KafkaController,name=GlobalPartitionCount` | Includes committed retained draining partitions. | Committed removals and snapshot reconciliation exclude removed IDs after publication. |
| `kafka.server:type=FetcherLagMetrics,name=ConsumerLag,clientId={clientId},topic={topic},partition={partition}` | Broker replica fetcher lag continues to be tracked. | The stopped replica fetcher's partition metric is deregistered. |

The last row is a broker fetcher metric. Consumer-client lag metrics retain their existing lifecycle and
are not renamed by this proposal.

## Compatibility, Deprecation, and Migration Plan

### Release Phases

| Phase | MetadataVersion | Stability | Enablement |
|-------|----------------|-----------|------------|
| Early Access | IBP_4_4_IV2 (unstable) | `unstable.feature.versions.enable=true` required | Explicit opt-in. Not for production. |
| General Availability | Future IBP (stable) | Stable, no flags needed | Enabled by default at target MetadataVersion. |

### Compatibility Matrix

| Component | Version Requirement | Notes |
|-----------|-------------------|-------|
| Controller | IBP_4_4_IV2+ | Must support PartitionDrainingRecord, RemovePartitionRecord and the ConfirmPartitionDrain RPC |
| Brokers | IBP_4_4_IV2+ | Must support draining state in metadata image and send ConfirmPartitionDrain for the partitions they lead |
| Admin Client (caller) | 4.4+ | Must support DeletePartitions API key 94 |
| Producers | Drain-aware client using Metadata v14 for automatic rerouting | Legacy clients can still select draining IDs and fail delivery; upgrade before relying on transparent rerouting. |
| Consumers (group) | Any version for draining reads; shrink-aware assignor for removal | Older classic Sticky/CooperativeSticky clients require an upgrade to revoke removed ownership correctly. |
| Consumers (manual assign) | Any version | Application must handle `UNKNOWN_TOPIC_OR_PARTITION` and update assignment. |
| Kafka Streams | Updated clients/coordinator | Surplus changelog partitions accepted; repartition and join input counts remain constrained. |
| Kafka Connect | Drain-aware producer for source connectors | Sink consumers retain draining partitions; source routing follows the producer requirement. |
| MirrorMaker 2 | Drain-aware producer when its target shrinks | Detects deletion on source; does NOT propagate to target. |

### Wire Protocol Compatibility

| Client version | Behavior |
|---|---|
| Old client, old API version | Cannot call DeletePartitions (unknown API key → `UnsupportedVersionException`) |
| Old producer (MetadataResponse v0-v13) | Retains the full physical count during draining and may keep selecting rejected IDs. Upgrade to a drain-aware client for automatic rerouting. |
| Old consumer | Retains discovery and reads during draining. Physical-removal rebalance needs a shrink-aware assignor; older classic Sticky/CooperativeSticky clients require an upgrade. |
| New client (v14 metadata) | Sees `IsDraining=true`; producer routing excludes draining IDs while consumer metadata retains them. |
| Admin describe with DescribeTopicPartitions v1 | Exposes draining state and earliest removal deadline, including across pages |
| Admin describe by ID or Metadata fallback | Exposes available draining state; deadline is unknown |
| DescribeTopicPartitions v0 | No draining fields; TopicPartitionInfo uses active/unknown defaults |
| Broker or controller without ConfirmPartitionDrain | Cannot occur once DeletePartitions is available: the API is gated by IBP_4_4_IV2, which requires every broker and controller to run a supporting version |

### Admin Source and Binary Compatibility

The existing TopicPartitionInfo constructors and accessors are retained; the new constructor and draining
accessors are additive. String and CLI describe output for active partitions remain unchanged. Callers must
account for the new state when comparing partition descriptions. NewPartitions retains its public signatures, while
its documented target count refers to active partitions and its assignments cover only physically new IDs.
The Admin quota retry option defaults to enabled, matching CreatePartitions; the CLI opts out explicitly.
The Admin descriptions and CLI use the draining protocol fields defined above and add no further wire fields.

The new two-argument `Admin.deletePartitions` method is abstract. Custom implementations of Admin must
implement it when recompiling against the updated interface. Existing binaries can continue invoking
existing methods, but invoking the new method on an implementation that has not added it can fail with
`AbstractMethodError`. ForwardingAdmin subclasses inherit its new delegating implementation. Existing
CreatePartitions/NewPartitions signatures remain, with the active-target semantics defined above.

### Cluster Upgrade Path

1. Rolling upgrade all brokers/controllers to version supporting IBP_4_4_IV2
2. Set MetadataVersion to IBP_4_4_IV2 via `kafka-features.sh --bootstrap-server :9092 upgrade --feature metadata.version=33`
3. DeletePartitions API becomes available
4. Upgrade producers that will write to shrinking topics to a drain-aware client using Metadata v14 before
   relying on automatic routing during draining. Legacy consumer discovery remains supported throughout draining.
5. Ensure group assignors handle physical partition removal. Upgrade classic Sticky/CooperativeSticky clients
   before shrinking their subscribed topics; legacy Metadata readability alone does not update their algorithms.

### Rollback

- Partitions already REMOVED cannot be recovered (data is deleted); creating the ID again yields an empty partition
- Reopen retained draining partitions with CreatePartitions before removal. Downgrading across IBP_4_4_IV2 is rejected because metadata changed; older controllers must not discard draining state, partition ID allocation history, or partition incarnation epochs.
- **Recommendation:** Test with non-critical topics first.

## Test Plan

### Unit Tests

- All controller validation paths (invalid count, internal topic, unauthorized, reassignment conflict, duplicate drain)
- DeletePartitions v0 enforces strict mutation quota through the actual request handler and exhausted sensor
- Drain evaluation does not wait on global replica cleanup I/O, retains the completed applied
  metadata offset during partial application, and still checks current fence, epoch and transaction safety
- Only draining partitions without a confirmation at their current partition epoch are evaluated; forced and
  already confirmed partitions are skipped, and confirmations repeat until their record reaches the broker
- Drain metrics follow configured controller identity and leadership, initialize from snapshots without
  completion backfill, handle cancellation/coalesced removal, and unregister all owned metrics on close
- Streams application reset rejects stale or incomplete CSV partition sets before offset queries or seeks,
  preserving valid retained-partition plans and all existing positions on rejection
- Per-topic drain record atomicity when a topic alone exceeds the record limit, or fits alone but exceeds the
  remaining capacity after another accepted topic
- Normal and forced drain deadlines saturate at `Long.MAX_VALUE` without becoming cancellation records
- Uniform consumer and Simple share assignment shrink with homogeneous and heterogeneous subscriptions,
  including old ownership, retained partition coverage, and consumer revoke/acknowledgement reconciliation
- Legacy Metadata v0/v9/v13 retains readable draining partitions; v14 preserves drain flags; updated classic
  Sticky and CooperativeSticky assignors discard removed ownership
- Full/partial producer metadata updates validate epochs and topic UUIDs before writable filtering, preserve
  newer active metadata against older-epoch drain responses, and request refreshes for partition metadata errors
- Adaptive routing warmup counts current active queues rather than stale queues, retaining missing-leader and
  broker-availability behavior
- Snapshot omissions generate deletion work for old leader and follower replicas under a retained topic UUID;
  canceled drains resume their retained logs, and coalesced ELR clearing never recreates removed replica work
  or permits a new write
- Remote cleanup uses the pre-removal leader, falls back to prior hosts for snapshot or leaderless removals,
  and leaves shared remote data intact on reassignment or valid-owner follower cleanup
- Share initialization cleanup preserves replay/rollback semantics, fences late callbacks and UUID changes,
  and does not keep rebalancing a settled shrink
- Share delivery cleanup handles load, initially empty metadata, missed events, append rollback, and retained
  IDs; real coordinator runtime writes split oversized tombstone results in quiet and mixed cold snapshots
- State transitions with expired deadlines blocked by ongoing or unreplicated transaction completion
- Leader confirmations covering applied drain metadata; stale leader, partition and broker epochs, non-leaders, non-draining partitions and confirmations from a previous drain are rejected; a confirmation survives controller failover and snapshots but not a leadership or ISR change
- Force before/after deadline, same-target upgrade preserving deadlines, and snapshot/replay retention or clearing
- Admin and CLI force validation for all matched topics before mutation
- TopicPartitionInfo constructor compatibility, draining/deadline accessors, equality and string output
- DescribeTopics pagination preserves state/deadline; Metadata fallback and topic-ID paths preserve state with unknown deadline
- Admin invalid topic names fail individual futures without disrupting valid topics or the I/O thread
- Quota retries resubmit only throttled topics, preserve option snapshots and the original deadline, and retain throttle duration on opt-out/timeout
- CLI active/retained count decisions for reopening, no-op, force upgrades, relative deletion and ambiguous relative-force rejection
- CLI replica assignments reject ignored decreases and require exact target length with matching retained replicas during reopening
- CLI describe reports active/draining counts and known/unknown deadlines; acceptance output follows successful futures
- Reassignment verification of plans referencing removed partition IDs returns missing current replicas without an index error
- Tail removal stops at a blocked highest ID; safe lower IDs remain retained while other topics progress
- Force upgrades after partial removal touch only actual retained draining IDs and preserve deadlines
- State machine transitions (ACTIVE → DRAINING → REMOVED)
- Metadata record replay (PartitionDrainingRecord, RemovePartitionRecord)
- MetadataResponse v14 serialization with IsDraining field
- DescribeTopicPartitionsResponse v1 with IsDraining and DrainDeadlineMs
- New error code serde
- Topic config validation (`partition.drain.timeout.ms`)
- DeletePartitionsRequest/Response serde round-trip
- `PartitionRegistration` builder with `draining=true`
- `TopicImage.hasDrainingPartitions()` / `activePartitionCount()`

### Integration Tests

- Full lifecycle: delete → drain period → removal → log cleanup verified
- Producer convergence: refresh draining metadata → new sends route to active partitions; batches already
  assigned to a draining partition remain on that partition and may fail delivery
- Consumer draining: fetch from draining partition → data received → removal → rebalance
- Transaction handling: open txn → draining → abort marker allowed → transaction resolved
- Expansion during drain: partial/full reopen retains logs; expansion beyond retained count creates only new IDs
- Blocking: AlterPartitionReassignments blocked for draining partitions
- Topic deletion during drain: supersedes and cancels drain
- Controller failover during drain: new controller resumes countdown
- Controller failover after deadline passed: a confirmed normal drain and a forced drain are removed by the new
  controller; an unconfirmed normal drain keeps waiting for its leader
- Broker restart during/after drain: correct state restored
- Multiple replicas (RF=3): all brokers clean up log dirs on removal
- Offset commit attribution after recreation: `OffsetCommit` and `TxnOffsetCommit` whose committed leader epoch is below `StartLeaderEpoch` are rejected per partition with the version-appropriate error and write nothing; commits at or above it, and commits without a leader epoch, are accepted; commits written under a lagging coordinator image are kept or tombstoned once the image catches up
- Partition ID recreation: delete → CreatePartitions creates the removed IDs again as empty incarnations above the removed leader epochs, including after snapshot restore; replicas, offsets and share state of the removed incarnation are discarded
- drain timeout = 0: no minimum wait, transaction safety still required
- Internal topic protection
- CLI integration (`--delete-partitions`)
- Mutation quota: large deleteCount with low quota → THROTTLING_QUOTA_EXCEEDED
- MetadataVersion check: version < IBP_4_4_IV2 → UNSUPPORTED_VERSION
- Consumer group offset cleanup: offsets tombstoned after removal
- Share group state cleanup: delivery state tombstoned after removal
- Multiple topics concurrently: independent drain operations proceed in parallel

### Failure Tests

- Controller failover mid-drain and after deadline expiry
- Broker offline during removal → recovery and cleanup
- Leader crash during draining → new leader elected, drain continues
- All replicas offline → normal drain remains blocked; force permits removal after deadline
- Follower crash + recovery before/after deadline
- Controlled shutdown of leader during drain
- JBOD disk failure during drain
- In-flight acks=all produce when drain starts (already-appended succeeds)
- Actual WriteTxnMarkers path retains acks=all; min ISR failure retries until recovery; normal removal waits, explicit force may override removal safety
- WriteTxnMarkers retry after partition removal (converges via metadata propagation)
- Metadata snapshot taken during drain / after removal
- Fetch session with draining partition removed
- Remote storage deletion failure (does not block local cleanup)
- Duplicate remote cleanup from two previously hosted replicas uses idempotent storage deletion and handles
  terminal metadata transitions; cover leaderless force removal with coalesced and separately applied updates

### System Tests

The system test plan should cover long-running and mixed-version operation beyond the selected local
KRaft cases recorded below:

- Upgrade producers and classic consumer assignors around a shrink, checking legacy draining reads,
  drain-aware routing, and assignment convergence after physical removal.
- Restart brokers and controllers across metadata snapshots, distinguishing running-broker omission cleanup
  from cold-start `.stray` quarantine and verifying that a recreated ID never adopts a replica of its removed incarnation.
- Inject remote object-store and metadata-service failures during removal, checking continued heartbeat
  and drain-confirmation progress, authoritative metadata absence, and the documented limits on remote reclamation.
- Exercise operator tools with cached topology, explicit partition IDs, and stale reset or reassignment plans;
  include surviving-partition reads and writes, and detect removed IDs without partial tool side effects.

These are planned system scenarios, not additional completed verification claims. The tool impact inventory
linked below identifies further tool-specific regression recommendations.

### Local Verification Record (2026-11-25)

This record predates partition incarnations and the `ConfirmPartitionDrain` RPC and has not been re-run in
full since. Where it says "heartbeat", it refers to the earlier design in which leaders reported transaction
safety in BrokerHeartbeat.

The latest local verification completed **3,223 unique passing cases**, with no failures, errors, or skips,
across the related client, controller/metadata, broker, group/share coordinator, storage, Streams, tools, and
shared-runtime suites. This includes 17 selected KRaft cluster cases: eleven deletion-review cases, five existing
lifecycle cases, and one share-consumer physical-removal case. All original 79 review cases remain covered;
the maximum-timeout case uses normal and forced parameterizations. The tool suites contribute 229 cases.
Scoped Spotless over 113 changed Java files, affected Checkstyle, and whitespace checks passed.

The rereview's heartbeat-lock, real mutation-quota, and missing-metric reproductions now pass. Additional
coverage checks incomplete metadata application, controller leadership changes, metrics cleanup, and invalid
Streams reset plans before any seek. The prior 2,812-case record is retained in the earlier remediation report.

These results record completed related verification, rather than every scenario in this test plan or the full
Kafka test suite. Remote cleanup tests use real remote log managers and the real metadata cache with in-memory
transport/storage substitutes; no external object store was used. The heartbeat regression uses a latch and
ThreadMXBean monitor ownership, and cold-share batching uses the real coordinator runtime with a bounded writer.
See the [latest remediation and verification report](docs/reviews/2026-11-25-delete-partition-test-rereview-remediation.md)
and the [tool impact inventory](docs/reviews/2026-11-25-delete-partition-tools-inventory.md) for scope,
per-module results, failure reproductions, remaining tool-specific test recommendations, and exact commands.

## Rejected Alternatives

### 1. Extend CreatePartitions to Support Decrease

Allow `CreatePartitions` with a target count lower than the active count. Reopening retained draining
partitions may already use a target lower than the physical retained count; it increases the active count.

**Rejected**: Violates API semantic contract ("create" implies adding). Introduces deferred behavior into a
synchronous API. Confusing UX.

### 2. Config-Driven Deletion (target.partition.count)

Set a topic config and let the controller converge.

**Rejected**: Configs should be declarative state, not imperative triggers. Hard to observe progress. No
clear error path. Violates principle that config changes are reversible.

### 3. Redistribute Data to Remaining Partitions

Move messages from deleted partitions into surviving partitions.

**Rejected**: Fundamentally violates Kafka's within-partition ordering guarantee. Merging messages from
partition N into partition M breaks the total order of M. This is not an implementation difficulty — it
is a semantic impossibility given Kafka's ordering contract.

### 4. Allow Deleting Arbitrary (Non-Tail) Partitions

Specify exact partition IDs to delete (e.g., delete partition 3 and 7).

**Rejected for MVP**: Creates partition ID gaps, breaks `hash(key) % count` routing, requires
fundamentally changing the partitioner contract for all producers. Can be added in a future KIP.

### 5. No Drain Period (Immediate Deletion Only)

Delete partitions immediately without a draining phase.

**Rejected as default**: Causes data loss for consumers that haven't caught up and prevents clean
transaction resolution. However, zero minimum wait is supported via `partition.drain.timeout.ms=0`; bypassing transaction safety additionally requires explicit force.

### 6. Drain Until Consumer Lag = 0

Monitor consumer group lag and delete when all consumers have caught up.

**Rejected**: Not all consumers are registered groups (manual assign, Streams internal). Determining
"all consumers" is impossible. A stuck consumer would block deletion indefinitely. A fixed minimum interval with explicit force is
predictable. Can be added as future enhancement.

### 7. Report Transaction Safety in BrokerHeartbeat

Add a tagged array to `BrokerHeartbeatRequest` in which each leader reports, on every heartbeat, whether each
draining partition it leads is safe to remove. The controller keeps the latest report in memory.

**Rejected**: A periodic full report costs work in proportion to the number of draining partitions for the
whole drain interval, although the controller consults it only after the deadline. Evaluating partitions on
the heartbeat path ties a per-partition check to broker liveness: an evaluation that blocks delays the
heartbeat and can get the broker fenced. Reports held only in controller memory are lost on failover and
must be renewed by every leader. Existing per-partition state changes already use dedicated RPCs whose
result is written to the metadata log (`AlterPartition`, `AssignReplicasToDirs`), while BrokerHeartbeat
carries broker-level state. `ConfirmPartitionDrain` follows that precedent: one request when a partition
becomes safe, recorded durably, and evaluated off the heartbeat path.
