# @kafkats/codec-zod

## 0.14.0

### Minor Changes

- 7ae72e9: Observability for `@kafkats/client`, without a telemetry dependency in the client.

  - The client publishes what it does on `node:diagnostics_channel` (exported as `diagnostics`): tracing channels for `send()`, produce requests, handler calls, offset commits and rebalances. A subscriber can add headers to messages being sent and run a handler in its own asynchronous context. Nothing is built or published without subscribers.
  - `producer.metrics()` and `consumer.metrics()` return what is waiting inside: queued records and bytes, requests in flight, and per partition the fetch position, the offset it can read up to, buffered bytes and pause state.
  - New package `@kafkats/opentelemetry`: `instrumentKafka()` turns those diagnostics into `send` and `process` spans connected through W3C trace context in message headers, and into metrics following OpenTelemetry's messaging conventions. It also subscribes to `@kafkats/flow`'s `kafkats:flow:process` channel: a `process <topic>` span per record a flow task processes, continuing the trace of the send that produced it, with the records the topology sends meanwhile as its children.
  - Only what a broker cannot see is reported. Consumer group lag, topic offsets and broker request rates remain the job of broker exporters.

- c4e14d4: `@kafkats/client` recovers from broker failures, shuts down within a bound, and sends and fetches with less waiting.

  - Consumers and producers recover after a broker restart or a dropped connection. Brokers re-dial dropped connections with backoff, the fetch loop backs off instead of spinning and reports failures through the `error` event, and group rebalance steps retry while the cluster is unreachable.
  - `consumer.stop()`, `producer.disconnect()` and `client.disconnect()` are bounded (about 5 seconds each) when a broker does not respond. Sends still in flight at that point are rejected.
  - Multiple consumers on one `KafkaClient` no longer deadlock: each consumer group member uses a dedicated coordinator connection, and every consumer fetches on connections of its own, so consumers sharing a client no longer wait for each other's long polls.
  - Producer: batches of one partition that queue up behind an in-flight request are merged (in order, up to `maxBatchBytes`), and records are appended in the order `send()` was called, also for sends that are not awaited one by one.
  - Consumer: `runBatch` handlers get `ctx.resolveOffset(offset)` to make progress within a batch committable before the handler returns; `commitStartPosition(partitions)` commits the position partitions start reading from, before any of their records has been fetched; `position(topic, partition)` returns the offset the next fetch of an assigned partition starts at.
  - Consumer groups: the leader starts a rebalance once the partition counts of the subscribed topics differ from those it assigned with, like the Java client. A consumer that joined a topic created moments before, while metadata did not show it yet, is assigned its partitions once it shows up instead of staying without any; added partitions are assigned after the next metadata refresh. The leader assigns and watches the topics of every member's subscription (a topic only other members subscribe to was never assigned), a deleted topic's consumed offsets are dropped instead of failing the rebalance, and JoinGroup v9 lets a static leader that rejoins a stable group keep watching (KIP-814).
  - Transactional producers: a non-retriable InitProducerId or FindCoordinator answer (a transactional id the principal may not use) rejects at once with a `KafkaProtocolError` carrying its code, also for every later transaction, instead of retrying until `maxBlockMs` or throwing a plain `Error`; `disconnect()` stops an initialization that is still retrying, so a producer given up never bumps the epoch of its transactional id after a successor initialized. An initialization still retrying after `maxBlockMs`, also with a request in flight, rejects with a `TimeoutError` naming the transactional id, and the next transaction (of an idempotent producer: the next send) initializes again (like the Java client's `initTransactions()` after a timeout) instead of failing every later call, first awaiting an InitProducerId left unanswered, so that a late answer never bumps the epoch behind a newer request. Once an initialization gave up (`maxBlockMs` passed, `disconnect()`, the `signal` of the `beginTransaction()` waiting for it, or the `timeoutMs` of an abort that bumps the epoch), a coordinator lookup that answers afterwards sends no InitProducerId and no retry follows, which could fence a producer that replaced this one (one already sent may still be applied, like in the Java client).
  - Transactional producers handle a failed epoch like the Java client. A fence (PRODUCER_FENCED on a produce, PRODUCER_FENCED or INVALID_PRODUCER_EPOCH from a coordinator) is fatal: the open transaction's `send()`, `sendOffsets()`, `commit()` and `abort()` (also once the handle ended), every later `beginTransaction()` and `transaction()` (also one run on a lane of a `transactionConcurrency` pool) reject with `ProducerFencedError` (breaking: a commit fenced by a successor rejected with `TransactionAbortedError`), and the producer never sends InitProducerId again, which used to make the coordinator abort the transaction its successor had open. An out-of-order sequence, a send whose outcome the retries left unknown and INVALID_PRODUCER_EPOCH on a produce no longer re-initialize the producer at once, which during the ongoing transaction fenced it for good: the transaction's sends are rejected (the others with `TransactionAbortedError`), nothing more goes out under the epoch, and its abort (also the one a `commit()` turns into) sends EndTxn and then InitProducerId to bump the epoch, so the producer runs the next transaction (an EndTxn answered PRODUCER_FENCED makes it fatal instead; `disconnect()`, also one called during the bump, skips it). INVALID_PRODUCER_ID_MAPPING from the transaction coordinator (the transactional id expired) fails the epoch the same way instead of failing every later transaction: the abort skips EndTxn and InitProducerId gets a new producer id. With `transactionConcurrency` above 1, a pool with a fenced lane begins no transaction any more (it used to keep handing out the fenced lane). An idempotent producer whose epoch changes while a drain is compressed no longer sends a batch encoded under the failed epoch, and a failure of the new epoch's batches fails it. The abort waits for the produce requests of the transaction, not only for its sends. An idempotent producer's send answered INVALID_PRODUCER_EPOCH rejects with a `KafkaProtocolError` carrying that code instead of a `ProducerFencedError` (breaking: code that catches `ProducerFencedError` for this answer must check for a `KafkaProtocolError` with `ErrorCode.InvalidProducerEpoch`).
  - Transactional producers keep what a transaction registered (partitions, offsets) with that transaction. An AddOffsetsToTxn answered after its transaction aborted made the next transaction commit the aborted one's offsets (input offsets advanced without their output); now a `sendOffsets()`, or a send whose records were not taken for sending yet, still in progress when its transaction aborts (`abort()`, a commit turned into an abort, a timed-out `transaction()` callback, `disconnect()`) starts no request any more and rejects with `TransactionAbortedError`, the abort sending EndTxn once a request already sent was answered (a produce request already sent, and its retries, settles with the broker's answer, like in the Java client). `abort()` on a handle whose commit's outcome is unknown, or whose abort failed, rejects with `InvalidTxnStateError` instead of resolving as if the transaction had aborted. `commit()` waits for `sendOffsets()` calls still in progress and commits their offsets instead of dropping them; a failed `sendOffsets()`, like a failed send, makes the commit abort, also one given group metadata of a member that has not joined. The abort rejects the records of its sends still queued behind another request to their partition (they were produced after the abort marker, into the next transaction), holds EndTxn back until no produce request of the transaction is in flight, sends EndTxn also when the answer to an AddPartitionsToTxn or AddOffsetsToTxn was lost (the coordinator may have begun the transaction), and rejects with `ProducerFencedError` when a fence arrives while it waits, instead of resetting the producer to `'idle'`. The handle's `signal` is aborted with a `TransactionAbortedError`.
  - `consumer.committed({ timeoutMs, signal })` and `producer.partitionCount({ timeoutMs })` are bounded as a whole: an OffsetFetch or a coordinator lookup the broker does not answer no longer outlives `timeoutMs` (`committed()` then rejects with a `TimeoutError` whose cause is the last failure, also once retries used up the time), and neither sends anything after it. A rebalance whose fetch of the committed offsets runs out of `defaultApiTimeoutMs` fetches them again instead of failing the rebalance. A `timeoutMs` (or `defaultApiTimeoutMs`) of `Infinity` sets no deadline instead of one that Node's timers cut after 1 ms.
  - `stop()` no longer cuts the group connection while the loop body of `stream()` is still working on a record; sends waiting for a topic whose partition lookup failed fail together with it.
  - Transactional producers run on Kafka 4.0+ clusters at `transaction.version` 0 (clusters upgraded from 3.x), and on clusters with an authorizer with the usual transactional id and topic write permissions, without `CLUSTER_ACTION`. The client negotiates AddPartitionsToTxn up to v3, the last version for clients, instead of v4, a version for brokers: a 4.0 coordinator took v4 as a client of transaction version 2 and answered UNSUPPORTED_VERSION at `transaction.version` 0.

- c4e14d4: `@kafkats/client` gains the consumer, producer and admin APIs a Kafka Streams-style runtime builds on: explicit offset commits, awaited rebalance hooks, transaction handles and record deletion. Existing options keep their defaults.

  **Consumer**

  - `consumer.commit(offsets, { timeoutMs, signal })` commits offsets of assigned partitions with optional metadata, from anywhere (also with `commitOffsets: false` and in `onPartitionsRevoked`). Coordinator moves and connection failures are retried within `timeoutMs`; it rejects with `RebalanceInProgressError`, `CommitFailedError` (the member's generation is gone, and the consumer rejoins) or `TimeoutError`. A commit still being retried when the consumer rejoined, or when a partition of it was revoked or lost, rejects with `CommitFailedError` instead of committing offsets meant for the old assignment.
  - `consumer.committed(partitions, { timeoutMs, signal })` reads committed offsets back with their metadata and leader epoch.
  - `consumer.groupMetadata()` returns the group metadata of the last completed join, for fenced transactional offset commits; `undefined` in manual mode, before the first join and after a lost session until the next join.
  - Rebalance hooks `onPartitionsRevoked`, `onPartitionsAssigned` and `onPartitionsLost`, awaited inside the rebalance. Assigned partitions are not fetched before `onPartitionsAssigned` returned, so `pause()` and `seek()` there apply before the first record; the lost hook is invoked synchronously with the loss and awaited before the rejoin; partitions lost while a hook runs are reported lost only, not revoked or assigned afterwards. A hook that throws fails the run.
  - `consumer.rebalancePending` and the `rebalancePending` / `rebalanceComplete` events. `partitionsAssigned` and `onPartitionsAssigned` receive `AssignedPartition`s, with the start offset and the committed offset of each partition.
  - `consumer.nextOffset(topic, partition)` (the first offset of the earliest batch not delivered yet; delivery counts whole batches) and `consumer.currentLag(topic, partition)`; `metrics()` adds `nextOffset` and `bufferedRecords` per partition.
  - `autoOffsetReset` accepts a function choosing the policy per partition. Resets emit `offsetReset`. Under `'none'`, a partition without a committed offset fails the run with `NoOffsetForPartitionError`, and a position out of range pauses the partition and emits `offsetOutOfRange` instead of ending the run; with no `offsetOutOfRange` listener the run still fails, with `OffsetOutOfRangeError`.
  - `pause()` and `seek()` withhold records already fetched: once they return, no record of the partition from before is delivered (except to a handler of it that is already running).
  - `'latest'` resolves to the last stable offset under `read_committed`.
  - Partitions lost with the session are no longer reported as revoked as well. A record consumed while an automatic commit was in flight is committed by the next one instead of being dropped from the pending offsets.

  **Producer**

  - `producer.beginTransaction({ signal })` returns a `TransactionHandle` (`send`, `sendOffsets`, `commit()`, `abort()`, both with `{ timeoutMs, signal }`), taking turns first in first out with `transaction()` calls, which now run on top of it unchanged. Its signal aborts the open transaction until `commit()` or `abort()` is called, which are bounded by their own options.
  - A commit whose EndTxn was sent but never confirmed rejects with `TransactionAbortedError` with `outcome: 'unknown'` (`'aborted'` otherwise) and puts the producer in the `'error'` state; `producer.transactionState` exposes the state. Transactional coordinator requests retry connection failures.
  - `sendOffsets()` with the group metadata of a member that has not joined (negative generation, empty member id) rejects with `CommitFailedError` before sending. Of equal offsets sent for a partition, the last one's metadata is committed.
  - Definitive produce rejections reject with `KafkaProtocolError` carrying the broker's error code (e.g. `MessageTooLarge`); exhausted retries with a retriable `KafkaError` whose `cause` is the last failure (breaking: they rejected with the last failure itself, e.g. a `ConnectionClosedError`, or with a plain `Error`; code matching `error.name === 'ConnectionClosedError'` or `instanceof ConnectionClosedError` must look at `error.cause`, and for an idempotent producer whose request may have been written, which rejects with the ambiguous-outcome `KafkaError`, at `error.cause.cause`).
  - `producer.disconnect({ timeoutMs })` is bounded (default 5 s), aborts a transaction a handle left open and is allowed in the `'error'` state.
  - `producer.partitionCount(topic, { timeoutMs, signal })`, and `murmur2` / `toPositive` exported for computing a key's partition like the Java client.
  - Partition counts include partitions that have no leader at the time, so keyed records are no longer sent to the wrong partition during a leader election. A partition without a leader no longer holds back the batches of the other partitions: only its own batch is retried. A leader lookup that finds no leader refreshes the topic's metadata once; when no broker can be reached for that refresh, it fails with the retriable `LeaderNotAvailableError`, whose `cause` is the refresh's failure.

  **Admin**

  - `admin.deleteRecords(records, { timeoutMs, signal })` moves partitions' log start offsets forward (DeleteRecords API), retrying moved leaders and returning failures per partition.

  **Connections**

  - A broker counts as connected only once its API versions are negotiated, and concurrent connects share one attempt. A request to a broker that another request was still connecting (e.g. offsets of several partitions led by the same broker, listed in parallel) no longer fails with `UnsupportedVersionError` ("API 2 version 0 not supported").

  **Exports**

  - The package root now exports `CommitFailedError`, `OffsetOutOfRangeError`, `NoOffsetForPartitionError`, `ProducerFencedError`, `InvalidTxnStateError`, `TransactionAbortedError`, and the types of the APIs above (`CommitOffset`, `CommittedOffset`, `AssignedPartition`, `OffsetResetPolicy`, `OffsetResetEvent`, `ConsumerEvents`, `TransactionHandle`, `ProducerTransaction`, `TransactionState`, `TransactionOffset` (the offsets `sendOffsets()` takes, with metadata), `DeleteRecordsResult`, ...).

- c4e14d4: `@kafkats/flow` is rebuilt on Kafka Streams' processing model: tasks per subtopology and partition, each with its own record queues, processors, state stores, stream time, offsets and commit metadata; Kafka Streams' commit protocol for at-least-once and exactly-once; its grace, retention and late-record rules; and its Processor API. This release breaks state formats and several defaults: read the upgrade guide (`docs/flow/upgrading`) before deploying.

  **Runtime**

  - One group consumer and one producer per instance, on Node's event loop: consumer callbacks only queue records, and a scheduler processes the tasks with records concurrently (the records of one task one at a time, in timestamp order across its partitions, with KIP-695 idling through `maxTaskIdleMs`), runs punctuators and commits at barriers. Scale out with more instances.
  - Commits follow Kafka Streams: under at-least-once flow commits offsets with Kafka Streams' commit metadata every `commitIntervalMs` (default 5000), at revocation (inside the awaited rebalance hook), at close and on `context.commit()`; under exactly-once every task of the instance writes into one transaction (default every 100 ms), offsets are fenced by the group generation, and store writes are applied only after the commit. The exactly-once producer is initialized before any restore reads a changelog; an initialization that times out (the producer's `maxBlockMs`) is tried again within `taskTimeoutMs` before the instance rejoins the group, like Kafka Streams.
  - Partition times and the clocks of windowed operators, joins and suppressions are committed with the offsets and restored with the task, so lateness decisions survive restarts and rebalances.
  - State is per task: each input partition has its own instance of every store, logged to the same partition of the store's changelog. Restoration runs as bounded jobs per task (`changelog.restoration.maxConcurrentTasks`, default 4) while other tasks keep processing; `start()` resolves once every task of the first assignment is restored and running. Store instances stay open across rebalances, so a task assigned back catches up from its checkpoint; the state of partitions another instance owns now is dropped after a while (in memory 30 s, persistent state after the new `stateCleanupDelayMs`, default 600000, Kafka Streams' `state.cleanup.delay.ms`). Under exactly-once the producer is initialized before any restore, which aborts the transaction a previous incarnation with the same transactional id left open.
  - Failures are handled like Kafka Streams': record failures go to the new `deserializationExceptionHandler`, `processingExceptionHandler` and `productionExceptionHandler` (`'fail'` by default, or `'continue'`, or a function); corrupted tasks are revived in place; fencing, lost partitions and failed commits make the instance rejoin with a new membership after a backoff (0.5 s to 30 s), without limit; fatal errors go to `uncaughtExceptionHandler` (`'shutdown'` by default, or `'restart'`).
  - `close({ timeoutMs })` (default 20000) returns within its timeout even when the cluster is unreachable. `state()` is `'RUNNING'` only while every assigned task is running.
  - Repartition topics are created with Kafka Streams' configs (`cleanup.policy=delete`, `retention.ms=-1`) and purged up to the committed offsets every `repartitionPurgeIntervalMs` (default 30000).
  - Global tables are read in full by every instance outside the group, loaded before processing starts and followed afterwards; a position out of range reloads the table in place while processing waits.
  - Every processed record is published on the `kafkats:flow:process` tracing channel (`flowDiagnostics`), which `@kafkats/opentelemetry` turns into spans.

  **DSL and Processor API**

  - Windows with grace periods: `TimeWindows.ofSizeWithNoGrace` / `ofSizeAndGrace` (and `advanceBy`), `SessionWindows.ofInactivityGapWithNoGrace` / `ofInactivityGapAndGrace`, `SlidingWindows.ofTimeDifferenceWithNoGrace` / `ofTimeDifferenceAndGrace`, `JoinWindows.ofTimeDifferenceWithNoGrace` / `ofTimeDifferenceAndGrace` with `before()` / `after()`. Sliding window aggregations, `Materialized.retention`, and `emit: 'on-window-close'` for final results.
  - `KTable.suppress({ until: 'window-close' })` and `suppress({ until: 'time-limit', timeLimit })` with buffer limits, in a changelogged buffer.
  - Windowed keys use Kafka Streams' formats (`WindowedCodecs`), and windowed results are partitioned by their base key.
  - Stream-stream left and outer joins emit unmatched records once their window closed; joins accept records with a null key on their outer sides (KIP-962). Any table can be joined, derived tables included; table operations and joins take `{ name, materialized }`.
  - `globalTable()` returns a `GlobalKTable`, joined with a key selector: `stream.join(globalTable, (key, value) => lookupKey, joiner)`.
  - `split()` with named, default and chained branches; `repartition()`; `flatMap()`, `filterNot()`, `foreach()`, `toStream(mapper)`, key-aware `mapValuesWithKey()` / `flatMapValuesWithKey()` (`KTable.mapValuesWithKey()`) and `joinWithKey()` / `leftJoinWithKey()` / `outerJoinWithKey()` (stream joins, `ValueJoinerWithKey`), topic name extractors in `to()`, per-source `timestampExtractor` and `offsetReset`.
  - The callback types are exported (new): `ValueMapper` (`(value) => result`), `ValueMapperWithKey` (`(key, value) => result`), `ValueJoiner` (`(value, otherValue) => result`), `ValueJoinerWithKey` (`(key, value, otherValue) => result`) and `KeyValueMapper` (`(key, value) => result`, for instance the key selector of a global table join).
  - The Processor API: `process()`, `processValues()`, `KTable.transformValues()`, typed stores made by `Stores` and registered with `addStateStore()` or connected through `{ stores }`, stream-time and wall-clock punctuators.
  - `{ name }` on every operator, with Kafka Streams' naming rules, and `app.describe()`, which returns the topology in Kafka Streams' `TopologyDescription` shape and text format.
  - `flowVersion` reports the package version.

  **Testing**

  - `@kafkats/flow/testing`'s `TestDriver` runs the production task runtime deterministically, like Kafka Streams' `TopologyTestDriver`: `send()` resolves once the record and everything it led to were processed, offsets are committed after every record by default (`commitEvery`), and the wall clock moves with `advanceWallClockTime()`. New: `getStateStore(name, partition?)`, `driver.globalTable()`, `initialWallClockTimeMs`, `partitions`, `emitIntervalMs`.

  **Breaking changes and migration**

  - **Stop all instances and reset the application's state before upgrading** (no rolling upgrade): delete its internal topics, its local state and the committed offsets of its consumer group (the `applicationId`: `kafka-consumer-groups --delete --group <applicationId>`, or `--reset-offsets --to-earliest --all-topics --execute`), or use a new `applicationId`. Without the offset reset the new version resumes near the end of its inputs with empty stores, silently. Stores of tables and aggregations are timestamped (`[int64BE timestamp][value]`), state is partitioned, windowed keys use new formats, and the consumer group uses the `range` assignor.
  - `numStreamThreads`, `runEach` and `stateDir` (and `consumerRun`, `restartOnError` of pre-release builds) are removed: passing one throws `FlowConfigError` naming its replacement. Run more instances; pass the directory to the provider (`lmdb({ stateDir })`); use `uncaughtExceptionHandler`.
  - `consumer.groupId`, `consumer.onBeforeRebalance` and the consumer rebalance hooks cannot be set, and `consumer.partitionAssignmentStrategy` must be `'range'` (`FlowConfigError`).
  - Partitions without a committed offset start from `'earliest'` (Kafka Streams' default; it was the client's `'latest'`). Set `consumer.autoOffsetReset: 'latest'` to keep the old behaviour, or `Consumed.offsetReset` per source. A source with `'none'` and no committed offset stops the app (`NoOffsetResetError`).
  - Under at-least-once, offsets are committed every `commitIntervalMs`, default 5000; the consumer's automatic commits are off.
  - The exactly-once transactional id is `<applicationId>-<processId>`; a `producer.transactionalId` you set is used as it is.
  - Under exactly-once the producer's `transactionTimeoutMs` defaults to 10000 (Kafka Streams' default; it was the client's 60000), and `flow()` throws `FlowConfigError` when it is below `commitIntervalMs`: raise `producer.transactionTimeoutMs` together with a longer commit interval.
  - Topics feeding one stateful subtopology must have the same partition count (`CoPartitioningError`). Streams whose keys changed (`map()`, `flatMap()`, `selectKey()`, `process()`, `toStream(mapper)`, `groupBy()`) are repartitioned through `<applicationId>-<name>-repartition` before key-based operations, which needs key and value codecs (`TopologyError` otherwise). `through(topic)` (deprecated) continues with what it reads back from the topic. A `Grouped.name` is shared by every aggregation of its grouping; illegal names, duplicate store names and a repartition name claimed by two operations throw `TopologyError`.
  - Lateness is decided by grace periods. The deprecated `TimeWindows.of(size)`, `SessionWindows.withInactivityGap(gap)` and `JoinWindows.of(d)` get Kafka Streams' legacy grace (`max(24h - size, 0)`, `max(24h - gap, 0)`, `max(24h - 2d, 0)`), so their stores keep about a day of windows; switch to the new factories. `windowedBy()` returns `TimeWindowedKStream`, `SessionWindowedKStream` or `SlidingWindowedKStream` (`WindowedKGroupedStream` is gone).
  - Stream-stream joins take `JoinWindows` as their third argument. Every match carries the timestamp `max(left, right)` (it was the timestamp of the record that produced it), and records of one key and timestamp on a side no longer replace each other. The `Joined.within` form is deprecated and maps to `JoinWindows.of`, keeping its eager unmatched results; with the new factories, unmatched left and outer results are emitted when the window closes.
  - Windowed keys on topics: time and sliding windows `[key][start int64BE]`, sessions `[key][end int64BE][start int64BE]`, partitioned by the base key at `to()` and at repartition topics.
  - Time and session window aggregations pass null values to the aggregator or reducer, and `count()` counts them (typed `V | null`). Session aggregations retract every merged session before forwarding the merged one, and `aggregate()` takes the merger as its third argument (the `merger` option is deprecated).
  - Callbacks that take the key take it first, `(key, value)`: swap the arguments of `selectKey()` callbacks. `mapValues()` and `flatMapValues()` pass the value alone, as before, to any function; the key-aware forms are `mapValuesWithKey()` and `flatMapValuesWithKey()`. Joiners get the two values, `(value, otherValue)`, as before; a joiner that needs the key goes to the new `joinWithKey()`, `leftJoinWithKey()` or `outerJoinWithKey()`. Table `filter()`, `filterNot()`, `mapValues()`, `groupBy()` and joins never receive `null` (their parameters are not nullable): a delete goes on as a delete, and where it retracts a row they are called with its previous value (`groupBy()`'s selector always).
  - Grouped tables keep their aggregate when a group empties (a count goes to 0) and send no tombstone. `KTable.groupBy()`'s mapper may change the value type.
  - `count()` results are int64 big-endian (Kafka Streams' `Serdes.Long`; were 8-byte little-endian doubles); pass `value` to keep another encoding. Result timestamps follow Kafka Streams.
  - `globalTable()` returns a `GlobalKTable`, usable only as the lookup side of a stream join; the two-argument join is deprecated (it looks up the record key).
  - `close()` takes `{ timeoutMs }`. `state()` is `'REBALANCING'` during rebalances, restorations and recoveries.
  - `@kafkats/flow/testing`: `driver.consumers` / `driver.producers` have one element; `vi` and `TestMessage` are no longer exported. `MockConsumer` is no longer an `EventEmitter` and has no `runEach()` / `stop()` (it has `sendMessage()` and `committed`); `MockProducer` has no `transaction(fn)` / `disconnect()` (it has `send(topic, message)` resolving to `{ topic, partition, offset }`, `initTransactions()`, `beginTransaction()`, `partitionCount()`, `close()`), and committed transaction offsets carry their `metadata`.
  - `start()` rejects with `SourceTopicNotFoundError`, after looking for the topic for 5 seconds, when any topic the topology or a global table reads is missing, also the input of a stateless subtopology or of a store without changelog; 0.13 raised it only for a topic that set the partition count of a store's changelog. `readBy` (`{ subtopology }` or `{ globalStore }`, the subtopology as numbered in `describe()`) replaces `storeName`, which named that store.
  - With `changelog.autoCreate: false`, `start()` now fails with the new `InternalTopicNotFoundError` (`topic`, `kind`, `partitions`) when a changelog or repartition topic is missing; 0.13 skipped a missing changelog without an error, and had no repartition topics. Create the internal topics of the new version before starting it (see the upgrade guide).
  - A record never merges into a session that already closed (ended before stream time minus gap and grace), whatever the store's retention, so final session results are final.
  - `FlowConfig.changelog.topicConfigs` now applies to every changelog and repartition topic (0.13 ignored it); a window or session changelog keeps its own `retention.ms` (store retention plus a day), which only a store's own `topicConfigs` replace, as in Kafka Streams. `ChangelogTopicSpec`, `ChangelogWriter`, `ChangelogBackedKeyValueStore`, `ChangelogBackedWindowStore` and `ChangelogBackedSessionStore` are no longer exported from `@kafkats/flow`: changelog logging is a store option (`logging` of `Stores` definitions, `changelog` of `Materialized`), applied by the runtime.

  **State store providers**

  - `@kafkats/flow-state-lmdb`: the default `maxDbs` is 4096 (one database per store and partition), and the environment is reopened on demand, so an app can be started again after `close()`.

- 7ae72e9: All packages require Node.js 22 or later (`@kafkats/flow-state-rocksdb`: 22.18 or later). Node.js 18 and 20 are past their end of life.
- 70d1684: Add `@kafkats/flow-state-rocksdb`, a persistent RocksDB state store provider for `@kafkats/flow`.

  - `rocksdb({ stateDir })` is used like the LMDB provider. Writes do not wait for the disk, so stateful topologies under at-least-once are not limited by one disk commit per record. Requires Node.js 22.18 or later.
  - New entry point `@kafkats/flow/state` with `OrderedKeyValueStore`, `OrderedWindowStore`, `OrderedSessionStore` and `OrderedChangelogCheckpointStore`: flow's stores on top of any engine that maps byte keys to byte values in byte order (`OrderedByteStore`). The LMDB provider now uses them; its on-disk format and API are unchanged.
  - `@kafkats/flow-state-lmdb` now requires `@kafkats/flow` 0.14.0 or later.

### Patch Changes

- Updated dependencies [7ae72e9]
- Updated dependencies [c4e14d4]
- Updated dependencies [c4e14d4]
- Updated dependencies [c4e14d4]
- Updated dependencies [7ae72e9]
- Updated dependencies [70d1684]
  - @kafkats/client@0.14.0

## 0.13.0

### Minor Changes

- 905af84: Remove the consumer `maxRecords` option. `maxBytesPerPartition` now also bounds each delivered partition batch: prefetched Fetch responses buffered while a handler is busy are coalesced only up to that many (estimated) bytes, and the rest stays buffered for the next batch. A record larger than the limit is still delivered on its own. This also fixes out-of-order delivery within a partition: when `maxRecords` ended a batch inside a buffered response and another response for the same partition was buffered behind it, the remainder was moved behind that response and delivered after newer records. Default batches are no longer capped at 500 records, so lower `maxBytesPerPartition` if per-record handling is slow: a rebalance waits for in-flight batches. Priority strategies schedule in bytes: `SchedulerState.recordBudget` is now `byteBudget`, drain entries use `maxBytes` instead of `maxRecords`, and `SchedulerPartition.bufferedRecords` is removed.

### Patch Changes

- Updated dependencies [905af84]
  - @kafkats/client@0.13.0

## 0.12.0

### Minor Changes

- 09d499e: Add pluggable strict and weighted topic-priority scheduling for consumers.

### Patch Changes

- 53e18d2: Keep each consumer partition moving independently across buffered polls so a slow partition handler no longer blocks work already available for other partitions.
- Updated dependencies [53e18d2]
- Updated dependencies [09d499e]
  - @kafkats/client@0.12.0

## 0.11.3

### Patch Changes

- 20f47fe: Graduate `ShareConsumer` from experimental status now that Share Groups are production-ready in Kafka 4.2.
  Require the production-ready ShareFetch and ShareAcknowledge v2 APIs, recommend Kafka 4.2.1 or newer, and cover
  the acquire-mode and lock-renewal paths against Kafka 4.2.
- 4af22ac: Require stable OffsetFetch v7 reads when initializing assigned consumer partitions so pending transactional offset
  commits cannot cause cross-owner duplicate processing during rebalances.
- Updated dependencies [20f47fe]
- Updated dependencies [4af22ac]
  - @kafkats/client@0.11.3

## 0.11.2

### Patch Changes

- a554163: Allow JoinGroup, SyncGroup, Fetch, ShareFetch, and acknowledged Produce requests to wait for their request-declared protocol wait in addition to the client connection timeout. Rejoin promptly when a heartbeat reports a rebalance instead of admitting every partition batch already returned by the current poll, and fairly bound each consumer poll to a configurable `maxRecords` (default 500), retaining excess prefetched records for the next poll.
- Updated dependencies [a554163]
  - @kafkats/client@0.11.2

## 0.11.1

### Patch Changes

- 3ed4da2: Bounded consumer prefetching and fetch-response coalescing. Before issuing a Fetch, the background loop now reserves part of the shared `maxBufferedBytes` budget — concurrent broker fetches split the remaining capacity between them, and the loop parks (instead of polling on a timer) until `poll()` drains records or partitions are removed, preventing unbounded buffer growth. On drain, responses for the same topic-partition and assignment epoch are coalesced so Kafka fetch-response boundaries no longer surface as separate `runBatch` invocations (and separate EOS transactions); responses from different rebalance epochs stay separate to preserve fencing.
- Updated dependencies [3ed4da2]
  - @kafkats/client@0.11.1

## 0.11.0

### Minor Changes

- a101e31: Parallel producer transactions via `transactionConcurrency`. The one-open-transaction limit is per transactional ID, so setting `transactionConcurrency: N` (default 1) makes the producer manage a pool of N internal transactional producers ("lanes") behind the unchanged `transaction()` API: lane 0 keeps the configured `transactionalId`, lanes 1..N-1 append `-1`..`-{N-1}`. Calls are admitted first-in first-out — a call takes a free lane or waits for the next one released — and `transaction:queued` now fires only when all lanes are busy. Transactions may commit out of call order (the same guarantee as independent transactions today); for consume-transform-produce, pass `consumerGroupMetadata` to `sendOffsets()` so zombie fencing works per consumer-group generation regardless of lane. `flush()` and `disconnect()` cover all lanes.

### Patch Changes

- d9d0556: fix(client): stop logging per-transaction events at info level

  An exactly-once loop commits a transaction per batch, so `transaction committed` was
  emitting at batch rate — several lines per second per producer at the default `info`
  level, drowning out everything else in the log. `transaction committed`, `transaction
aborted`, and `sequence wrap - splitting batch` are now `debug`. Pass
  `logLevel: 'debug'` in the client config to get them back.

  Two fencing events moved the other way, from `info` to `warn`: `producer fenced` and
  `share group member fenced; abandoning assignment and rejoining`. Both are abnormal
  conditions that force a re-init or reassignment, and both were previously invisible to
  anyone filtering at `warn` to escape the noise above.

  One-shot lifecycle logging (connect/disconnect, group join/leave, producer init) is
  unchanged and still `info`.

- Updated dependencies [a101e31]
- Updated dependencies [aa6304f]
- Updated dependencies [a101e31]
- Updated dependencies [d9d0556]
  - @kafkats/client@0.11.0

## 0.10.0

### Minor Changes

- 80b3c15: Automatic compression codec registration. When a Snappy, LZ4, or Zstd codec is needed and none is registered, the client now looks for a supported compression library (`snappy`, `snappyjs`, `lz4-napi`, `lz4`, `lz4js`, `@mongodb-js/zstd`, `zstd-napi`) and registers the first one it finds — installing the library is all that's required. The libraries are declared as optional peer dependencies so strict resolvers (Yarn PnP) allow the lookup. Manual registration via `compressionCodecs.register()` still works and takes precedence, and auto-detection can be disabled with `compressionCodecs.autoRegister = false`. Missing-codec errors now include an install hint.

  Snappy decompression now transparently handles Xerial stream framing, so batches produced by Java Kafka clients decode correctly.

- e81d3a5: Ship dual ESM + CommonJS builds. All packages now publish both `dist/index.js` (ESM) and `dist/index.cjs` (CJS) with matching `.d.ts`/`.d.cts` declarations and conditional `exports`, so `require('@kafkats/...')` works in CommonJS projects. The build pipeline moved from `tsc` + `tsc-alias` to `tsdown`.
- 089221b: Concurrent `producer.transaction()` calls now queue instead of throwing `InvalidTxnStateError`. A Kafka producer can only have one open transaction at a time (protocol constraint); previously, sharing a transactional producer across consumer handlers running with `partitionConcurrency > 1` threw the moment two batches finished together. Transactions now wait for capacity in FIFO order, making the consume-transform-produce pattern safe with a single producer.

  - Nested `transaction()` calls from inside the same producer's transaction callback throw immediately instead of deadlocking.
  - New `transaction:queued` producer event reports queue depth for observing commit-bound throughput.
  - `disconnect()` now also refuses to disconnect while transactions are queued (previously only while one was active).
  - The transaction timeout starts when the transaction begins, not while it waits in the queue.

### Patch Changes

- 8f13d86: Delivery-time consumer group metadata is now threaded through `ConsumeContext`, so `tx.sendOffsets(ctx)` can fence offset commits without exposing consumer internals. `tx.sendOffsets(ctx, offsets)` covers batched Flow transactions; the old params shape still works.
- 72ccff2: Flow-managed transactional IDs now include an internal per-process UUID alongside `applicationId` and the worker index, so replicas of the same deployment no longer fence each other's transactional producers. Explicitly configured transactional IDs are preserved unchanged.
- Updated dependencies [80b3c15]
- Updated dependencies [8f13d86]
- Updated dependencies [e81d3a5]
- Updated dependencies [089221b]
- Updated dependencies [72ccff2]
  - @kafkats/client@0.10.0

## 0.9.1

### Patch Changes

- f278cd7: fix(producer): prevent idempotent producer false-ack under leader failover

  Under `acks=all` with an idempotent producer, a batch that was sent and committed by
  the broker but whose response was lost (e.g. the partition leader is killed mid-flight)
  could exhaust its retries and then have its sequence rolled back. A subsequent batch
  reused the same base sequence, the broker answered `DUPLICATE_SEQUENCE_NUMBER` pointing
  at the prior batch's offsets, and the client resolved the _new_ batch's records with
  those offsets — acknowledging records that were never written to the log.

  On retry-exhaustion of an idempotent batch that was already put on the wire, the producer
  now reinitializes the producer id/epoch (rather than reusing the sequence) and rejects the
  affected sends, matching the Java client's handling of append-ambiguous outcomes. A
  stale-epoch guard additionally prevents a response from a previous producer epoch from
  mutating the new epoch's sequence state.

- a7f3952: fix(compression): emit LZ4 frame format for lz4-napi (Kafka rejected raw-block LZ4)

  `createLz4Codec` used `lz4-napi`'s `compress`/`uncompress`, which produce the raw LZ4
  _block_ format. Kafka's RecordBatch v2 requires the LZ4 _frame_ format (magic bytes
  `0x184D2204`), so every `lz4-napi`-compressed produce was rejected by the broker with
  `UnknownServerError` ("invalid magic bytes").

  When the `lz4-napi` instance exposes the framed API (`compressFrame`/`decompressFrame`,
  available in lz4-napi >= 2.x), the codec now uses it. Older `lz4-napi` builds that only
  expose the raw-block API now throw a clear error at codec-creation time instead of
  silently producing data the broker rejects. The `lz4` (node-lz4) and `lz4js` paths
  already use framed APIs and are unaffected.

- 9125b65: fix(consumer): static members must not send LeaveGroup on shutdown (KIP-345)

  A consumer configured with `groupInstanceId` (static membership) was sending a
  `LeaveGroup` request on graceful shutdown. Per KIP-345 a static member must not do
  this — sending `LeaveGroup` triggers an immediate group rebalance, defeating the
  purpose of static membership (cheap rolling restarts, where the member is expected
  to rejoin within `sessionTimeoutMs` with its existing partition assignment).

  `ConsumerGroup.leave()` now skips the `LeaveGroup` request when `groupInstanceId` is
  set and simply stops heartbeating, letting the broker hold the member's partitions
  until it rejoins or the session times out. Dynamic members (no `groupInstanceId`)
  continue to send `LeaveGroup` for an immediate rebalance.

- Updated dependencies [f278cd7]
- Updated dependencies [a7f3952]
- Updated dependencies [9125b65]
  - @kafkats/client@0.9.1

## 0.9.0

### Minor Changes

- 81d00ea: Various fixes from internal testing:

  - Surface internal connection and coordinator errors without crashing the process.
  - Time-bound coordinator retries for transactional producer init and consumer offset fetch/commit. Configurable via the new producer `maxBlockMs` and consumer `defaultApiTimeoutMs` options (both default 60000).
  - Re-discover the group coordinator on `NotCoordinator` during offset commit.
  - Add human-readable messages for `ProducerFenced` and `InvalidProducerEpoch`.

  Share consumer (KIP-932) reliability and correctness fixes:

  - Ride through broker loss / coordinator failover instead of dying on a single broker's transport error.
  - Gap-acknowledge control-batch and compacted offsets so the share-partition start offset advances (previously it could stall and redeliver forever).
  - Rejoin on member fencing (`FencedMemberEpoch` / `UnknownMemberId`) instead of failing fatally.
  - Deliver only records the broker actually acquired (no reprocessing of already-acked records under churn).
  - Treat recoverable per-partition fetch errors as skip-and-continue rather than fatal.
  - Fail (not retry) an acknowledgement on a leader change, matching the broker's record ownership.
  - A failed auto-acknowledgement no longer terminates the consumer; the record redelivers.
  - `stream()` surfaces fatal loop errors and applies back-pressure instead of buffering unboundedly.
  - Validate consumer config and expose `acquisitionLockTimeoutMs`.

### Patch Changes

- Updated dependencies [81d00ea]
  - @kafkats/client@0.9.0

## 0.8.0

### Minor Changes

- fe140c0: ShareConsumer: Kafka 4.2 share groups GA support (ShareFetch/ShareAcknowledge v2)
  - KIP-1206: new `acquireMode` config (`'batch_optimized'` default | `'record_limit'`) — `record_limit` strictly caps each fetch at `maxRecords`.
  - KIP-1222: new `message.renew()` to extend the acquisition lock without finalizing delivery; safe to call multiple times per message.
  - `ShareAcknowledgeResponse.acquisitionLockTimeoutMs` is now decoded on v2 responses.
  - AckManager dedupes same-offset RENEW + finalizing-ack pairs and collapses duplicate same-offset RENEWs so the wire never carries overlapping batches.
  - `@experimental` markers removed; share groups are GA in Kafka 4.2.
  - Backward compatible: against Kafka 4.1 brokers the client negotiates v1 and produces byte-identical wire output to before this change. `record_limit` and `renew()` throw with a clear "requires v2 (Kafka 4.2+)" error against older brokers.

### Patch Changes

- ca7d22f: Correctness and reliability fixes across the producer, consumer, client protocol, and flow state stores.

  ### Producer

  - `flush()` now waits for deferred drains so it no longer resolves while writes are still buffered.
  - `transactionalSend` freezes its partition set up front to avoid double-calling the partitioner.
  - Retry `TxnOffsetCommit` on retriable and rebalance-in-progress errors instead of failing the transaction.
  - Fence the producer on `OUT_OF_ORDER_SEQUENCE_NUMBER` to surface the idempotence violation rather than silently corrupting the stream.
  - Reject orphaned in-flight send promises during disconnect so callers are not left hanging.

  ### Consumer

  - Always reschedule the heartbeat after non-fatal errors, preventing the consumer from dropping out of the group.
  - Surface auto-commit errors to the consumer instead of swallowing them.
  - Clear only the successfully committed partitions on a partial commit failure so the rest are retried.
  - Fence stale fetch responses across partition replacement to avoid delivering records from a revoked assignment.

  ### Client / protocol

  - Guard against varint shift overflow in the decoder.
  - Close a `ConnectionPool.acquire` race that could hand out a connection mid-teardown.
  - Clamp the SASL reauthentication delay to the `setTimeout` maximum.
  - Don't await a response on `Produce` with `acks=0` (the broker sends none).
  - Always use the v0 response header for `ApiVersions`, matching broker behavior across versions.

  ### Share consumer

  - Release (rather than acknowledge) the last yielded message on shutdown so unprocessed records are redelivered.

  ### Flow

  - Write to the local store before the changelog (local-first ordering) to shrink the inconsistency window on crash.
  - Serialize the EOS commit triggered by a rebalance against the next message, and close the EOS rebalance offset-commit gap via an awaitable rebalance hook (shared with the consumer fix above).
  - Use stream time (not wall-clock time) for window expiry.
  - Implement hopping windows (`TimeWindows.advanceBy`).
  - Throw on `SlidingWindows` instead of silently misbehaving (not yet implemented).
  - Correct `TableGroupByNode` mapping ordering.
  - Apply retention to `reduce` and session aggregators, emitting changelog tombstones for expired state.
  - Surface checkpoint persistence errors instead of swallowing them.

  ### flow-state-lmdb

  - Make `range()` upper bound inclusive, matching the in-memory store.
  - Await `fsync` on checkpoint writes so a checkpoint is durable before it is reported complete.
  - Correct `WindowStore` time-bound math.
  - Use order-preserving signed-i64 encoding for time keys so range scans iterate in correct chronological order.

- Updated dependencies [ca7d22f]
- Updated dependencies [fe140c0]
  - @kafkats/client@0.8.0

## 0.7.0

### Minor Changes

- ec411b1: Fix flow integrity for KGroupedTable aggregations

  **Breaking:** `KGroupedTable.reduce()` now requires `(adder, subtractor)` and `aggregate()` requires `(initializer, adder, subtractor)` matching Kafka Streams semantics. This ensures correct retraction behavior when source table rows are updated or deleted.

  - Add delta retraction protocol for table groupBy: emits SUB/ADD headers so downstream aggregation nodes can properly subtract old values and add new values
  - Store both grouped key and source value in the mapping store (`GroupedTableMapping`) so retractions carry the correct old value
  - Add `TableDeltaCountNode`, `TableDeltaReduceNode`, `TableDeltaAggregateNode` for delta-aware aggregations
  - Reorder changelog write-before-local-store in all store wrappers to reduce inconsistency window on crash
  - Add `restrictRestorationToSourcePartitions` flag to prevent incorrect partition filtering during changelog restoration for re-keyed stores
  - Fix checkpoint offset in exactly_once mode to prevent skipping records on restoration

### Patch Changes

- Updated dependencies [ec411b1]
  - @kafkats/client@0.7.0

## 0.6.0

### Minor Changes

- 9c3180b: ### Consumer Refactor

  Simplified the consumer fetch architecture with a buffered poll model:

  - Removed callback-based fetch approach (~600 lines removed)
  - FetchManager now uses a background fetch loop with internal buffering
  - Added `StreamOptions` with manual partition assignment support for `consumer.stream()`

  ### Rebalance Improvements

  Fixed race conditions during cooperative rebalance:

  - Rebalance is now synchronous with the poll loop via `checkAndHandleRebalance()`
  - Added `PartitionTracker` to coordinate partition ownership and in-flight handler state
  - Partition assignment protection in `OffsetManager` prevents committing offsets for revoked partitions
  - Fixed cooperative rebalance losing tracked partitions when only newly added partitions are reported

  ### Bug Fixes

  - Fixed metadata refresh deduplication incorrectly caching topic-specific requests, which caused consumers sharing a `Cluster` instance to receive wrong metadata and get 0 partitions assigned

### Patch Changes

- Updated dependencies [9c3180b]
  - @kafkats/client@0.6.0

## 0.5.0

### Minor Changes

- 31136b9: ### ACL Support

  Added Access Control List (ACL) management to the admin client:

  - `admin.describeAcls()` - Query ACLs by filter criteria
  - `admin.createAcls()` - Create ACL bindings for principals
  - `admin.deleteAcls()` - Delete ACLs matching filters

  Includes full protocol support for DescribeAcls, CreateAcls, and DeleteAcls APIs (v2-v3).

  ### Consumer Seek

  Added `consumer.seek(topic, partition, offset)` method to reposition the fetch offset for a partition. Enables replaying messages or skipping ahead to a specific offset. Works with the pause/seek/resume pattern for controlled repositioning.

  ### Documentation

  Added comprehensive KafkaJS migration guide covering client configuration, producer, consumer, transactions, and admin API differences.

### Patch Changes

- Updated dependencies [31136b9]
  - @kafkats/client@0.5.0

## 0.4.0

### Minor Changes

- 34b2c63: ### Share Groups Support

  Added KIP-932 Share Groups implementation with `ShareConsumer` class for scalable, lock-free message consumption without partition assignment.

  ### Consumer Refactoring

  - Refactored consumer to use modular batch-based processing architecture
  - Simplified stream mode with poll-based API, removing separate stream-mode module
  - Fixed `sessionLost` flag not being cleared after successful rejoin

### Patch Changes

- Updated dependencies [34b2c63]
  - @kafkats/client@0.4.0

## 0.3.0

### Minor Changes

- d7a02fe: - fix(client): fix compression
  - docs: update compression documentation

### Patch Changes

- Updated dependencies [d7a02fe]
  - @kafkats/client@0.3.0

## 0.2.0

### Minor Changes

- 58c770f: - perf(client): optional native CRC32C via @node-rs/crc32 (now an optional peer dependency) with JS fallback; faster Record/RecordBatch encoding (more single-pass, fewer intermediate allocations); encoder uses Buffer.allocUnsafe; producer avoids per-message remapping. Also adds benchmark heap snapshot runners and updates docs.
  - chore(packages): add per-package README.md plus npm metadata (keywords, homepage, repository, bugs) for @kafkats/client, @kafkats/flow, @kafkats/codec-zod,
    @kafkats/flow-state-lmdb to improve npm package visibility.

### Patch Changes

- Updated dependencies [58c770f]
  - @kafkats/client@0.2.0
