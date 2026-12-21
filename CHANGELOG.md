# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

**Note:** Version 0 of Semantic Versioning is handled differently from version 1 and above.
The minor version will be incremented upon a breaking change and the patch version will be incremented for features.

## [Unreleased]

### Fixes

### Features

### Breaking

## 2026-12-21

- richat-v14.0.0

### Fixes

- richat: a burst of large account updates no longer delays subscribers. The ingest thread published to disk replay storage through a 64 message queue behind a single serialize / compress thread, so ingest was held to that thread's speed whenever the stream exceeded it (for example when a program deploy rewrites a 1-2 MB account many times per block). The queue between ingest and storage is now deep and bounded in bytes, ingest waits only when it is over budget and never drops, the journal stays complete and in order
- richat: gRPC workers own their clients instead of passing every client through one queue shared by all workers. The shared queue cost two contended operations per client tick, so with many workers it dominated the CPU time of the process and delivery did not scale with the number of workers. A worker now walks its own clients, hands one over when a pass takes long (a client that catches up gets a 200µs slice while others wait) and watches the channel tails when nothing is to send. Fewer `apps.grpc.workers.threads` are needed
- richat: the storage collector polls an empty queue with short sleeps, it was spinning on a full core
- richat: gzip for gRPC clients uses `zlib-rs` instead of `miniz_oxide`, about 1.5x faster with a better ratio
- richat: a unary gRPC request answered from block meta (`GetSlot`, `GetBlockHeight`, `GetLatestBlockhash`, `IsBlockhashValid`) could be lost and answered `Aborted: failed to wait response` when a block meta update arrived in the same wakeup, the worker now keeps its receive futures across `select!` iterations
- richat: with several sources a slot could lose its own confirmed / finalized status, so its block never reached those streams. A confirmed / finalized slot now implies the same status for pending ancestors on the bank it was built on, never guessing between forks (metric `channel_implied_slot_status_total`)
- richat: `IsBlockhashValid` answers not valid for an unknown or expired blockhash instead of an error, like Yellowstone
- richat: PubSub starts reading each commitment one past its own tail, on a cold start it failed as lagged

### Features

- richat: `storage.collector_channel_max_bytes` (default `4GiB`), payload bytes the ingest to storage queue may hold before ingest waits
- richat: metrics `storage_write_queue_messages`, `storage_write_queue_bytes` and `storage_write_blocked_seconds_total`, and a warning in the log when ingest has to wait for storage
- richat: `apps.grpc.version` (optional), what `GetVersion` reports instead of the details of the build

### Breaking

- richat: new `storage` defaults, `compressor_threads: 4` (was 1), `collector_channel_size: 262144` (was 64), `compressor_channel_size: 8` (was 2), `writer_channel_size: 8` (was 2). After a crash the disk journal can miss more of the newest messages than before (what was still queued), a restart already resumes from the live stream

## 2026-10-21

- richat-cli-v12.0.0
- richat-client-v11.0.0
- richat-filter-v11.0.0
- richat-metrics-v2.0.0
- richat-plugin-agave-v11.0.0
- richat-proto-v11.0.0
- richat-v13.0.0
- richat-shared-v11.0.0

### Fixes

- richat, plugin-agave: gRPC servers accept and send `gzip` / `zstd` by default, like Yellowstone gRPC. Before, a client asking for compressed responses received uncompressed data, and a client sending compressed requests was rejected with `Unimplemented`. Set `compression.accept` / `compression.send` to `[]` to disable; gRPC clients (sources) still default to no compression.
- plugin-agave: parse the plugin config as JSON5 so the shipped `config.json` with `//` comments loads in both the validator and `richat-plugin-agave-config-check`; add a unit test that loads it.
- richat: when upstream recovery history is unavailable, reconnect live without `from_slot` instead of retrying the stale cursor; recognize Yellowstone's `OUT_OF_RANGE` response and reset backoff only after receiving source data.
- richat: persist recovery gaps and keep explicit client replay strict: unavailable history errors instead of silently falling back to live.
- filter: emit each matching block filter name once instead of eight times.
- richat: verify subscribe-before-filter live block delivery and that disk replay after restart does not rewind upstream recovery into fully finalized stored history.
- richat: fix inclusive disk replay cursors, bounded decoding, and handoff to the matching live commitment; cancel stale replay workers on subscription changes.
- richat: preserve journal indices and payload references across restart, handle skipped slots, and stop advertising partially evicted memory slots.
- richat: keep the highest account write version in committed streams and reconstructed blocks when updates arrive out of order.
- richat: fix the gRPC blockhash cache cleanup. It removed valid blockhashes and kept expired ones forever: about one entry per slot (~200k/day), with a full scan on every finalized slot. `isBlockhashValid` also missed recent blockhashes. Now only block meta adds blockhashes, and entries are dropped once the finalized block height passes their last valid block height.
- richat: stop reading gRPC subscribe requests once the response stream ends (lagged, error or dropped). A client that kept its request stream open after an error left the subscription, its filter and its `grpc_subscribe_total` gauge alive until the connection closed.
- richat: on storage start, remove segment files that the metadata does not reference. A crash between creating or deleting a segment file and committing metadata left files that were never trimmed. A created one also blocked the next rotation with `AlreadyExists` on every restart.
- richat, shared: bound `x_subscription_id` metric labels: the value comes from a client header and every distinct value created ~35 series that were never removed; only the first `metrics.max_subscription_ids` (default 1024) values are kept, the rest is reported as `other`, values are truncated to 64 bytes.
- richat: reconnect a source that sends nothing (data or ping) for `reconnect.idle_timeout` (default 30s, `null` to disable); before, an upstream that kept the connection alive but stopped sending stalled ingestion forever.
- richat: wait for the reconnect backoff before resubscribing when an upstream rejects replay history while other sources move the replay slot; before, it was redialed ~2.5 times per second.
- richat: bound not finalized per-slot state with `channel.max_unfinalized_slots` (default 1024): when finalized stalls, or a source never sends it, the oldest slots are dropped (`channel_unfinalized_slots_dropped_total`, new `channel_unfinalized_slots_total` gauge) instead of growing without limit.
- richat: cap the storage metadata RocksDB WAL (64MiB) and rotate its info LOG (16MiB, 4 files); the slowly written `slots` column family pinned up to ~2GiB of WAL, replayed on every restart.
- richat: pubsub removes a client's subscriptions when its websocket closes; before, removal ran at upgrade time, so subscriptions of disconnected clients stayed matched forever.

### Features

- richat: encode each gRPC subscribe update once per message and filter output shape and share the bytes between clients; per client only the `filters` field is encoded. `grpc.workers.encoded_cached_max` (default `64MiB` per worker and commitment) bounds the shared encodings.
- filter: add `encode_cache` with `EncodeCache` and `SharedEncodedUpdate` to share an encoded update body between subscribers.
- richat: store shared replay payloads once with commitment publication references; skip excluded commitments before protobuf decoding and defer backpressured clients without stalling ready replays.
- richat: verify `from_slot` with the official Yellowstone protobuf client over HTTP/2, including blocks, accounts, transactions, and repeated requests; remove the blanket `blocks are not possible to replay` rejection.
- richat: support `from_slot` at every commitment, including complete blocks; configure disk history with `storage.commitments` (default `[processed]`) and `max_slots` (unchanged default 1024, tested with 3000).

- proto: upgrade `yellowstone-grpc-proto` to `14.0.1` (Alpenglow): `bank_id` on account, slot, transaction, transaction status, entry, block meta and block updates; `SubscribeUpdateBlockFooter` (tag `12`) with structured certificates and `SubscribeUpdateEntryUpdateParent` (tag `13`); `convert_to::create_block_footer_from_wincode` builds the Yellowstone footer from the wincode `VersionedBlockFooter`.
- plugin-agave: encode `bank_id` from `update_account_for_bank`, `update_bank_status`, `notify_transaction_for_bank`, `notify_entry_for_bank`, `notify_block_metadata_for_bank` and `notify_block_footer` (raw and prost encoders).
- filter: parse `bank_id` (`0` is reported as no bank); new `block_footer` filter (`include_certificates`) and `entry.include_update_parent`; Richat-only block footers and entry update parents are parsed and served as Yellowstone tags `12` / `13` instead of being skipped.
- richat: fork-aware channel for Alpenglow: per-slot state is kept per candidate bank and a `Block` is built per candidate; confirmed / finalized streams get only the data of the candidate selected by the confirmed status (the bank of a status with `bank_id`, otherwise the confirmed bank, otherwise the latest candidate); data of a bank cleared by `EntryUpdateParent` is dropped, including later messages; processed keeps every candidate with its `bank_id`; disk replay stores the same streams.
- richat: subscribe to block footers and entry update parents upstream (Richat `enable_block_footers` / `enable_entry_update_parents`, Yellowstone `block_footer.include_certificates` / `entry.include_update_parent`) and serve the `block_footer` filter downstream; gRPC `getLatestBlockhash` / `isBlockhashValid` follow the confirmed candidate and forget cleared ones.
- richat: with several sources (`dedup_required`), bank-scoped messages of a slot are taken from the first source that sent one, because `bank_id` is local to the node; messages without bank still race.
- cli: print `bankId`, Yellowstone block footers and entry update parents; `stream grpc` flags `--entries-include-update-parent`, `--block-footer`, `--block-footer-include-certificates`.
- plugin-agave: encode messages before taking the ring buffer lock, drop evicted payloads and wake receivers after releasing it, and skip disabled notifications without touching the payload refcount.
- filter: reserve the exact encoded length before encoding a `FilteredUpdate` (one allocation instead of repeated `Vec` growth).
- richat: cache per-client gRPC subscribe message counters instead of a metrics registry lookup per message.
- client: gRPC defaults raised for high-volume streams: `initial_connection_window_size` 64MiB, `initial_stream_window_size` 32MiB, `max_decoding_message_size` 16MiB.
- richat: pubsub `tcp_nodelay` defaults to `true`; gRPC `messages_cached_max` defaults to `16_384`; example config uses `parser: limited` for sources.
- richat: pubsub matches messages through per-commitment indexes (`accountSubscribe` by pubkey, `programSubscribe` by owner, `signatureSubscribe` by signature, `logsSubscribe` mentions by pubkey), so a message costs O(candidate subscriptions) instead of a scan of every subscription of the method; each notification is encoded once per subscription and delivered only to its clients through a bounded per-client queue (`notifications_messages_max_count` entries) instead of a broadcast every client filters; a full queue drops that client (`lagged: len`) without blocking the tracker; per-client sent counters and subscription gauges are cached.

### Breaking

- plugin-agave: every `notifications` option (`deshred_transactions`, `deshred_transactions_alt_resolution`, `contact_info`, `block_footers`) is enabled by default, like Yellowstone gRPC; set them to `false` to keep the previous behaviour. Richat stream clients still receive these messages only when they enable them in `RichatFilter`.
- plugin-agave, filter, proto: `bank_id` arguments / fields on `ProtobufMessage`, encoders and `Message*` types; `SubscribeRequest` has new `block_footer` field and `SubscribeRequestFilterEntry` has `include_update_parent`.
- filter: `FilteredUpdate::encode` takes `&mut Vec<u8>` instead of `impl BufMut`.
- metrics: `ConfigMetrics` has a new `max_subscription_ids` field.
- richat: new disk chunks record commitment streams and blocks. Old processed-only chunks remain readable, but new chunks cannot be read by older binaries.

## 2026-09-10

- richat-cli-v11.0.0
- richat-client-v10.0.0
- richat-filter-v10.0.0
- richat-plugin-agave-v10.0.0
- richat-proto-v10.0.0
- richat-v12.0.0
- richat-shared-v10.0.0

### Fixes

- plugin-agave: encode `commission_bps` in raw `Reward` encoder (was missing, prost and raw outputs differed)

### Features

- proto: support transaction message `V1` (SIMD-0385) with `TransactionConfig` in `convert_to` / `convert_from`
- plugin-agave: encode transaction message `V1` (SIMD-0385) in raw encoder
- richat: support transaction message `V1` in pubsub `accounts` encoding
- proto: support `RewardType::DeactivatedStake`
- filter: reject unsupported Yellowstone filters (`cuckoo_*`, `token_accounts`) with `FieldNotSupported`
- proto: Richat-only updates `SubscribeUpdateRichat` (tags `100+` in the `SubscribeUpdate` stream): deshred transactions, gossip contact info (add / remove), Alpenglow block footers and entry / deshred update parents; `RichatFilter` gets `enable_deshred_transactions`, `enable_contact_info`, `enable_block_footers`, `enable_entry_update_parents` (all disabled by default)
- plugin-agave: implement `notify_deshred_transaction`, `notify_deshred_update_parent`, `notify_entry_update_parent`, `notify_block_footer`, `notify_contact_info`, `notify_contact_info_removed` (agave 4.1–4.3), opt-in via new `notifications` config section (`deshred_transactions`, `deshred_transactions_alt_resolution`, `contact_info`, `block_footers`)
- filter: Richat-only updates are reported as `MessageParseError::InvalidUpdateMessage("Richat")` and skipped by `richat`
- cli: `stream richat` flags `--enable-deshred-transactions`, `--enable-contact-info`, `--enable-block-footers`, `--enable-entry-update-parents`, prints / verifies Richat-only updates

### Breaking

- richat: upgrade to agave 4.3 (bank-scoped geyser callbacks, solana-message v4, yellowstone-grpc-proto 12.7)
- proto: remove `create_status_*` helpers, `solana-message-v3` / `solana-transaction-v3` / `solana-account-v3` aliases are no longer needed
- plugin-agave: `ProtobufMessage::get_slot` returns `Option<Slot>` (contact info messages are not tied to a slot)

## 2026-05-20

- richat-cli-v10.0.0
- richat-client-v9.0.0
- richat-filter-v9.0.0
- richat-plugin-agave-v9.0.0
- richat-proto-v9.0.0
- richat-v11.0.0
- richat-shared-v9.0.0

### Breaking

- richat: upgrade to agave 4.0 ([#211](https://github.com/lamports-dev/richat/pull/211))

## 2026-05-19

- richat-v10.1.0

### Features

- richat: add subscribe handshake observability ([#207](https://github.com/lamports-dev/richat/pull/207))

## 2026-04-30

- richat-v10.0.0

### Fixes

- richat: fix unknown unsubscribe id handler in pubsub ([#209](https://github.com/lamports-dev/richat/pull/209))

### Breaking

- richat: remove entries from subscribe_accounts subscription ([#210](https://github.com/lamports-dev/richat/pull/210))

## 2026-04-16

- richat-v9.1.0

### Features

- richat: add entries to subscribe_accounts subscription ([#205](https://github.com/lamports-dev/richat/pull/205))

## 2026-04-06

- richat-v9.0.1

### Fixes

- richat: fix client removal in pubsub ([#204](https://github.com/lamports-dev/richat/pull/204))

## 2026-04-04

- richat-v9.0.0

### Breaking

- richat: use RocksDB + files to store messages on disk ([#203](https://github.com/lamports-dev/richat/pull/203))

## 2026-03-17

- richat-v8.2.2

### Fixes

- richat: fix gRPC subscribe streams stalling under high message throughput ([#198](https://github.com/lamports-dev/richat/pull/198))

## 2026-03-13

- richat-cli-v9.0.2

### Fixes

- cli: show version on stream subscription ([#197](https://github.com/lamports-dev/richat/pull/197))

## 2026-03-12

- richat-v8.2.1

### Fixes

- richat: fix not available replay detection ([#196](https://github.com/lamports-dev/richat/pull/196))

## 2026-03-09

- richat-v8.2.0

### Features

- richat: add `exclude_on_finish` source config option ([#193](https://github.com/lamports-dev/richat/pull/193))

## 2026-02-16

- richat-cli-v9.0.1
- richat-client-v8.1.1
- richat-plugin-agave-v8.1.1
- richat-v8.1.1
- richat-shared-v8.0.1

### Fixes

- richat: update rustls ([#190](https://github.com/lamports-dev/richat/pull/190))

## 2026-02-09

- richat-client-v8.1.0

### Features

- client: geyser access from client ([#189](https://github.com/lamports-dev/richat/pull/189))

## 2026-01-25

- richat-filter-v8.1.0
- richat-plugin-agave-v8.1.0
- richat-v8.1.0

### Breaking

- richat: move benches to separate crate ([#188](https://github.com/lamports-dev/richat/pull/188))

## 2026-01-25

- richat-cli-v9.0.0
- richat-client-v8.0.0
- richat-filter-v8.0.0
- richat-plugin-agave-v8.0.0
- richat-proto-v8.0.0
- richat-v8.0.0
- richat-shared-v8.0.0

### Features

- richat: rm `solana-sdk` ([#174](https://github.com/lamports-dev/richat/pull/174))
- richat: use channel per source ([#175](https://github.com/lamports-dev/richat/pull/175))
- richat: use `kanal` instead of `tokio::sync::mpsc` ([#176](https://github.com/lamports-dev/richat/pull/176))
- richat: exit code 2 if replay is not available ([#177](https://github.com/lamports-dev/richat/pull/177))
- filter: move fn update_write_version ([#178](https://github.com/lamports-dev/richat/pull/178))
- filter: account keys limited parser ([#179](https://github.com/lamports-dev/richat/pull/179))
- filter: add parse benchmark ([#180](https://github.com/lamports-dev/richat/pull/180))
- richat: handle phantom account updates with normal updates ([#181](https://github.com/lamports-dev/richat/pull/181))
- richat: add SIGUSR1 signal handling for dynamic source reload ([#184](https://github.com/lamports-dev/richat/pull/184))
- richat: use SIGHUP instead of SIGUSR1 ([#185](https://github.com/lamports-dev/richat/pull/185))

### Breaking

- richat: upgrade to 3.1 ([#186](https://github.com/lamports-dev/richat/pull/186))

## 2025-12-22

- richat-shared-v7.2.0

### Features

- shared: add config loading ([#169](https://github.com/lamports-dev/richat/pull/169))

## 2025-12-08

- richat-shared-v7.1.0

### Features

- shared: add tracing feature ([#166](https://github.com/lamports-dev/richat/pull/166))

## 2025-11-27

- richat-v7.1.2

### Fixes

- richat: use global from_slot in sources ([#162](https://github.com/lamports-dev/richat/pull/162))

## 2025-11-18

- richat-v7.1.1

### Fixes

- richat: output source name on error ([#160](https://github.com/lamports-dev/richat/pull/160))

## 2025-11-17

- richat-v7.1.0

### Features

- richat: add block meta to `subscribe_accounts` ([#158](https://github.com/lamports-dev/richat/pull/158))

## 2025-11-14

- richat-cli-v8.0.0
- richat-client-v7.0.0
- richat-filter-v7.0.0
- richat-plugin-agave-v7.0.0
- richat-proto-v7.0.0
- richat-v7.0.0
- richat-shared-v7.0.0

### Breaking

- richat: upgrade edition to 2024 ([#159](https://github.com/lamports-dev/richat/pull/159))

## 2025-11-11

- richat-cli-v7.2.0

### Features

- cli: improve logs ([#157](https://github.com/lamports-dev/richat/pull/157))

## 2025-11-08

- richat-v6.2.0

### Features

- richat: use lock-free for clients queue ([#155](https://github.com/lamports-dev/richat/pull/155))
- richat: small sleep in worker if no work with subscriptions ([#156](https://github.com/lamports-dev/richat/pull/156))

## 2025-11-06

- richat-cli-v7.1.0
- richat-client-v6.1.0
- richat-filter-v6.1.0
- richat-plugin-agave-v6.1.0
- richat-v6.1.0
- richat-shared-v6.1.0

### Features

- richat: add metric `channel_events_received` ([#153](https://github.com/lamports-dev/richat/pull/153))
- shared: support size suffix ([#154](https://github.com/lamports-dev/richat/pull/154))

## 2025-10-24

- richat-cli-v7.0.0
- richat-client-v6.0.0
- richat-filter-v6.0.0
- richat-plugin-agave-v6.0.0
- richat-proto-v6.0.0
- richat-v6.0.0
- richat-shared-v6.0.0

### Fixes

- richat: fix `ping_interval` typo ([#148](https://github.com/lamports-dev/richat/pull/148))
- richat: fix `x_tokens` typo ([#149](https://github.com/lamports-dev/richat/pull/149))

### Breaking

- richat: upgrade to agave 3.0 ([#146](https://github.com/lamports-dev/richat/pull/146))

## 2025-10-07

- richat-cli-v6.1.0
- richat-client-v5.1.0
- richat-proto-v5.1.0
- richat-v5.1.0

### Fixes

- richat: use IntMap from solana-nohash-hasher ([#144](https://github.com/lamports-dev/richat/pull/144))

### Features

- richat: impl subscribe_accounts ([#140](https://github.com/lamports-dev/richat/pull/140))

## 2025-09-17

- richat-v5.0.1

### Fixes

- richat: fix channel lagged for gRPC/unary ([#142](https://github.com/lamports-dev/richat/pull/142))

## 2025-09-13

- richat-shared-v5.1.0

### Features

- shared: allow extra headers in RpcRequestProcessor ([#141](https://github.com/lamports-dev/richat/pull/141))

## 2025-08-20

- richat-cli-v6.0.0
- richat-client-v5.0.0
- richat-filter-v5.0.0
- richat-metrics-v1.0.1
- richat-plugin-agave-v5.0.0
- richat-proto-v5.0.0
- richat-v5.0.0
- richat-shared-v5.0.0

### Fixes

- cli: fix positional argument and bool options ([#132](https://github.com/lamports-dev/richat/pull/132))
- plugin: update positions in channels ([#136](https://github.com/lamports-dev/richat/pull/136))
- richat: fix default values in the config examples ([#137](https://github.com/lamports-dev/richat/pull/137))

### Features

- cli: add support of SubscribeReplayInfo ([#133](https://github.com/lamports-dev/richat/pull/133))
- richat: update yellowstone-grpc-proto ([#134](https://github.com/lamports-dev/richat/pull/134))
- richat: support replay from disk ([#135](https://github.com/lamports-dev/richat/pull/135))

## 2025-08-06

- richat-metrics-v1.0.0
- richat-plugin-agave-v4.1.0
- richat-v4.1.0
- richat-shared-v4.1.0

### Features

- metrics: add crate ([#6](https://github.com/lamports-dev/richat/pull/131))

## 2025-07-22

- richat-plugin-agave-v4.0.1
- richat-v4.0.1

### Fixes

- richat: fix allocation for entries during dedup ([#130](https://github.com/lamports-dev/richat/pull/130))

### Features

- plugin: add feature `plugin` ([#129](https://github.com/lamports-dev/richat/pull/129))

## 2025-07-10

- richat-cli-v5.0.0
- richat-client-v4.0.0
- richat-filter-v4.0.0
- richat-plugin-agave-v4.0.0
- richat-proto-v4.0.0
- richat-v4.0.0
- richat-shared-v4.0.0

### Features

- plugin: bump to agave 2.3 ([#128](https://github.com/lamports-dev/richat/pull/128))

## 2025-07-10

- richat-cli-v4.6.0
- richat-client-v3.6.0
- richat-filter-v3.6.0
- richat-plugin-agave-v3.6.0
- richat-proto-v3.2.0
- richat-v3.7.0
- richat-shared-v3.6.0

### Fixes

- filter: fix memcmp decode data in the config ([#118](https://github.com/lamports-dev/richat/pull/118))
- richat: do not send Block message to connected richat ([#122](https://github.com/lamports-dev/richat/pull/122))
- plugin: disable accounts on snapshot loading ([#124](https://github.com/lamports-dev/richat/pull/124))
- richat: use flag instead of counter in client state ([#125](https://github.com/lamports-dev/richat/pull/125))

### Features

- proto: add version to quic response ([#115](https://github.com/lamports-dev/richat/pull/115))
- richat: use jemalloc ([#117](https://github.com/lamports-dev/richat/pull/117))
- shared: parse affinity with stride in range ([#120](https://github.com/lamports-dev/richat/pull/120))
- richat: use Mutex instead of RwLock in channels ([#126](https://github.com/lamports-dev/richat/pull/126))
- plugin: remove direct bytes dep ([#127](https://github.com/lamports-dev/richat/pull/127))

### Breaking

- richat: replay only processed commitment ([#116](https://github.com/lamports-dev/richat/pull/116))

## 2025-05-30

- richat-cli-v4.5.0
- richat-client-v3.5.0
- richat-filter-v3.5.0
- richat-plugin-agave-v3.5.0
- richat-proto-v3.1.0
- richat-v3.6.0
- richat-shared-v3.5.0

### Fixes

- richat: receive all slot statuses for confirmed / finalized ([#113](https://github.com/lamports-dev/richat/pull/113))

### Features

- richat: impl `SubscribeReplayInfo` ([#109](https://github.com/lamports-dev/richat/pull/109))
- richat: faster account messages deduper ([#110](https://github.com/lamports-dev/richat/pull/110))
- richat: remove tcp ([#111](https://github.com/lamports-dev/richat/pull/111))
- richat: use foldhash for performance ([#112](https://github.com/lamports-dev/richat/pull/112))
- shared: affinity by relative cores ([#114](https://github.com/lamports-dev/richat/pull/114))

## 2025-05-03

- richat-cli-v4.4.0
- richat-client-v3.4.0
- richat-filter-v3.4.0
- richat-plugin-agave-v3.4.0
- richat-v3.5.0
- richat-shared-v3.4.0

### Features

- richat: detailed mismatch error message ([#107](https://github.com/lamports-dev/richat/pull/107))
- shared: `accept Vec<u8>` instead of `serde_json::Value` ([#107](https://github.com/lamports-dev/richat/pull/107))

## 2025-04-21

- richat-cli-v4.3.0
- richat-client-v3.3.0
- richat-filter-v3.3.0
- richat-plugin-agave-v3.3.0
- richat-v3.4.0
- richat-shared-v3.3.0

### Features

- shared: add jsonrpc feature ([#104](https://github.com/lamports-dev/richat/pull/104))

## 2025-04-12

- richat-cli-v4.2.0
- richat-client-v3.2.0
- richat-filter-v3.2.0
- richat-plugin-agave-v3.2.0
- richat-v3.3.0
- richat-shared-v3.2.0

### Features

- richat: use metrics.rs ([#101](https://github.com/lamports-dev/richat/pull/101))

## 2025-04-09

- richat-cli-v4.1.0
- richat-client-v3.1.0
- richat-filter-v3.1.0
- richat-plugin-agave-v3.1.0
- richat-v3.2.0
- richat-shared-v3.1.0

### Features

- shared: support ready and health endpoints on metrics server ([#97](https://github.com/lamports-dev/richat/pull/97))
- shared: use affinity only on linux ([#99](https://github.com/lamports-dev/richat/pull/99))

## 2025-03-19

- richat-v3.1.0

### Fixes

- richat: do not update head on new filter with same commitment ([#88](https://github.com/lamports-dev/richat/pull/88))
- richat: push messages even after SlotStatus ([#89](https://github.com/lamports-dev/richat/pull/89))

### Features

- richat: add metrics ([#90](https://github.com/lamports-dev/richat/pull/90))

## 2025-03-12

- cli-v4.0.0
- client-v3.0.0
- filter-v3.0.0
- plugin-agave-v3.0.0
- proto-v3.0.0
- richat-v3.0.0
- shared-v3.0.0

### Breaking

- solana: upgrade to v2.2 ([#85](https://github.com/lamports-dev/richat/pull/85))

## 2025-03-12

- richat-cli-v3.0.0
- richat-filter-v2.4.1

### Breaking

- cli: add dragon's mouth support ([#83](https://github.com/lamports-dev/richat/pull/83))

## 2025-03-06

- richat-cli-v2.2.2
- richat-plugin-agave-v2.1.1
- richat-v2.3.1

### Fixes

- rustls: install CryptoProvider ([#82](https://github.com/lamports-dev/richat/pull/82))

## 2025-02-22

- richat-shared-v2.5.0

### Features

- shared: add features ([#77](https://github.com/lamports-dev/richat/pull/77))

## 2025-02-20

- richat-cli-v2.2.1
- richat-filter-v2.4.0
- richat-v2.3.0
- richat-shared-v2.4.0

### Features

- shared: use `five8` to encode/decode ([#70](https://github.com/lamports-dev/richat/pull/70))
- shared: use `slab` for `Shutdown` ([#75](https://github.com/lamports-dev/richat/pull/75))

### Breaking

- filter: encode with slices ([#73](https://github.com/lamports-dev/richat/pull/73))
- richat: remove parser thread ([#74](https://github.com/lamports-dev/richat/pull/74))
- richat: support multiple sources ([#76](https://github.com/lamports-dev/richat/pull/76))

## 2025-02-11

- richat-cli-v2.2.0
- richat-client-v2.2.0
- richat-filter-v2.3.0
- richat-plugin-agave-v2.1.0
- richat-proto-v2.1.0
- richat-v2.2.0
- richat-shared-v2.3.0

### Fixes

- richat: remove extra lock on clients queue ([#49](https://github.com/lamports-dev/richat/pull/49))
- plugin-agave: set `nodelay` correctly for Tcp ([#53](https://github.com/lamports-dev/richat/pull/53))
- richat: add minimal sleep ([#54](https://github.com/lamports-dev/richat/pull/54))
- richat: consume dragons mouth stream ([#62](https://github.com/lamports-dev/richat/pull/62))
- richat: fix slot status ([#66](https://github.com/lamports-dev/richat/pull/66))

### Features

- cli: add bin `richat-track` ([#51](https://github.com/lamports-dev/richat/pull/51))
- richat: change logs and metrics in the config ([#64](https://github.com/lamports-dev/richat/pull/64))
- richat: add solana pubsub ([#65](https://github.com/lamports-dev/richat/pull/65))
- richat: add metrics (backport of [private#5](https://github.com/lamports-dev/richat-private/pull/5)) ([#69](https://github.com/lamports-dev/richat/pull/69))

### Breaking

- plugin-agave,richat: remove `max_slots` ([#68](https://github.com/lamports-dev/richat/pull/68))

## 2025-01-22

- filter-v2.2.0
- richat-v2.1.0

### Features

- richat: add metrics (backport of [private#1](https://github.com/lamports-dev/richat-private/pull/1)) ([#44](https://github.com/lamports-dev/richat/pull/44))
- richat: add downstream server (backport of [private#3](https://github.com/lamports-dev/richat-private/pull/3)) ([#46](https://github.com/lamports-dev/richat/pull/46))

## 2025-01-19

- cli-v2.1.0
- client-v2.1.0
- filter-v2.1.0
- richat-v2.0.0
- shared-v2.1.0

### Features

- richat: impl gRPC dragon's mouth ([#42](https://github.com/lamports-dev/richat/pull/42))

## 2025-01-14

- cli-v2.0.0
- cli-v1.0.0
- client-v2.0.0
- client-v1.0.0
- filter-v2.0.0
- filter-v1.0.0
- plugin-agave-v2.0.0
- plugin-agave-v1.0.0
- proto-v2.0.0
- proto-v1.0.0
- shared-v2.0.0
- shared-v1.0.0
