use {
    super::*,
    crate::{config::ConfigStorage, storage::segments::ChunkCompression},
    prost::Message as _,
    richat_filter::{config::ConfigFilter, filter::Filter},
    richat_proto::geyser::{
        SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeRequestFilterBlocks,
        SubscribeRequestFilterEntry, SubscribeRequestFilterSlots, SubscribeUpdate,
        SubscribeUpdateAccount, SubscribeUpdateAccountInfo, SubscribeUpdateBlockFooter,
        SubscribeUpdateBlockMeta, SubscribeUpdateEntry, SubscribeUpdateEntryUpdateParent,
        SubscribeUpdateSlot, SubscribeUpdateTransaction, SubscribeUpdateTransactionInfo,
        subscribe_update::UpdateOneof,
    },
    std::{borrow::Cow, thread, time::Instant},
};

const LEVELS: [CommitmentLevel; 3] = [
    CommitmentLevel::Processed,
    CommitmentLevel::Confirmed,
    CommitmentLevel::Finalized,
];

fn request(level: CommitmentLevel) -> SubscribeRequest {
    SubscribeRequest {
        commitment: Some(match level {
            CommitmentLevel::Processed => 0,
            CommitmentLevel::Confirmed => 1,
            CommitmentLevel::Finalized => 2,
        }),
        slots: HashMap::from([(
            "slots".into(),
            SubscribeRequestFilterSlots {
                filter_by_commitment: Some(true),
                ..Default::default()
            },
        )]),
        accounts: HashMap::from([("accounts".into(), SubscribeRequestFilterAccounts::default())]),
        blocks: HashMap::from([(
            "blocks".into(),
            SubscribeRequestFilterBlocks {
                include_accounts: Some(true),
                include_transactions: Some(true),
                include_entries: Some(true),
                ..Default::default()
            },
        )]),
        transactions: HashMap::from([("transactions".into(), Default::default())]),
        transactions_status: HashMap::from([("status".into(), Default::default())]),
        blocks_meta: HashMap::from([("meta".into(), Default::default())]),
        entry: HashMap::from([(
            "entries".into(),
            SubscribeRequestFilterEntry {
                include_update_parent: Some(true),
            },
        )]),
        block_footer: HashMap::from([("footer".into(), Default::default())]),
        ..Default::default()
    }
}

fn filter(level: CommitmentLevel) -> Filter {
    Filter::new(&ConfigFilter::try_from(request(level)).unwrap())
}

fn message(update: UpdateOneof, parser: MessageParserEncoding) -> Message {
    Message::parse(
        Cow::Owned(
            SubscribeUpdate {
                filters: vec![],
                update_oneof: Some(update),
                created_at: Some(prost_types::Timestamp {
                    seconds: 1,
                    nanos: 0,
                }),
            }
            .encode_to_vec(),
        ),
        parser,
    )
    .unwrap()
}

fn status(slot: Slot, status: SlotStatus) -> UpdateOneof {
    status_bank(slot, status, None)
}

fn status_bank(slot: Slot, status: SlotStatus, bank_id: Option<BankId>) -> UpdateOneof {
    UpdateOneof::Slot(SubscribeUpdateSlot {
        slot,
        parent: Some(slot.saturating_sub(1)),
        status: status as i32,
        dead_error: None,
        bank_id,
    })
}

fn account(slot: Slot, version: u64) -> UpdateOneof {
    account_bank(slot, version, None)
}

fn account_bank(slot: Slot, version: u64, bank_id: Option<BankId>) -> UpdateOneof {
    UpdateOneof::Account(SubscribeUpdateAccount {
        slot,
        bank_id,
        is_startup: false,
        account: Some(SubscribeUpdateAccountInfo {
            pubkey: vec![1; 32],
            owner: vec![2; 32],
            lamports: version,
            write_version: version,
            data: vec![3; 100],
            ..Default::default()
        }),
    })
}

fn transaction(slot: Slot) -> UpdateOneof {
    transaction_bank(slot, 0)
}

fn transaction_bank(slot: Slot, bank_id: BankId) -> UpdateOneof {
    use richat_proto::solana::storage::confirmed_block::{
        Message as TransactionMessage, MessageHeader, Transaction, TransactionStatusMeta,
    };
    UpdateOneof::Transaction(SubscribeUpdateTransaction {
        slot,
        bank_id,
        transaction: Some(SubscribeUpdateTransactionInfo {
            signature: vec![5; 64],
            transaction: Some(Transaction {
                signatures: vec![vec![5; 64]],
                message: Some(TransactionMessage {
                    header: Some(MessageHeader {
                        num_required_signatures: 1,
                        ..Default::default()
                    }),
                    account_keys: vec![vec![1; 32]],
                    recent_blockhash: vec![6; 32],
                    ..Default::default()
                }),
            }),
            meta: Some(TransactionStatusMeta {
                pre_balances: vec![10],
                post_balances: vec![9],
                ..Default::default()
            }),
            ..Default::default()
        }),
    })
}

fn block(slot: Slot) -> Vec<UpdateOneof> {
    vec![
        status(slot, SlotStatus::SlotCreatedBank),
        account(slot, 1),
        account(slot, 2),
        transaction(slot),
        UpdateOneof::Entry(SubscribeUpdateEntry {
            slot,
            hash: vec![4; 32],
            executed_transaction_count: 1,
            ..Default::default()
        }),
        UpdateOneof::BlockMeta(SubscribeUpdateBlockMeta {
            slot,
            parent_slot: slot - 1,
            block_height: Some(
                richat_proto::solana::storage::confirmed_block::BlockHeight { block_height: slot },
            ),
            entries_count: 1,
            executed_transaction_count: 1,
            ..Default::default()
        }),
        status(slot, SlotStatus::SlotProcessed),
        status(slot, SlotStatus::SlotConfirmed),
        status(slot, SlotStatus::SlotFinalized),
    ]
}

fn output(message: &ParsedMessage, level: CommitmentLevel) -> Vec<SubscribeUpdate> {
    filter(level)
        .get_updates_ref(message.into(), level)
        .iter()
        .map(|update| SubscribeUpdate::decode(update.encode_to_vec().as_slice()).unwrap())
        .collect()
}

fn update_slot(update: &SubscribeUpdate) -> Slot {
    match update.update_oneof.as_ref().unwrap() {
        UpdateOneof::Slot(msg) => msg.slot,
        UpdateOneof::Account(msg) => msg.slot,
        UpdateOneof::Entry(msg) => msg.slot,
        UpdateOneof::BlockMeta(msg) => msg.slot,
        UpdateOneof::Block(msg) => msg.slot,
        UpdateOneof::Transaction(msg) => msg.slot,
        UpdateOneof::TransactionStatus(msg) => msg.slot,
        UpdateOneof::BlockFooter(msg) => msg.slot,
        UpdateOneof::EntryUpdateParent(msg) => msg.slot,
        _ => panic!("unexpected test update"),
    }
}

/// Data of one Alpenglow candidate bank of the slot
fn candidate(slot: Slot, bank_id: BankId) -> Vec<UpdateOneof> {
    vec![
        status_bank(slot, SlotStatus::SlotCreatedBank, Some(bank_id)),
        account_bank(slot, bank_id * 10, Some(bank_id)),
        transaction_bank(slot, bank_id),
        UpdateOneof::Entry(SubscribeUpdateEntry {
            slot,
            hash: vec![4; 32],
            executed_transaction_count: 1,
            bank_id,
            ..Default::default()
        }),
        UpdateOneof::BlockMeta(SubscribeUpdateBlockMeta {
            slot,
            blockhash: format!("blockhash-{bank_id}"),
            parent_slot: slot - 1,
            block_height: Some(
                richat_proto::solana::storage::confirmed_block::BlockHeight { block_height: slot },
            ),
            entries_count: 1,
            executed_transaction_count: 1,
            bank_id,
            ..Default::default()
        }),
        UpdateOneof::BlockFooter(SubscribeUpdateBlockFooter {
            slot,
            bank_id,
            bank_hash: vec![bank_id as u8; 32],
            block_producer_time_nanos: 1,
            ..Default::default()
        }),
    ]
}

fn update_parent(slot: Slot, cleared_bank_id: BankId) -> UpdateOneof {
    UpdateOneof::EntryUpdateParent(SubscribeUpdateEntryUpdateParent {
        slot,
        cleared_bank_id,
        parent_slot: slot - 2,
        parent_block_id: vec![9; 32],
    })
}

/// `(type, bank_id)` of every non-slot update
fn update_banks(updates: &[SubscribeUpdate]) -> Vec<(&'static str, BankId)> {
    updates
        .iter()
        .filter_map(|update| match update.update_oneof.as_ref().unwrap() {
            UpdateOneof::Slot(_) => None,
            UpdateOneof::Account(msg) => Some(("account", msg.bank_id.unwrap_or_default())),
            UpdateOneof::Transaction(msg) => Some(("transaction", msg.bank_id)),
            UpdateOneof::TransactionStatus(msg) => Some(("transactionStatus", msg.bank_id)),
            UpdateOneof::Entry(msg) => Some(("entry", msg.bank_id)),
            UpdateOneof::BlockMeta(msg) => Some(("blockMeta", msg.bank_id)),
            UpdateOneof::Block(msg) => Some(("block", msg.bank_id)),
            UpdateOneof::BlockFooter(msg) => Some(("blockFooter", msg.bank_id)),
            UpdateOneof::EntryUpdateParent(msg) => Some(("entryUpdateParent", msg.cleared_bank_id)),
            _ => panic!("unexpected test update"),
        })
        .collect()
}

fn sorted<T: Ord>(mut items: Vec<T>) -> Vec<T> {
    items.sort();
    items
}

/// Every update of a complete candidate, see `candidate`
fn candidate_updates(bank_id: BankId) -> Vec<(&'static str, BankId)> {
    [
        "account",
        "block",
        "blockFooter",
        "blockMeta",
        "entry",
        "transaction",
        "transactionStatus",
    ]
    .into_iter()
    .map(|kind| (kind, bank_id))
    .collect()
}

struct Harness {
    messages: Option<Messages>,
    sender: Option<Sender>,
    threads: SpawnedThreads,
    shutdown: CancellationToken,
    parser: MessageParserEncoding,
    heads: [u64; 3],
    expected: [Vec<SubscribeUpdate>; 3],
}

impl Harness {
    fn open(
        path: &std::path::Path,
        parser: MessageParserEncoding,
        max_slots: usize,
        compression: bool,
    ) -> Self {
        Self::open_with_levels(
            path,
            parser,
            max_slots,
            compression,
            serde_json::json!(["processed", "confirmed", "finalized"]),
        )
    }

    fn open_with_levels(
        path: &std::path::Path,
        parser: MessageParserEncoding,
        max_slots: usize,
        compression: bool,
        commitments: serde_json::Value,
    ) -> Self {
        let mut config: ConfigStorage = serde_json::from_value(serde_json::json!({ "path": path, "max_slots": max_slots, "commitments": commitments, "replay_threads": 1, "replay_decode_per_tick": 2, "compressor_threads": 2 })).unwrap();
        config.chunk_target_size = 2048;
        config.segment_target_size = 4096;
        if compression {
            config.chunk_compression = Some(ChunkCompression::Zstd(1));
        }
        Self::with_storage(parser, Some(config), 8)
    }

    fn with_storage(
        parser: MessageParserEncoding,
        storage: Option<ConfigStorage>,
        max_messages: usize,
    ) -> Self {
        let shutdown = CancellationToken::new();
        let (mut messages, threads) = Messages::new(
            parser,
            ConfigChannelInner {
                max_messages,
                max_bytes: 1_000_000,
                max_unfinalized_slots: 1_024,
                storage,
            },
            false,
            true,
            false,
            shutdown.clone(),
        )
        .unwrap();
        let (sender, _) = messages.to_sender(1).unwrap();
        let heads = LEVELS.map(|level| messages.get_current_tail(level) + 1);
        Self {
            messages: Some(messages),
            sender: Some(sender),
            threads,
            shutdown,
            parser,
            heads,
            expected: Default::default(),
        }
    }

    fn messages(&self) -> &Messages {
        self.messages.as_ref().unwrap()
    }

    fn push(&mut self, update: UpdateOneof) {
        self.push_from(false, "test", update);
    }

    fn push_from(&mut self, dedup_required: bool, source: &'static str, update: UpdateOneof) {
        self.sender
            .as_mut()
            .unwrap()
            .push(dedup_required, source, message(update, self.parser));
        let receiver = self.messages().to_receiver();
        for (idx, level) in LEVELS.into_iter().enumerate() {
            while let Some(msg) = receiver.try_recv(level, self.heads[idx]).unwrap() {
                self.heads[idx] += 1;
                self.expected[idx].extend(output(&msg, level));
            }
        }
    }

    fn flush(&self) {
        // the write queue no longer holds the caller to the writer's pace, so the
        // writer may have a backlog here: fail only when it stops making progress
        let mut deadline = Instant::now() + Duration::from_secs(10);
        let expected = self.sender.as_ref().unwrap().index;
        let mut flushed = 0;
        loop {
            let index = self.messages().storage.as_ref().unwrap().next_index();
            if index >= expected {
                break;
            }
            if index > flushed {
                flushed = index;
                deadline = Instant::now() + Duration::from_secs(10);
            }
            assert!(Instant::now() < deadline, "writer did not flush");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn client(&self, from: Slot, level: CommitmentLevel) -> SubscribeClient {
        let client = SubscribeClient::new(1, 256, 256, Arc::from("test"));
        let mut state = client.state_lock();
        state.head = self
            .messages()
            .get_current_tail_with_replay(level, Some(from))
            .unwrap();
        state.commitment = level;
        state.replay_from_slot = Some(from);
        state.replay_generation = 1;
        state.recovery_epoch = self.messages().recovery_epoch(level);
        state.filter = Some(filter(level));
        assert!(
            matches!(state.head, IndexLocation::Storage(_)),
            "test must start on disk"
        );
        self.messages()
            .replay_from_storage(client.clone(), Gauge::noop(), level, 1)
            .unwrap();
        drop(state);
        client
    }

    fn finish_replay(&self, client: &SubscribeClient) -> Vec<SubscribeUpdate> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut updates = vec![];
        loop {
            while let Some(data) = client.pop_for_test() {
                updates.push(SubscribeUpdate::decode(data.unwrap().as_slice()).unwrap());
            }
            let state = client.state_lock();
            if let IndexLocation::Memory(mut head) = state.head {
                // Drain anything published just before the worker switched to memory.
                while let Some(data) = client.pop_for_test() {
                    updates.push(SubscribeUpdate::decode(data.unwrap().as_slice()).unwrap());
                }
                let receiver = self.messages().to_receiver();
                while let Some(msg) = receiver.try_recv(state.commitment, head).unwrap() {
                    head += 1;
                    if state.replay_from_slot.is_none_or(|from| msg.slot() >= from) {
                        updates.extend(output(&msg, state.commitment));
                    }
                }
                return updates;
            }
            drop(state);
            assert!(Instant::now() < deadline, "replay never joined memory");
            thread::sleep(Duration::from_millis(1));
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.sender.take();
        self.messages.take();
        for (_, thread) in self.threads.drain(..) {
            if let Some(thread) = thread {
                thread.join().unwrap().unwrap();
            }
        }
    }
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "richat-replay-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn disk_replay_matches_live_at_every_commitment_and_parser() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        for compressed in [false, true] {
            let dir = TempDir::new();
            let mut harness = Harness::open(&dir.0, parser, 3000, compressed);
            for slot in 10..25 {
                for event in block(slot) {
                    harness.push(event);
                }
            }
            harness.flush();
            for (idx, level) in LEVELS.into_iter().enumerate() {
                let client = harness.client(11, level);
                let actual = harness.finish_replay(&client);
                let expected: Vec<_> = harness.expected[idx]
                    .iter()
                    .filter(|msg| update_slot(msg) >= 11)
                    .cloned()
                    .collect();
                assert_eq!(actual, expected, "{parser:?}, {compressed}, {level:?}");
                assert_eq!(
                    actual
                        .iter()
                        .filter(|msg| matches!(msg.update_oneof, Some(UpdateOneof::Block(_))))
                        .count(),
                    14
                );
            }
        }
    }
}

#[test]
fn replay_survives_restart_and_joins_new_live_events() {
    let dir = TempDir::new();
    let mut first = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 10..15 {
        for event in block(slot) {
            first.push(event);
        }
    }
    first.flush();
    let expected = first.expected.clone();
    let next_index = first.sender.as_ref().unwrap().index;
    drop(first);
    let mut second = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    assert_eq!(second.sender.as_ref().unwrap().index, next_index);
    let upstream_resume = second
        .sender
        .as_ref()
        .unwrap()
        .global_replay_from_slot
        .clone();
    assert_eq!(
        upstream_resume.load(),
        Some(15),
        "stored finalized slots 10..=14 must not be requested upstream"
    );
    // Serve historical subscriptions before any upstream reconnect or new input.
    for (idx, level) in LEVELS.into_iter().enumerate() {
        let client = second.client(10, level);
        assert_eq!(second.finish_replay(&client), expected[idx]);
        assert_eq!(
            upstream_resume.load(),
            Some(15),
            "downstream disk replay must not rewind the upstream subscription"
        );
    }
    for event in block(16) {
        second.push(event);
    } // slot 15 skipped
    second.flush();
    for (idx, level) in LEVELS.into_iter().enumerate() {
        let client = second.client(10, level);
        let mut wanted = expected[idx].clone();
        wanted.extend(second.expected[idx].clone());
        assert_eq!(second.finish_replay(&client), wanted);
    }
}

#[test]
fn stale_replay_generation_cannot_publish_after_commitment_change() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 10..20 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    let client = SubscribeClient::new(1, 256, 256, Arc::from("test"));
    {
        let mut state = client.state_lock();
        state.head = harness
            .messages()
            .get_current_tail_with_replay(CommitmentLevel::Processed, Some(10))
            .unwrap();
        state.commitment = CommitmentLevel::Processed;
        state.filter = Some(filter(CommitmentLevel::Processed));
        state.replay_from_slot = Some(10);
        state.replay_generation = 1;
        harness
            .messages()
            .replay_from_storage(client.clone(), Gauge::noop(), CommitmentLevel::Processed, 1)
            .unwrap();
        state.commitment = CommitmentLevel::Finalized;
        state.filter = Some(filter(CommitmentLevel::Finalized));
        state.replay_generation = 2;
        harness
            .messages()
            .replay_from_storage(client.clone(), Gauge::noop(), CommitmentLevel::Finalized, 2)
            .unwrap();
    }
    assert_eq!(harness.finish_replay(&client), harness.expected[2]);
}

#[test]
fn retention_is_exactly_3000_slot_numbers_including_skips() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 1..=3001 {
        harness.push(status(slot, SlotStatus::SlotProcessed));
    }
    harness.flush();
    assert_eq!(harness.messages().get_first_available_slot(), Some(2));
    for level in LEVELS {
        assert!(
            harness
                .messages()
                .get_current_tail_with_replay(level, Some(1))
                .is_err()
        );
        assert!(matches!(
            harness
                .messages()
                .get_current_tail_with_replay(level, Some(2))
                .unwrap(),
            IndexLocation::Storage(_)
        ));
    }
    let client = harness.client(2, CommitmentLevel::Processed);
    assert_eq!(harness.finish_replay(&client).len(), 3000);
    harness.push(status(6001, SlotStatus::SlotProcessed));
    assert_eq!(
        mutex_lock(harness.messages().replay_info.as_ref().unwrap())
            .keys()
            .next(),
        Some(&6001)
    );
    // The smaller disk window must not discard still-complete local memory.
    assert!(matches!(
        harness
            .messages()
            .get_current_tail_with_replay(CommitmentLevel::Processed, Some(3001))
            .unwrap(),
        IndexLocation::Memory(_)
    ));
}

#[test]
fn evicted_slot_is_not_readvertised_when_late_status_arrives() {
    let shared = Arc::new(SharedChannel::new(2, false));
    let mut sender = SenderShared::new(&shared, 2, 10000, CommitmentLevel::Processed);
    for (index, slot) in [10, 11, 12, 10].into_iter().enumerate() {
        sender.push(
            slot,
            message(
                status(slot, SlotStatus::SlotProcessed),
                MessageParserEncoding::Prost,
            )
            .into(),
            Some(index as u64),
        );
    }
    assert!(!shared.slots_lock().contains_key(&10));
    assert_eq!(shared.get_head_by_replay_index(1), None);
    assert_eq!(shared.get_head_by_replay_index(2), Some(5));
    assert_eq!(shared.get_head_by_replay_index(4), Some(7));
}

#[test]
fn no_storage_replays_all_commitments_from_local_memory() {
    let (mut messages, threads) = Messages::new(
        MessageParserEncoding::Prost,
        ConfigChannelInner {
            max_messages: 128,
            max_bytes: 1_000_000,
            max_unfinalized_slots: 1_024,
            storage: None,
        },
        false,
        true,
        false,
        CancellationToken::new(),
    )
    .unwrap();
    assert!(threads.is_empty());
    assert!(messages.storage.is_none());
    let (mut sender, upstream_replay) = messages.to_sender(1).unwrap();
    assert_eq!(upstream_replay.load(), None);
    for slot in 10..13 {
        for event in block(slot) {
            sender.push(false, "test", message(event, MessageParserEncoding::Prost));
        }
    }
    let upstream_before = upstream_replay.load();
    for level in LEVELS {
        let IndexLocation::Memory(mut head) = messages
            .get_current_tail_with_replay(level, Some(11))
            .unwrap()
        else {
            panic!("expected memory replay")
        };
        let receiver = messages.to_receiver();
        let mut updates = vec![];
        while let Some(msg) = receiver.try_recv(level, head).unwrap() {
            head += 1;
            if msg.slot() >= 11 {
                updates.extend(output(&msg, level));
            }
        }
        assert_eq!(
            updates
                .iter()
                .filter(|msg| matches!(msg.update_oneof, Some(UpdateOneof::Block(_))))
                .count(),
            2
        );
        assert!(
            messages
                .get_current_tail_with_replay(level, Some(9))
                .is_err()
        );
        assert!(matches!(
            messages
                .get_current_tail_with_replay(level, Some(20))
                .unwrap(),
            IndexLocation::Memory(_)
        ));
    }
    assert_eq!(
        upstream_replay.load(),
        upstream_before,
        "downstream replay never changes the upstream subscription"
    );
}

#[test]
fn storage_defaults_remain_processed_and_1024_slots() {
    let config: ConfigStorage =
        serde_json::from_value(serde_json::json!({ "path": "unused" })).unwrap();
    assert_eq!(config.max_slots, 1024);
    assert_eq!(config.commitment_mask(), 1);
}

#[test]
fn only_configured_commitments_are_available_on_disk() {
    let dir = TempDir::new();
    let mut harness = Harness::open_with_levels(
        &dir.0,
        MessageParserEncoding::Prost,
        3000,
        true,
        serde_json::json!(["finalized"]),
    );
    for slot in 10..20 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    for level in [CommitmentLevel::Processed, CommitmentLevel::Confirmed] {
        assert!(
            harness
                .messages()
                .get_current_tail_with_replay(level, Some(10))
                .unwrap_err()
                .contains("not enabled")
        );
    }
    let client = harness.client(10, CommitmentLevel::Finalized);
    assert_eq!(harness.finish_replay(&client), harness.expected[2]);
}

#[test]
fn enabling_commitment_after_restart_rejects_incomplete_history() {
    let dir = TempDir::new();
    let mut first = Harness::open_with_levels(
        &dir.0,
        MessageParserEncoding::Prost,
        3000,
        true,
        serde_json::json!(["processed"]),
    );
    for slot in 10..15 {
        for event in block(slot) {
            first.push(event);
        }
    }
    first.flush();
    drop(first);
    let mut second = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 16..25 {
        for event in block(slot) {
            second.push(event);
        }
    }
    second.flush();
    assert!(
        second
            .messages()
            .get_current_tail_with_replay(CommitmentLevel::Confirmed, Some(10))
            .unwrap_err()
            .contains("predates")
    );
    let client = second.client(16, CommitmentLevel::Confirmed);
    assert_eq!(second.finish_replay(&client), second.expected[1]);
}

#[test]
fn unfinalized_restart_deduplicates_replayed_source_events() {
    let dir = TempDir::new();
    let mut first = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for event in block(10) {
        first.push(event);
    }
    let pending: Vec<_> = block(11).into_iter().filter(|event| !matches!(event, UpdateOneof::Slot(slot) if slot.status == SlotStatus::SlotFinalized as i32)).collect();
    for event in pending.clone() {
        first.push(event);
    }
    first.flush();
    let before = first.expected.clone();
    let next_index = first.sender.as_ref().unwrap().index;
    drop(first);
    let mut second = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    assert_eq!(
        second
            .sender
            .as_ref()
            .unwrap()
            .global_replay_from_slot
            .load(),
        Some(11),
        "slot 10 is complete on disk, but slot 11 still needs its finalization"
    );
    for event in pending {
        second.push(event);
    }
    assert_eq!(
        second.sender.as_ref().unwrap().index,
        next_index,
        "already durable events must not be appended again"
    );
    second.push(status(11, SlotStatus::SlotFinalized));
    for event in block(12) {
        second.push(event);
    }
    second.flush();
    let (payloads, references) = second
        .messages()
        .storage
        .as_ref()
        .unwrap()
        .read_messages_from_index(0, second.parser)
        .map(|chunk| {
            let counts = chunk.unwrap().record_counts();
            (counts.0, counts.1)
        })
        .fold((0, 0), |totals, counts| {
            (totals.0 + counts.0, totals.1 + counts.1)
        });
    assert_eq!(
        (payloads, references),
        (30, 54),
        "restart must reuse already stored payloads when the slot finalizes"
    );

    for (idx, level) in LEVELS.into_iter().enumerate() {
        let client = second.client(10, level);
        let mut expected = before[idx].clone();
        expected.extend(second.expected[idx].clone());
        assert_eq!(second.finish_replay(&client), expected);
    }
}

#[test]
fn late_data_on_unconfirmed_fork_does_not_leak_into_confirmed_stream() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    harness.push(status(10, SlotStatus::SlotCreatedBank));
    // 11 is built on 9: slot 10 is the fork
    harness.push(UpdateOneof::Slot(SubscribeUpdateSlot {
        slot: 11,
        parent: Some(9),
        status: SlotStatus::SlotConfirmed as i32,
        dead_error: None,
        bank_id: None,
    }));
    harness.push(account(10, 1));
    harness.push(account(11, 1));
    assert!(!harness.expected[1].iter().any(|update| matches!(&update.update_oneof, Some(UpdateOneof::Account(account)) if account.slot == 10)));
    assert!(harness.expected[1].iter().any(|update| matches!(&update.update_oneof, Some(UpdateOneof::Account(account)) if account.slot == 11)));
}

#[test]
fn damaged_segment_returns_data_loss_instead_of_silently_skipping_history() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 10..20 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    let first_segment = std::fs::read_dir(dir.0.join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .min()
        .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(first_segment)
        .unwrap()
        .set_len(0)
        .unwrap();
    let client = harness.client(10, CommitmentLevel::Finalized);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(result) = client.pop_for_test() {
            assert_eq!(result.unwrap_err().code(), tonic::Code::DataLoss);
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
}

// Uses the official yellowstone-grpc-proto client over a real HTTP/2 connection
// carried by an in-process duplex transport, with Richat's actual gRPC service.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn yellowstone_client_replays_blocks_and_all_event_types_without_old_rejection() {
    check_yellowstone_wire(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn yellowstone_client_subscribes_before_filter_and_receives_live_blocks() {
    check_yellowstone_wire(false).await;
}

async fn check_yellowstone_wire(replay: bool) {
    use {
        crate::grpc::server::{GrpcServer, geyser_gen::geyser_server::GeyserServer},
        hyper_util::rt::TokioIo,
        richat_proto::geyser::geyser_client::GeyserClient,
        std::{
            future::{Ready, ready},
            task::{Context, Poll},
        },
        tonic::{codegen::Service, transport::Endpoint},
    };
    struct Connector(Option<tokio::io::DuplexStream>);
    impl Service<hyper::Uri> for Connector {
        type Response = TokioIo<tokio::io::DuplexStream>;
        type Error = std::io::Error;
        type Future = Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, _: hyper::Uri) -> Self::Future {
            ready(
                self.0
                    .take()
                    .map(TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("test transport already connected")),
            )
        }
    }
    let dir = TempDir::new();
    let mut harness = if replay {
        Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true)
    } else {
        Harness::with_storage(MessageParserEncoding::Prost, None, 256)
    };
    if replay {
        for slot in 10..25 {
            for event in block(slot) {
                harness.push(event);
            }
        }
        harness.flush();
    }
    let shutdown = CancellationToken::new();
    struct CancelOnDrop(CancellationToken);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.cancel();
        }
    }
    let _cancel = CancelOnDrop(shutdown.clone());
    let (service, worker) = GrpcServer::test_service(harness.messages().clone(), shutdown.clone());
    let (client_io, server_io) = tokio::io::duplex(8192);
    let cancellation = shutdown.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(GeyserServer::new(service))
            .serve_with_incoming_shutdown(
                futures::stream::iter([Ok::<_, std::io::Error>(server_io)])
                    .chain(futures::stream::pending()),
                cancellation.cancelled(),
            )
            .await
            .unwrap();
    });
    let channel = tokio::time::timeout(
        Duration::from_secs(5),
        Endpoint::from_static("http://richat.test")
            .connect_with_connector(Connector(Some(client_io))),
    )
    .await
    .expect("connect timeout")
    .unwrap();
    let mut client = GeyserClient::new(channel);
    client
        .get_version(richat_proto::geyser::GetVersionRequest {})
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut initial = request(CommitmentLevel::Processed);
    initial.from_slot = Some(11);
    let requests = futures::stream::unfold(rx, |mut rx| async {
        rx.recv().await.map(|request| (request, rx))
    });
    let mut stream = tokio::time::timeout(Duration::from_secs(5), client.subscribe(requests))
        .await
        .expect("subscribe timeout")
        .unwrap()
        .into_inner();
    if replay {
        tx.send(initial).unwrap();
    } else {
        // Match the Node SDK usage: getVersion -> await subscribe -> write filter.
        tx.send(SubscribeRequest {
            commitment: Some(0),
            blocks: HashMap::from([(
                "filteredBlocks".into(),
                SubscribeRequestFilterBlocks {
                    account_include: vec![Pubkey::from([1; 32]).to_string()],
                    include_transactions: Some(true),
                    include_accounts: Some(false),
                    include_entries: Some(false),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        })
        .unwrap();
        // A pong acknowledges all earlier requests on the same HTTP/2 stream.
        tx.send(SubscribeRequest {
            ping: Some(richat_proto::geyser::SubscribeRequestPing { id: 42 }),
            ..Default::default()
        })
        .unwrap();
        loop {
            let update = tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Some(UpdateOneof::Pong(pong)) = update.update_oneof {
                assert_eq!(pong.id, 42);
                break;
            }
        }
        for event in block(10) {
            harness.push(event);
        }
        loop {
            let update = tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Some(UpdateOneof::Block(block)) = update.update_oneof {
                assert_eq!(update.filters, ["filteredBlocks"]);
                assert_eq!(block.slot, 10);
                assert_eq!(block.transactions.len(), 1);
                assert!(block.accounts.is_empty());
                assert!(block.entries.is_empty());
                break;
            }
        }
        // A live subscriber must stay connected across the upstream fallback.
        harness.sender.as_mut().unwrap().begin_live_epoch().unwrap();
        for event in block(1000) {
            harness.push(event);
        }
        loop {
            let update = tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Some(UpdateOneof::Block(block)) = update.update_oneof {
                assert_eq!(block.slot, 1000);
                break;
            }
        }
        // The same subscriber explicitly asking for missing history must fail,
        // never inherit the upstream-only fallback-to-live policy.
        let mut historical = request(CommitmentLevel::Processed);
        historical.from_slot = Some(10);
        tx.send(historical).unwrap();
        loop {
            match tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
            {
                Err(status) => {
                    assert_eq!(status.code(), tonic::Code::InvalidArgument);
                    assert!(status.message().contains("replay position"));
                    break;
                }
                Ok(Some(_)) => {}
                Ok(None) => panic!("missing client history must return an explicit error"),
            }
        }
    }
    if replay {
        for (round, level) in [
            CommitmentLevel::Processed,
            CommitmentLevel::Confirmed,
            CommitmentLevel::Finalized,
            CommitmentLevel::Finalized,
        ]
        .into_iter()
        .enumerate()
        {
            // The last round repeats from_slot without changing commitment.
            if round != 0 {
                let mut next = request(level);
                next.from_slot = Some(11);
                tx.send(next).unwrap();
            }
            let idx = LEVELS
                .iter()
                .position(|candidate| *candidate == level)
                .unwrap();
            let expected: Vec<_> = harness.expected[idx]
                .iter()
                .filter(|update| update_slot(update) >= 11)
                .cloned()
                .collect();
            let mut actual = vec![];
            while actual.len() < expected.len() {
                let update = tokio::time::timeout(Duration::from_secs(10), stream.message())
                    .await
                    .unwrap()
                    .expect("from_slot must not reject blocks or any other supported filter")
                    .unwrap();
                if !matches!(
                    update.update_oneof,
                    Some(UpdateOneof::Ping(_) | UpdateOneof::Pong(_))
                ) {
                    actual.push(update);
                }
            }
            assert_eq!(
                actual, expected,
                "official Yellowstone client at {level:?}, round {round}"
            );
        }
        // Exercise focused filters through the wire codec as well as the mixed stream.
        for category in 0..3 {
            let level = if category == 1 {
                CommitmentLevel::Processed
            } else {
                CommitmentLevel::Finalized
            };
            let mut focused = SubscribeRequest {
                from_slot: Some(11),
                commitment: Some(if category == 1 { 0 } else { 2 }),
                ..Default::default()
            };
            let idx = LEVELS
                .iter()
                .position(|candidate| *candidate == level)
                .unwrap();
            let expected: Vec<_> = harness.expected[idx]
                .iter()
                .filter(|update| update_slot(update) >= 11)
                .filter_map(|update| {
                    let mut update = update.clone();
                    match (&mut update.update_oneof, category) {
                        (Some(UpdateOneof::Block(block)), 0) => {
                            block.accounts.clear();
                            block.transactions.clear();
                            block.entries.clear();
                            Some(update)
                        }
                        (Some(UpdateOneof::Account(account)), 1)
                            if account.account.as_ref().unwrap().lamports == 2 =>
                        {
                            account.account.as_mut().unwrap().data = vec![3; 7];
                            Some(update)
                        }
                        (
                            Some(UpdateOneof::Transaction(_) | UpdateOneof::TransactionStatus(_)),
                            2,
                        ) => Some(update),
                        _ => None,
                    }
                })
                .collect();
            match category {
                0 => {
                    focused.blocks.insert(
                        "blocks".into(),
                        SubscribeRequestFilterBlocks {
                            include_accounts: Some(false),
                            include_transactions: Some(false),
                            include_entries: Some(false),
                            ..Default::default()
                        },
                    );
                }
                1 => {
                    use richat_proto::geyser::{
                        SubscribeRequestAccountsDataSlice, SubscribeRequestFilterAccountsFilter,
                        SubscribeRequestFilterAccountsFilterLamports,
                        subscribe_request_filter_accounts_filter::Filter as AccountFilter,
                        subscribe_request_filter_accounts_filter_lamports::Cmp,
                    };
                    focused.accounts.insert(
                        "accounts".into(),
                        SubscribeRequestFilterAccounts {
                            owner: vec![Pubkey::from([2; 32]).to_string()],
                            filters: vec![SubscribeRequestFilterAccountsFilter {
                                filter: Some(AccountFilter::Lamports(
                                    SubscribeRequestFilterAccountsFilterLamports {
                                        cmp: Some(Cmp::Eq(2)),
                                    },
                                )),
                            }],
                            ..Default::default()
                        },
                    );
                    focused
                        .accounts_data_slice
                        .push(SubscribeRequestAccountsDataSlice {
                            offset: 2,
                            length: 7,
                        });
                }
                _ => {
                    let transactions = richat_proto::geyser::SubscribeRequestFilterTransactions {
                        vote: Some(false),
                        failed: Some(false),
                        account_include: vec![Pubkey::from([1; 32]).to_string()],
                        ..Default::default()
                    };
                    focused
                        .transactions
                        .insert("transactions".into(), transactions.clone());
                    focused
                        .transactions_status
                        .insert("status".into(), transactions);
                }
            }
            tx.send(focused).unwrap();
            let mut actual = vec![];
            while actual.len() < expected.len() {
                let update = tokio::time::timeout(Duration::from_secs(10), stream.message())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                if !matches!(
                    update.update_oneof,
                    Some(UpdateOneof::Ping(_) | UpdateOneof::Pong(_))
                ) {
                    actual.push(update);
                }
            }
            assert!(!expected.is_empty());
            assert_eq!(actual, expected, "focused filter category {category}");
        }
    }
    drop(stream);
    drop(tx);
    drop(client);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    tokio::task::spawn_blocking(move || worker.join().unwrap().unwrap())
        .await
        .unwrap();
}

#[test]
fn all_commitments_share_one_payload_per_event_on_disk() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, false);
    for slot in 10..20 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    let mut payloads = 0;
    let mut references = 0;
    let mut stored_bytes = 0;
    let mut duplicated_bytes = 0;
    for chunk in harness
        .messages()
        .storage
        .as_ref()
        .unwrap()
        .read_messages_from_index(0, harness.parser)
    {
        let chunk = chunk.unwrap();
        let counts = chunk.record_counts();
        payloads += counts.0;
        references += counts.1;
        stored_bytes += counts.2;
        for record in chunk {
            let message = record.unwrap().message;
            duplicated_bytes += FilteredUpdate {
                filters: Default::default(),
                filtered_update: MessageRef::from(&message).into(),
            }
            .encode_to_vec()
            .len();
        }
    }
    assert_eq!(
        payloads, 100,
        "each of ten event payloads per slot is written only once"
    );
    assert_eq!(
        references, 180,
        "later commitment publications contain only references"
    );
    assert!(
        stored_bytes * 100 < duplicated_bytes * 60,
        "reference journal {stored_bytes} bytes vs repeated payloads {duplicated_bytes}"
    );
    eprintln!(
        "reference journal: {payloads} payloads, {references} references, {stored_bytes} bytes; repeated payload baseline: {duplicated_bytes} bytes"
    );
}

#[test]
fn backpressured_clients_do_not_block_another_replay() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 10..25 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    let blocked: Vec<_> = (0..8)
        .map(|_| harness.client(10, CommitmentLevel::Processed))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(5);
    while blocked
        .iter()
        .any(|client| client.messages_len.load(Ordering::Relaxed) < client.messages_replay_len_max)
    {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    let ready = harness.client(10, CommitmentLevel::Finalized);
    assert_eq!(harness.finish_replay(&ready), harness.expected[2]);
    assert!(
        blocked
            .iter()
            .all(|client| matches!(client.state_lock().head, IndexLocation::Storage(_)))
    );
}

#[test]
fn committed_accounts_and_blocks_keep_only_the_highest_write_version() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    let mut events = block(10);
    events.swap(1, 2); // same account arrives with write_version 2 before version 1
    for event in events {
        harness.push(event);
    }
    for slot in 11..15 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    for level in [CommitmentLevel::Confirmed, CommitmentLevel::Finalized] {
        let client = harness.client(10, level);
        let updates = harness.finish_replay(&client);
        let accounts: Vec<_> = updates
            .iter()
            .filter_map(|update| match &update.update_oneof {
                Some(UpdateOneof::Account(account)) if account.slot == 10 => {
                    Some(account.account.as_ref().unwrap())
                }
                _ => None,
            })
            .collect();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].write_version, 2);
        let block = updates
            .iter()
            .find_map(|update| match &update.update_oneof {
                Some(UpdateOneof::Block(block)) if block.slot == 10 => Some(block),
                _ => None,
            })
            .unwrap();
        assert_eq!(block.accounts.len(), 1);
        assert_eq!(block.accounts[0].write_version, 2);
    }
}

#[test]
fn upstream_gap_invalidates_replay_and_persists_the_new_capture_boundary() {
    let dir = TempDir::new();
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    for slot in 10..20 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    let client = harness.client(10, CommitmentLevel::Processed);
    // Hold the output queue full so replay remains active across the gap.
    client.messages_len.store(usize::MAX, Ordering::Relaxed);
    let boundary = harness.sender.as_ref().unwrap().index;
    harness.sender.as_mut().unwrap().begin_live_epoch().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(Err(status)) = client.pop_for_test() {
            assert_eq!(status.code(), tonic::Code::DataLoss);
            assert!(status.message().contains("gap"));
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    drop(client);
    drop(harness);
    // Even a restart before the first new live event must not reuse the old cursor.
    let mut harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    assert_eq!(
        harness
            .sender
            .as_ref()
            .unwrap()
            .global_replay_from_slot
            .load(),
        None
    );
    assert_eq!(harness.sender.as_ref().unwrap().index, boundary);
    for level in LEVELS {
        assert!(
            harness
                .messages()
                .get_current_tail_with_replay(level, Some(10))
                .is_err()
        );
    }
    for slot in 1000..1010 {
        for event in block(slot) {
            harness.push(event);
        }
    }
    harness.flush();
    for (idx, level) in LEVELS.into_iter().enumerate() {
        assert!(
            harness
                .messages()
                .get_current_tail_with_replay(level, Some(10))
                .is_err()
        );
        assert_eq!(
            harness.finish_replay(&harness.client(1000, level)),
            harness.expected[idx]
        );
    }
    drop(harness);
    let harness = Harness::open(&dir.0, MessageParserEncoding::Prost, 3000, true);
    assert_eq!(
        harness
            .sender
            .as_ref()
            .unwrap()
            .global_replay_from_slot
            .load(),
        Some(1010)
    );
    assert_eq!(harness.messages().get_first_available_slot(), Some(1000));
}

#[test]
fn alpenglow_only_the_confirmed_candidate_reaches_confirmed_and_finalized() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let mut harness = Harness::with_storage(parser, None, 256);
        for event in candidate(10, 1).into_iter().chain(candidate(10, 2)) {
            harness.push(event);
        }
        harness.push(status(10, SlotStatus::SlotProcessed));
        // the lower bank wins, so the selection does not fall back to the latest candidate
        harness.push(status_bank(10, SlotStatus::SlotConfirmed, Some(1)));
        // late data of the losing candidate
        harness.push(account_bank(10, 100, Some(2)));
        // finalized status without bank follows the confirmed candidate
        harness.push(status(10, SlotStatus::SlotFinalized));

        let mut processed = candidate_updates(1);
        processed.extend(candidate_updates(2));
        processed.push(("account", 2));
        assert_eq!(
            sorted(update_banks(&harness.expected[0])),
            sorted(processed),
            "{parser:?}: processed streams every candidate with its bank_id"
        );
        for idx in [1, 2] {
            assert_eq!(
                sorted(update_banks(&harness.expected[idx])),
                candidate_updates(1),
                "{parser:?}, {:?}: only the confirmed candidate",
                LEVELS[idx]
            );
        }
    }
}

#[test]
fn alpenglow_cleared_bank_is_dropped_and_never_confirmed() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let mut harness = Harness::with_storage(parser, None, 256);
        harness.push(status_bank(10, SlotStatus::SlotCreatedBank, Some(1)));
        harness.push(account_bank(10, 1, Some(1)));
        harness.push(update_parent(10, 1));
        // data of the cleared bank received after `EntryUpdateParent` is invalid
        harness.push(account_bank(10, 2, Some(1)));
        harness.push(status_bank(10, SlotStatus::SlotCompleted, Some(1)));
        for event in candidate(10, 2) {
            harness.push(event);
        }
        harness.push(status(10, SlotStatus::SlotProcessed));
        // statuses without bank select the remaining candidate
        harness.push(status(10, SlotStatus::SlotConfirmed));
        harness.push(status(10, SlotStatus::SlotFinalized));

        let mut processed = candidate_updates(2);
        processed.push(("account", 1));
        processed.push(("entryUpdateParent", 1));
        assert_eq!(
            sorted(update_banks(&harness.expected[0])),
            sorted(processed),
            "{parser:?}"
        );
        assert!(
            !harness.expected[0].iter().any(|update| matches!(
                &update.update_oneof,
                Some(UpdateOneof::Slot(slot)) if slot.bank_id == Some(1) && slot.status == SlotStatus::SlotCompleted as i32
            )),
            "{parser:?}: statuses of the cleared bank are dropped"
        );
        for idx in [1, 2] {
            assert_eq!(
                sorted(update_banks(&harness.expected[idx])),
                candidate_updates(2),
                "{parser:?}, {:?}",
                LEVELS[idx]
            );
        }
    }
}

#[test]
fn alpenglow_bank_scoped_messages_are_taken_from_one_source() {
    let mut harness = Harness::with_storage(MessageParserEncoding::Prost, None, 256);
    for event in candidate(10, 1) {
        harness.push_from(true, "a", event);
    }
    // `bank_id` is local to the node, banks of another source can not be merged
    for event in candidate(10, 7) {
        harness.push_from(true, "b", event);
    }
    // messages without bank still race between sources
    harness.push_from(true, "b", status(10, SlotStatus::SlotProcessed));
    harness.push_from(true, "b", status(10, SlotStatus::SlotConfirmed));
    harness.push_from(true, "a", status(10, SlotStatus::SlotConfirmed));
    harness.push_from(true, "b", status(10, SlotStatus::SlotFinalized));

    for (idx, level) in LEVELS.into_iter().enumerate() {
        assert_eq!(
            sorted(update_banks(&harness.expected[idx])),
            candidate_updates(1),
            "{level:?}"
        );
        let statuses = harness.expected[idx]
            .iter()
            .filter(|update| matches!(&update.update_oneof, Some(UpdateOneof::Slot(slot)) if slot.status == idx as i32))
            .count();
        assert_eq!(statuses, 1, "{level:?}: deduplicated status");
    }
}

#[test]
fn alpenglow_disk_replay_matches_live_with_candidates() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let dir = TempDir::new();
        let mut harness = Harness::open(&dir.0, parser, 3000, true);
        for event in candidate(10, 1)
            .into_iter()
            .chain([update_parent(10, 1)])
            .chain(candidate(10, 2))
            .chain(candidate(10, 3))
        {
            harness.push(event);
        }
        harness.push(status(10, SlotStatus::SlotProcessed));
        harness.push(status_bank(10, SlotStatus::SlotConfirmed, Some(2)));
        harness.push(status(10, SlotStatus::SlotFinalized));
        for slot in 11..14 {
            for event in block(slot) {
                harness.push(event);
            }
        }
        harness.flush();
        for (idx, level) in LEVELS.into_iter().enumerate() {
            let client = harness.client(10, level);
            assert_eq!(
                harness.finish_replay(&client),
                harness.expected[idx],
                "{parser:?}, {level:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn yellowstone_client_receives_requested_compression_by_default() {
    use {
        crate::grpc::server::GrpcServer,
        hyper_util::rt::TokioIo,
        richat_proto::geyser::{
            GetVersionRequest, SubscribeRequestPing, geyser_client::GeyserClient,
        },
        richat_shared::transports::grpc::ConfigGrpcServer,
        std::{
            future::{Ready, ready},
            task::{Context, Poll},
        },
        tonic::{codec::CompressionEncoding, codegen::Service, transport::Endpoint},
    };
    struct Connector(Option<tokio::io::DuplexStream>);
    impl Service<hyper::Uri> for Connector {
        type Response = TokioIo<tokio::io::DuplexStream>;
        type Error = std::io::Error;
        type Future = Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, _: hyper::Uri) -> Self::Future {
            ready(
                self.0
                    .take()
                    .map(TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("test transport already connected")),
            )
        }
    }

    // clients without compression still receive uncompressed data
    for (encoding, name) in [
        (Some(CompressionEncoding::Gzip), Some("gzip")),
        (Some(CompressionEncoding::Zstd), Some("zstd")),
        (None, None),
    ] {
        let mut harness = Harness::with_storage(MessageParserEncoding::Prost, None, 256);
        let shutdown = CancellationToken::new();
        let (service, worker) =
            GrpcServer::test_service(harness.messages().clone(), shutdown.clone());
        // the same service setup as `GrpcServer::spawn` with the default config
        let service = service.create_service(&ConfigGrpcServer::default());
        let (client_io, server_io) = tokio::io::duplex(8192);
        let cancellation = shutdown.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(
                    futures::stream::iter([Ok::<_, std::io::Error>(server_io)])
                        .chain(futures::stream::pending()),
                    cancellation.cancelled(),
                )
                .await
                .unwrap();
        });
        let channel = tokio::time::timeout(
            Duration::from_secs(5),
            Endpoint::from_static("http://richat.test")
                .connect_with_connector(Connector(Some(client_io))),
        )
        .await
        .expect("connect timeout")
        .unwrap();
        let mut client = GeyserClient::new(channel);
        if let Some(encoding) = encoding {
            client = client.send_compressed(encoding).accept_compressed(encoding);
        }

        let response = client.get_version(GetVersionRequest {}).await.unwrap();
        assert_eq!(
            response
                .metadata()
                .get("grpc-encoding")
                .map(|value| value.to_str().unwrap()),
            name,
            "unary response is compressed with {encoding:?}"
        );

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let requests = futures::stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|request| (request, rx))
        });
        tx.send(request(CommitmentLevel::Processed)).unwrap();
        tx.send(SubscribeRequest {
            ping: Some(SubscribeRequestPing { id: 7 }),
            ..request(CommitmentLevel::Processed)
        })
        .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), client.subscribe(requests))
            .await
            .expect("subscribe timeout")
            .unwrap();
        assert_eq!(
            response
                .metadata()
                .get("grpc-encoding")
                .map(|value| value.to_str().unwrap()),
            name,
            "subscribe stream is compressed with {encoding:?}"
        );
        let mut stream = response.into_inner();
        loop {
            let update = tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Some(UpdateOneof::Pong(pong)) = update.update_oneof {
                assert_eq!(pong.id, 7);
                break;
            }
        }
        for event in block(10) {
            harness.push(event);
        }
        loop {
            let update = tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Some(UpdateOneof::Block(block)) = update.update_oneof {
                assert_eq!(block.slot, 10);
                break;
            }
        }

        drop(stream);
        drop(tx);
        shutdown.cancel();
        server.await.unwrap();
        tokio::task::spawn_blocking(move || worker.join().unwrap().unwrap())
            .await
            .unwrap();
    }
}

#[path = "channel_bounds_tests.rs"]
mod bounds_tests;

/// Slot status from a source as Agave sends it: Finalized and Processed with a parent
fn status_from(slot: Slot, parent: Slot, status: SlotStatus, bank_id: BankId) -> UpdateOneof {
    UpdateOneof::Slot(SubscribeUpdateSlot {
        slot,
        parent: Some(parent),
        status: status as i32,
        dead_error: None,
        bank_id: Some(bank_id),
    })
}

/// A complete bank of `slot` built on the block `parent_blockhash`
fn bank_of(slot: Slot, bank_id: BankId, parent_blockhash: &str) -> Vec<UpdateOneof> {
    let mut events = candidate(slot, bank_id);
    for event in &mut events {
        if let UpdateOneof::BlockMeta(meta) = event {
            meta.blockhash = format!("hash-{slot}-{bank_id}");
            meta.parent_blockhash = parent_blockhash.to_owned();
        }
    }
    events
}

/// `(slot, kind)` of the updates of the stream, statuses as `status:<n>`
fn stream_of(updates: &[SubscribeUpdate]) -> Vec<(Slot, String)> {
    updates
        .iter()
        .filter_map(|update| match update.update_oneof.as_ref().unwrap() {
            UpdateOneof::Slot(msg) => Some((msg.slot, format!("status:{}", msg.status))),
            UpdateOneof::Block(msg) => Some((msg.slot, format!("block:{}", msg.blockhash))),
            _ => None,
        })
        .collect()
}

#[test]
fn a_parent_owned_by_the_slower_source_still_reaches_confirmed_and_finalized() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let mut harness = Harness::with_storage(parser, None, 256);
        // slot 9, finalized by both
        for event in bank_of(9, 1, "hash-8") {
            harness.push_from(true, "a", event);
        }
        for status in [
            SlotStatus::SlotProcessed,
            SlotStatus::SlotConfirmed,
            SlotStatus::SlotFinalized,
        ] {
            harness.push_from(true, "a", status_from(9, 8, status, 1));
        }
        // slot 10: "a" sends its bank first and owns the slot
        for event in bank_of(10, 2, "hash-9-1") {
            harness.push_from(true, "a", event);
        }
        harness.push_from(true, "a", status_from(10, 9, SlotStatus::SlotProcessed, 2));
        // "b" is first for slot 11, its statuses of slot 10 are dropped
        for event in bank_of(10, 70, "hash-9-1") {
            harness.push_from(true, "b", event);
        }
        for event in bank_of(11, 71, "hash-10-2") {
            harness.push_from(true, "b", event);
        }
        for status in [
            SlotStatus::SlotProcessed,
            SlotStatus::SlotConfirmed,
            SlotStatus::SlotFinalized,
        ] {
            harness.push_from(true, "b", status_from(10, 9, status, 70));
            harness.push_from(true, "b", status_from(11, 10, status, 71));
            // the owner of slot 10 is late with its statuses
            harness.push_from(true, "a", status_from(10, 9, status, 2));
        }

        for (idx, level) in LEVELS.into_iter().enumerate().skip(1) {
            let status = |slot| (slot, format!("status:{idx}"));
            let block = |slot: Slot, bank| (slot, format!("block:hash-{slot}-{bank}"));
            // a status, then the block of the bank it selected
            let want = [status(9), block(9, 1), status(10), block(10, 2)];
            let got: Vec<_> = stream_of(&harness.expected[idx])
                .into_iter()
                .filter(|(_, kind)| kind.starts_with("block") || kind == &format!("status:{idx}"))
                .collect();
            assert_eq!(
                got[..4],
                want[..],
                "{parser:?}, {level:?}: slot 10 must come, once, before slot 11: {got:?}"
            );
            assert_eq!(
                got.iter().filter(|item| item.0 == 10).count(),
                2,
                "{parser:?}, {level:?}: once"
            );
            assert_eq!(
                got.iter().filter(|item| item.0 == 11).count(),
                2,
                "{parser:?}, {level:?}: {got:?}"
            );
            assert!(
                got.iter().position(|item| item.0 == 11)
                    > got.iter().rposition(|item| item.0 == 10)
            );
        }
    }
}

#[test]
fn a_status_geyser_skipped_is_implied_by_the_child() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let mut harness = Harness::with_storage(parser, None, 256);
        for event in bank_of(9, 1, "hash-8") {
            harness.push(event);
        }
        harness.push(status_from(9, 8, SlotStatus::SlotProcessed, 1));
        // slot 10 is built on 9, 11 on 10; only 11 gets its statuses
        for event in bank_of(10, 2, "hash-9-1") {
            harness.push(event);
        }
        harness.push(status_from(10, 9, SlotStatus::SlotProcessed, 2));
        for event in bank_of(11, 3, "hash-10-2") {
            harness.push(event);
        }
        harness.push(status_from(11, 10, SlotStatus::SlotProcessed, 3));
        harness.push(status_bank(11, SlotStatus::SlotConfirmed, Some(3)));
        harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 3));
        // a late Confirmed of the parent is not sent twice
        harness.push(status_bank(10, SlotStatus::SlotConfirmed, Some(2)));

        let finalized: Vec<Slot> = stream_of(&harness.expected[2])
            .into_iter()
            .filter(|(_, kind)| kind == "status:2")
            .map(|(slot, _)| slot)
            .collect();
        assert_eq!(finalized, vec![9, 10, 11], "{parser:?}: parents first");
        let confirmed: Vec<Slot> = stream_of(&harness.expected[1])
            .into_iter()
            .filter(|(_, kind)| kind == "status:1")
            .map(|(slot, _)| slot)
            .collect();
        assert_eq!(confirmed, vec![9, 10, 11], "{parser:?}");
        let blocks = |idx: usize| -> Vec<Slot> {
            stream_of(&harness.expected[idx])
                .into_iter()
                .filter(|(_, kind)| kind.starts_with("block"))
                .map(|(slot, _)| slot)
                .collect()
        };
        assert_eq!(blocks(1), vec![9, 10, 11], "{parser:?}: confirmed blocks");
        assert_eq!(blocks(2), vec![9, 10, 11], "{parser:?}: finalized blocks");
    }
}

#[test]
fn only_the_bank_the_child_was_built_on_is_implied() {
    let mut harness = Harness::with_storage(MessageParserEncoding::Prost, None, 256);
    for event in bank_of(9, 1, "hash-8") {
        harness.push(event);
    }
    harness.push(status_from(9, 8, SlotStatus::SlotFinalized, 1));
    // two candidates of slot 10, the child is built on the first one
    for event in bank_of(10, 2, "hash-9-1")
        .into_iter()
        .chain(bank_of(10, 3, "hash-9-1"))
    {
        harness.push(event);
    }
    for event in bank_of(11, 4, "hash-10-2") {
        harness.push(event);
    }
    harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 4));
    let blocks: Vec<String> = stream_of(&harness.expected[2])
        .into_iter()
        .filter(|(_, kind)| kind.starts_with("block"))
        .map(|(_, kind)| kind)
        .collect();
    assert_eq!(
        blocks,
        vec!["block:hash-9-1", "block:hash-10-2", "block:hash-11-4"]
    );
}

#[test]
fn implied_statuses_replay_from_disk_like_live() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let dir = TempDir::new();
        // one implied finalization pushes more than `Harness::open` keeps in memory
        let mut config: ConfigStorage = serde_json::from_value(serde_json::json!({ "path": &dir.0, "max_slots": 3000, "commitments": ["processed", "confirmed", "finalized"], "replay_threads": 1, "replay_decode_per_tick": 2, "compressor_threads": 2 })).unwrap();
        config.chunk_target_size = 2048;
        config.segment_target_size = 4096;
        config.chunk_compression = Some(ChunkCompression::Zstd(1));
        let mut harness = Harness::with_storage(parser, Some(config), 256);
        for event in bank_of(9, 1, "hash-8") {
            harness.push(event);
        }
        harness.push(status_from(9, 8, SlotStatus::SlotFinalized, 1));
        for event in bank_of(10, 2, "hash-9-1") {
            harness.push(event);
        }
        for event in bank_of(11, 3, "hash-10-2") {
            harness.push(event);
        }
        harness.push(status_from(11, 10, SlotStatus::SlotConfirmed, 3));
        harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 3));
        // enough after it that slot 9 is read from disk
        for slot in 12..60 {
            for event in block(slot) {
                harness.push(event);
            }
        }
        harness.flush();
        for (idx, level) in LEVELS.into_iter().enumerate() {
            let client = harness.client(9, level);
            assert_eq!(
                harness.finish_replay(&client),
                harness.expected[idx],
                "{parser:?}, {level:?}"
            );
        }
    }
}

#[test]
fn a_parent_still_being_received_is_not_finalized_cut_short() {
    let mut harness = Harness::with_storage(MessageParserEncoding::Prost, None, 256);
    for event in bank_of(9, 1, "hash-8") {
        harness.push(event);
    }
    harness.push(status_from(9, 8, SlotStatus::SlotFinalized, 1));
    // slot 10: its block meta is in, its transaction is not
    for event in bank_of(10, 2, "hash-9-1") {
        if !matches!(event, UpdateOneof::Transaction(_)) {
            harness.push(event);
        }
    }
    harness.push(status_from(10, 9, SlotStatus::SlotProcessed, 2));
    for event in bank_of(11, 3, "hash-10-2") {
        harness.push(event);
    }
    harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 3));
    let finalized: Vec<(Slot, String)> = stream_of(&harness.expected[2])
        .into_iter()
        .filter(|(_, kind)| kind != "status:1")
        .collect();
    assert!(
        !finalized.iter().any(|(slot, _)| *slot == 10),
        "no status and no partial data of slot 10: {finalized:?}"
    );
    assert!(
        !harness.expected[2]
            .iter()
            .any(|update| update_slot(update) == 10),
        "nothing of slot 10 on finalized"
    );
    assert!(finalized.contains(&(11, "status:2".to_owned())));
}

/// Slots of `status` on the stream of `idx`, and the blocks there
fn statuses_and_blocks(harness: &Harness, idx: usize, status: &str) -> (Vec<Slot>, Vec<String>) {
    let stream = stream_of(&harness.expected[idx]);
    let statuses = stream
        .iter()
        .filter(|(_, kind)| kind == status)
        .map(|(slot, _)| *slot)
        .collect();
    let blocks = stream
        .into_iter()
        .filter(|(_, kind)| kind.starts_with("block"))
        .map(|(_, kind)| kind)
        .collect();
    (statuses, blocks)
}

#[test]
fn no_status_is_implied_for_a_fork_the_child_does_not_name() {
    for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
        let mut harness = Harness::with_storage(parser, None, 256);
        for event in bank_of(9, 1, "hash-8") {
            harness.push(event);
        }
        harness.push(status_from(9, 8, SlotStatus::SlotFinalized, 1));
        // two candidates of slot 10; the child's block meta has not come
        for event in bank_of(10, 2, "hash-9-1")
            .into_iter()
            .chain(bank_of(10, 3, "hash-9-1"))
        {
            harness.push(event);
        }
        harness.push(status_from(11, 10, SlotStatus::SlotConfirmed, 4));
        harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 4));
        for idx in [1, 2] {
            let (statuses, blocks) = statuses_and_blocks(&harness, idx, &format!("status:{idx}"));
            assert!(
                !statuses.contains(&10),
                "{parser:?}: no guess between banks 2 and 3: {statuses:?}"
            );
            assert!(
                !blocks
                    .iter()
                    .any(|block| block.starts_with("block:hash-10")),
                "{parser:?}: {blocks:?}"
            );
        }
    }
}

#[test]
fn no_status_is_implied_for_a_block_other_than_the_one_named() {
    let mut harness = Harness::with_storage(MessageParserEncoding::Prost, None, 256);
    for event in bank_of(9, 1, "hash-8") {
        harness.push(event);
    }
    harness.push(status_from(9, 8, SlotStatus::SlotFinalized, 1));
    // the only bank of slot 10 here is not the block the child was built on
    for event in bank_of(10, 2, "hash-9-1") {
        harness.push(event);
    }
    for event in bank_of(11, 4, "hash-10-elsewhere") {
        harness.push(event);
    }
    harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 4));
    let (statuses, blocks) = statuses_and_blocks(&harness, 2, "status:2");
    assert_eq!(statuses, vec![9, 11]);
    assert_eq!(blocks, vec!["block:hash-9-1", "block:hash-11-4"]);
}

#[test]
fn a_parent_that_is_not_below_its_slot_ends_the_walk() {
    let mut harness = Harness::with_storage(MessageParserEncoding::Prost, None, 256);
    for event in bank_of(9, 1, "hash-8") {
        harness.push(event);
    }
    harness.push(status_from(9, 8, SlotStatus::SlotFinalized, 1));
    // slot 10, still being received, claims itself as its parent
    for event in bank_of(10, 2, "hash-9-1") {
        if !matches!(event, UpdateOneof::Transaction(_)) {
            harness.push(event);
        }
    }
    harness.push(status_from(10, 10, SlotStatus::SlotProcessed, 2));
    for event in bank_of(11, 3, "hash-10-2") {
        harness.push(event);
    }
    harness.push(status_from(11, 10, SlotStatus::SlotFinalized, 3));
    let (statuses, _) = statuses_and_blocks(&harness, 2, "status:2");
    assert_eq!(statuses, vec![9, 11]);
}
