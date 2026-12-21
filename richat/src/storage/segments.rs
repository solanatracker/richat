use {
    crate::{
        channel::ParsedMessage,
        config::ConfigStorage,
        metrics::{
            CHANNEL_STORAGE_WRITE_COLLECTOR_INDEX, CHANNEL_STORAGE_WRITE_COMPRESSOR_INDEX,
            CHANNEL_STORAGE_WRITE_INDEX, STORAGE_SEGMENT_CHUNKS_WRITTEN_TOTAL,
            STORAGE_WRITE_APPEND_SECONDS_TOTAL, STORAGE_WRITE_BLOCKED_SECONDS_TOTAL,
            STORAGE_WRITE_CHUNK_COMPRESSED_BYTES_TOTAL,
            STORAGE_WRITE_CHUNK_UNCOMPRESSED_BYTES_TOTAL, STORAGE_WRITE_COMMIT_SECONDS_TOTAL,
            STORAGE_WRITE_COMPRESS_SECONDS_TOTAL, STORAGE_WRITE_QUEUE_BYTES,
            STORAGE_WRITE_QUEUE_MESSAGES, STORAGE_WRITE_ROTATE_SECONDS_TOTAL,
            STORAGE_WRITE_SERIALIZE_SECONDS_TOTAL, STORAGE_WRITE_TRIM_SECONDS_TOTAL,
        },
        storage::metadata::{
            ChunkMeta, Metadata, MetadataChunkCommit, MetadataMirror, MetadataTrimCommit,
            RotationCommit, SegmentMeta, SlotMeta,
        },
        util::{SpawnedThread, SpawnedThreads},
    },
    ::metrics::{counter, gauge},
    anyhow::{Context, anyhow},
    prost::encoding::encode_varint,
    richat_filter::{
        filter::{FilteredUpdate, FilteredUpdateFilters},
        message::MessageRef,
    },
    richat_metrics::duration_to_seconds,
    richat_proto::geyser::SlotStatus,
    solana_clock::Slot,
    solana_commitment_config::CommitmentLevel,
    std::{
        any::Any,
        collections::{BTreeMap, HashMap, HashSet},
        fs::{File, OpenOptions},
        io::{Seek, SeekFrom, Write},
        path::{Path, PathBuf},
        sync::{
            Arc, Weak,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    },
    tracing::warn,
    zstd::bulk::Compressor,
};

/// Compression algorithm used for a chunk payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkCompression {
    None,
    Zstd(i32),
}

impl ChunkCompression {
    const TAG_NONE: u8 = 0;
    const TAG_ZSTD: u8 = 1;

    const fn tag(self) -> u8 {
        match self {
            Self::None => Self::TAG_NONE,
            Self::Zstd(_) => Self::TAG_ZSTD,
        }
    }

    pub(super) fn from_tag(tag: u8) -> anyhow::Result<Self> {
        match tag {
            Self::TAG_NONE => Ok(Self::None),
            Self::TAG_ZSTD => Ok(Self::Zstd(0)),
            other => anyhow::bail!("unsupported chunk compression tag: {other}"),
        }
    }
}

// High bit distinguishes commitment-aware records from the original processed-only format.
pub const COMMITMENT_RECORDS: u8 = 0x80;

// Reference-capable chunks keep one payload and append publication references.
pub const REFERENCE_RECORDS: u8 = 0x40;

pub use super::reader::{DecompressedChunk, ReplayRecord, SegmentReader};

#[derive(Debug)]
pub enum WriterCommand {
    RestorePayload {
        index: u64,
        message: ParsedMessage,
    },
    PushMessage {
        commitment: CommitmentLevel,
        init: bool,
        slot: Slot,
        head: u64,
        index: u64,
        message: ParsedMessage,
    },
    RemoveReplay {
        slot: Slot,
        until: Option<u64>,
    },
}

impl WriterCommand {
    /// Payload bytes the command keeps alive while it waits in the write queue.
    /// Counted for every commitment: a promoted message usually shares its
    /// allocation with the processed one, so this errs on the safe side.
    fn queue_cost(&self) -> usize {
        match self {
            Self::PushMessage { message, .. } => message.size(),
            Self::RestorePayload { .. } | Self::RemoveReplay { .. } => 0,
        }
    }
}

/// Sending half of the ingest → collector queue.
///
/// The ingest thread publishes every message here, so a wait in `send` delays
/// every subscriber, not just disk replay. The queue is therefore deep and its
/// memory is bounded in bytes: the caller only waits once `max_bytes` of
/// payloads are queued (or the message capacity is reached), and it always
/// waits rather than drops, the journal stays complete and in order.
#[derive(Debug, Clone)]
pub struct WriteQueue {
    tx: kanal::Sender<WriterCommand>,
    shared: Arc<WriteQueueShared>,
}

#[derive(Debug)]
struct WriteQueueShared {
    max_bytes: usize,
    bytes: AtomicUsize,
    messages: AtomicUsize,
    sends: AtomicU64,
    blocked_nanos: AtomicU64,
    blocked_warned_at: AtomicU64,
    created_at: Instant,
}

impl WriteQueueShared {
    fn release(&self, bytes: usize) {
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.messages.fetch_sub(1, Ordering::Relaxed);
    }

    fn update_metrics(&self) {
        gauge!(STORAGE_WRITE_QUEUE_BYTES).set(self.bytes.load(Ordering::Relaxed) as f64);
        gauge!(STORAGE_WRITE_QUEUE_MESSAGES).set(self.messages.load(Ordering::Relaxed) as f64);
    }
}

impl WriteQueue {
    const BLOCKED_POLL: Duration = Duration::from_micros(50);
    const BLOCKED_WARN_INTERVAL_MS: u64 = 5_000;

    fn new(capacity: usize, max_bytes: usize) -> (Self, WriteQueueReceiver) {
        let (tx, rx) = kanal::bounded(capacity);
        let shared = Arc::new(WriteQueueShared {
            max_bytes,
            bytes: AtomicUsize::new(0),
            messages: AtomicUsize::new(0),
            sends: AtomicU64::new(0),
            blocked_nanos: AtomicU64::new(0),
            blocked_warned_at: AtomicU64::new(0),
            created_at: Instant::now(),
        });
        let queue = Self {
            tx,
            shared: Arc::clone(&shared),
        };
        (queue, WriteQueueReceiver { rx, shared })
    }

    /// Queues the command, waits only when the queue is over its budget.
    /// Returns `false` if the storage pipeline is gone.
    pub fn send(&self, command: WriterCommand) -> bool {
        let shared = &*self.shared;
        let bytes = command.queue_cost();
        let mut blocked_since = None;

        // an oversized message is admitted once the queue drains below the budget
        if bytes > 0 && shared.bytes.load(Ordering::Relaxed) >= shared.max_bytes {
            blocked_since = Some(Instant::now());
            while shared.bytes.load(Ordering::Relaxed) >= shared.max_bytes {
                if self.tx.is_closed() || self.tx.is_disconnected() {
                    return false;
                }
                thread::sleep(Self::BLOCKED_POLL);
            }
        }

        shared.bytes.fetch_add(bytes, Ordering::Relaxed);
        shared.messages.fetch_add(1, Ordering::Relaxed);
        let mut command = Some(command);
        let sent = match self.tx.try_send_option(&mut command) {
            Ok(true) => true,
            Ok(false) => {
                blocked_since.get_or_insert_with(Instant::now);
                command
                    .take()
                    .is_some_and(|command| self.tx.send(command).is_ok())
            }
            Err(_) => false,
        };
        if !sent {
            shared.release(bytes);
        }

        if let Some(since) = blocked_since {
            self.observe_blocked(since.elapsed());
        } else if shared
            .sends
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(1024)
        {
            shared.update_metrics();
        }
        sent
    }

    fn observe_blocked(&self, elapsed: Duration) {
        let shared = &*self.shared;
        gauge!(STORAGE_WRITE_BLOCKED_SECONDS_TOTAL).increment(duration_to_seconds(elapsed));
        shared.update_metrics();
        let blocked = shared
            .blocked_nanos
            .fetch_add(elapsed.as_nanos() as u64, Ordering::Relaxed)
            + elapsed.as_nanos() as u64;

        let now = shared.created_at.elapsed().as_millis() as u64 + Self::BLOCKED_WARN_INTERVAL_MS;
        let warned_at = shared.blocked_warned_at.load(Ordering::Relaxed);
        if now.saturating_sub(warned_at) >= Self::BLOCKED_WARN_INTERVAL_MS
            && shared
                .blocked_warned_at
                .compare_exchange(warned_at, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            shared.blocked_nanos.store(0, Ordering::Relaxed);
            warn!(
                blocked_ms = blocked / 1_000_000,
                queued_bytes = shared.bytes.load(Ordering::Relaxed),
                queued_messages = shared.messages.load(Ordering::Relaxed),
                "storage write queue is full, ingest waits for the storage writer \
                 (raise storage.compressor_threads or storage.collector_channel_max_bytes)"
            );
        }
    }

    #[cfg(test)]
    fn queued(&self) -> (usize, usize) {
        (
            self.shared.messages.load(Ordering::Relaxed),
            self.shared.bytes.load(Ordering::Relaxed),
        )
    }
}

/// Receiving half of the ingest → collector queue, owned by the collector.
struct WriteQueueReceiver {
    rx: kanal::Receiver<WriterCommand>,
    shared: Arc<WriteQueueShared>,
}

/// Why `WriteQueueReceiver::recv_timeout` returned without a command
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteQueueRecvError {
    /// Nothing was queued for the whole timeout
    Timeout,
    /// Every sender is gone and the queue is drained
    Closed,
}

impl WriteQueueReceiver {
    /// The queue is rarely empty for long, so an empty queue is polled with short
    /// sleeps. Waiting inside the channel spins and yields instead: that kept the
    /// collector thread at 100% of a core for a few percent of real work, and made
    /// every `send` of the ingest thread hand over to a waiting receiver.
    const POLL_INTERVAL: Duration = Duration::from_micros(100);

    fn recv_timeout(&self, timeout: Duration) -> Result<WriterCommand, WriteQueueRecvError> {
        let mut waiting_since = None;
        loop {
            match self.rx.try_recv() {
                Ok(Some(command)) => {
                    self.shared.release(command.queue_cost());
                    return Ok(command);
                }
                Ok(None) => {
                    let since = *waiting_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= timeout {
                        // idle: publish the (empty) queue size, senders only sample it
                        self.shared.update_metrics();
                        return Err(WriteQueueRecvError::Timeout);
                    }
                    thread::sleep(Self::POLL_INTERVAL);
                }
                // queued commands are returned before the channel reports closed
                Err(_) => return Err(WriteQueueRecvError::Closed),
            }
        }
    }
}

enum CollectorOutput {
    RawChunk {
        seq: u64,
        first_index: u64,
        last_index: u64,
        records: Vec<RawRecord>,
        pending_slots: Vec<PendingSlot>,
        pending_finalized: HashSet<Slot>,
    },
    Trim {
        seq: u64,
        slot: Slot,
        until: Option<u64>,
    },
}

enum RawPayload {
    Message(ParsedMessage),
    Reference(u64),
}

struct RawRecord {
    commitment: CommitmentLevel,
    slot: Slot,
    block: bool,
    finalized: bool,
    payload: RawPayload,
}

impl RawRecord {
    fn estimated_size(&self) -> usize {
        match &self.payload {
            RawPayload::Message(message) => message.size().saturating_add(16),
            RawPayload::Reference(_) => 32,
        }
    }
}

type PayloadIdentity = (u8, usize);
type PayloadAllocation = Weak<dyn Any + Send + Sync>;

fn payload_identity(message: &ParsedMessage) -> (PayloadIdentity, PayloadAllocation) {
    fn identity<T: Any + Send + Sync>(
        tag: u8,
        message: &Arc<T>,
    ) -> (PayloadIdentity, PayloadAllocation) {
        let allocation: Weak<T> = Arc::downgrade(message);
        ((tag, Arc::as_ptr(message) as usize), allocation)
    }
    match message {
        ParsedMessage::Slot(message) => identity(0, message),
        ParsedMessage::Account(message) => identity(1, message),
        ParsedMessage::Transaction(message) => identity(2, message),
        ParsedMessage::Entry(message) => identity(3, message),
        ParsedMessage::BlockMeta(message) => identity(4, message),
        ParsedMessage::Block(message) => identity(5, message),
        ParsedMessage::BlockFooter(message) => identity(6, message),
        ParsedMessage::EntryUpdateParent(message) => identity(7, message),
    }
}

/// Weak allocations prevent pointer reuse without retaining account/block payloads.
/// Only unrooted slots need an identity map; trimming or rooting frees it.
#[derive(Default)]
struct PayloadReferences {
    slots: BTreeMap<
        Slot,
        HashMap<PayloadIdentity, (u64, PayloadAllocation), foldhash::fast::RandomState>,
    >,
}

impl PayloadReferences {
    fn record(
        &mut self,
        slot: Slot,
        index: u64,
        commitment: CommitmentLevel,
        message: ParsedMessage,
    ) -> RawRecord {
        let (identity, allocation) = payload_identity(&message);
        let block = matches!(&message, ParsedMessage::Block(_));
        let finalized = commitment == CommitmentLevel::Processed
            && matches!(&message, ParsedMessage::Slot(message) if message.status() == SlotStatus::SlotFinalized);
        let payload = match self.slots.entry(slot).or_default().entry(identity) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                RawPayload::Reference(entry.get().0)
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((index, allocation));
                RawPayload::Message(message)
            }
        };
        if finalized {
            while self
                .slots
                .first_key_value()
                .is_some_and(|(old, _)| *old <= slot)
            {
                self.slots.pop_first();
            }
        }
        RawRecord {
            commitment,
            slot,
            block,
            finalized,
            payload,
        }
    }
}

#[derive(Debug)]
struct PendingSlot {
    slot: Slot,
    first_index: u64,
}

#[derive(Debug, Default)]
struct PendingChunkMeta {
    estimated_uncompressed_size: usize,
    record_count: u32,
    first_index: u64,
    last_index: u64,
    pending_slots: Vec<PendingSlot>,
    pending_finalized: HashSet<Slot>,
}

impl PendingChunkMeta {
    fn push(&mut self, init: bool, slot: Slot, head: u64, index: u64, record: &RawRecord) {
        if self.record_count == 0 {
            self.first_index = index;
        }
        self.last_index = index;
        self.estimated_uncompressed_size = self
            .estimated_uncompressed_size
            .saturating_add(record.estimated_size());

        if init {
            self.pending_slots.push(PendingSlot {
                slot,
                first_index: head,
            });
        }
        if record.finalized {
            self.pending_finalized.insert(slot);
        }

        self.record_count += 1;
    }

    const fn should_flush(&self, target_size: usize) -> bool {
        self.estimated_uncompressed_size >= target_size
    }

    const fn is_empty(&self) -> bool {
        self.record_count == 0
    }
}

fn spawn_collector(
    chunk_target_size: usize,
    serialize_affinity: Option<Vec<usize>>,
    rx: WriteQueueReceiver,
    tx: kanal::Sender<CollectorOutput>,
) -> anyhow::Result<SpawnedThread> {
    let th_name = "richatStrgCol".to_owned();
    let jh = thread::Builder::new()
        .name(th_name.clone())
        .spawn(move || {
            if let Some(cpus) = serialize_affinity {
                affinity_linux::set_thread_affinity(cpus.into_iter())
                    .expect("failed to set affinity");
            }
            run_collector(chunk_target_size, rx, tx)
        })?;
    Ok((th_name, Some(jh)))
}

fn run_collector(
    chunk_target_size: usize,
    rx: WriteQueueReceiver,
    tx: kanal::Sender<CollectorOutput>,
) -> anyhow::Result<()> {
    let mut records: Vec<RawRecord> = Vec::new();
    let mut pending = PendingChunkMeta::default();
    let mut next_seq: u64 = 0;
    let mut references = PayloadReferences::default();

    let mut closed = false;
    while !closed {
        let mut should_flush = false;
        let mut trim = None;

        closed = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(command) => {
                match command {
                    WriterCommand::RestorePayload { index, message } => {
                        let (identity, allocation) = payload_identity(&message);
                        references
                            .slots
                            .entry(message.slot())
                            .or_default()
                            .insert(identity, (index, allocation));
                    }
                    WriterCommand::PushMessage {
                        commitment,
                        init,
                        slot,
                        head,
                        index,
                        message,
                    } => {
                        let record = references.record(slot, index, commitment, message);
                        pending.push(init, slot, head, index, &record);
                        records.push(record);
                        counter!(CHANNEL_STORAGE_WRITE_COLLECTOR_INDEX).absolute(index);

                        // Processed is published last for each source event. Keep
                        // its commitment fan-out in one durable chunk so a crash
                        // cannot recover half of a promotion and then duplicate it.
                        should_flush = commitment == CommitmentLevel::Processed
                            && pending.should_flush(chunk_target_size);
                    }
                    WriterCommand::RemoveReplay { slot, until } => {
                        references.slots.remove(&slot);
                        should_flush = true;
                        trim = Some((slot, until));
                    }
                }
                false
            }
            Err(WriteQueueRecvError::Timeout) => {
                should_flush = records
                    .last()
                    .is_some_and(|record| record.commitment == CommitmentLevel::Processed);
                false
            }
            Err(WriteQueueRecvError::Closed) => true,
        };

        if (should_flush || closed) && !pending.is_empty() {
            anyhow::ensure!(
                records
                    .last()
                    .is_some_and(|record| record.commitment == CommitmentLevel::Processed),
                "incomplete commitment publication in storage collector"
            );
            let flushed = std::mem::take(&mut pending);

            tx.send(CollectorOutput::RawChunk {
                seq: next_seq,
                first_index: flushed.first_index,
                last_index: flushed.last_index,
                records: std::mem::take(&mut records),
                pending_slots: flushed.pending_slots,
                pending_finalized: flushed.pending_finalized,
            })
            .map_err(|_| anyhow!("collector output channel closed"))?;
            next_seq += 1;
        }

        if let Some((slot, until)) = trim {
            tx.send(CollectorOutput::Trim {
                seq: next_seq,
                slot,
                until,
            })
            .map_err(|_| anyhow!("collector output channel closed"))?;
            next_seq += 1;
        }
    }

    Ok(())
}

enum CompressorOutput {
    CompressedChunk {
        seq: u64,
        chunk: CompressedChunk,
    },
    Trim {
        seq: u64,
        slot: Slot,
        until: Option<u64>,
    },
}

impl CompressorOutput {
    const fn seq(&self) -> u64 {
        match self {
            Self::CompressedChunk { seq, .. } => *seq,
            Self::Trim { seq, .. } => *seq,
        }
    }
}

#[derive(Debug)]
struct CompressedChunk {
    compression: u8,
    first_index: u64,
    last_index: u64,
    payload: Vec<u8>,
    pending_slots: Vec<PendingSlot>,
    pending_finalized: HashSet<Slot>,
}

fn spawn_compressor_pool(
    commitment_mask: u8,
    threads: usize,
    chunk_compression: Option<ChunkCompression>,
    affinity: Option<Vec<usize>>,
    rx: kanal::Receiver<CollectorOutput>,
    tx: kanal::Sender<CompressorOutput>,
) -> anyhow::Result<Vec<SpawnedThread>> {
    let mut handles = Vec::with_capacity(threads);
    for index in 0..threads {
        let th_name = format!("richatStrgCmp{index:02}");
        let rx = rx.clone();
        let tx = tx.clone();
        let cpus = affinity.as_ref().map(|aff| {
            if threads == aff.len() {
                vec![aff[index]]
            } else {
                aff.clone()
            }
        });
        let jh = thread::Builder::new()
            .name(th_name.clone())
            .spawn(move || {
                if let Some(cpus) = cpus {
                    affinity_linux::set_thread_affinity(cpus.into_iter())
                        .expect("failed to set affinity");
                }
                run_compressor(index, commitment_mask, chunk_compression, rx, tx)
            })?;
        handles.push((th_name, Some(jh)));
    }
    Ok(handles)
}

fn run_compressor(
    thread_index: usize,
    commitment_mask: u8,
    chunk_compression: Option<ChunkCompression>,
    rx: kanal::Receiver<CollectorOutput>,
    tx: kanal::Sender<CompressorOutput>,
) -> anyhow::Result<()> {
    let mut compressor = match chunk_compression {
        Some(ChunkCompression::Zstd(level)) => {
            Some(Compressor::new(level).context("failed to create zstd compressor")?)
        }
        _ => None,
    };
    let compression_tag = chunk_compression.unwrap_or(ChunkCompression::None).tag()
        | COMMITMENT_RECORDS
        | REFERENCE_RECORDS
        | ((commitment_mask | 1) << 2);
    let thread_index_str: &'static str = thread_index.to_string().leak();

    // Per-thread serialization buffers
    let mut record_buf = Vec::with_capacity(11 * 1024 * 1024);
    let mut chunk_buf = Vec::new();

    loop {
        match rx.recv() {
            Ok(CollectorOutput::RawChunk {
                seq,
                first_index,
                last_index,
                records,
                pending_slots,
                pending_finalized,
            }) => {
                // Serialize all records
                let serialize_started_at = Instant::now();
                chunk_buf.clear();
                for record in &records {
                    record_buf.clear();
                    let tag = match record.commitment {
                        CommitmentLevel::Processed => 0,
                        CommitmentLevel::Confirmed => 1,
                        CommitmentLevel::Finalized => 2,
                    } | if record.block { 0x80 } else { 0 }
                        | if matches!(record.payload, RawPayload::Reference(_)) {
                            0x40
                        } else {
                            0
                        };
                    record_buf.push(tag);
                    encode_varint(record.slot, &mut record_buf);
                    match &record.payload {
                        RawPayload::Message(message) => {
                            let message_ref: MessageRef = message.into();
                            FilteredUpdate {
                                filters: FilteredUpdateFilters::new(),
                                filtered_update: message_ref.into(),
                            }
                            .encode(&mut record_buf);
                        }
                        RawPayload::Reference(index) => encode_varint(*index, &mut record_buf),
                    }
                    encode_varint(record_buf.len() as u64, &mut chunk_buf);
                    chunk_buf.extend_from_slice(&record_buf);
                }
                gauge!(STORAGE_WRITE_SERIALIZE_SECONDS_TOTAL)
                    .increment(duration_to_seconds(serialize_started_at.elapsed()));
                counter!(CHANNEL_STORAGE_WRITE_COMPRESSOR_INDEX, "thread" => thread_index_str)
                    .absolute(last_index);

                counter!(STORAGE_WRITE_CHUNK_UNCOMPRESSED_BYTES_TOTAL)
                    .increment(chunk_buf.len() as u64);

                // Compress
                let payload = if let Some(compressor) = compressor.as_mut() {
                    let compress_started_at = Instant::now();
                    let compressed = compressor
                        .compress(&chunk_buf)
                        .context("failed to compress chunk")?;
                    gauge!(STORAGE_WRITE_COMPRESS_SECONDS_TOTAL)
                        .increment(duration_to_seconds(compress_started_at.elapsed()));
                    compressed
                } else {
                    std::mem::take(&mut chunk_buf)
                };
                counter!(STORAGE_WRITE_CHUNK_COMPRESSED_BYTES_TOTAL)
                    .increment(payload.len() as u64);

                let compressed = CompressedChunk {
                    compression: compression_tag,
                    first_index,
                    last_index,
                    payload,
                    pending_slots,
                    pending_finalized,
                };

                if tx
                    .send(CompressorOutput::CompressedChunk {
                        seq,
                        chunk: compressed,
                    })
                    .is_err()
                {
                    break;
                }
            }
            Ok(CollectorOutput::Trim { seq, slot, until }) => {
                if tx
                    .send(CompressorOutput::Trim { seq, slot, until })
                    .is_err()
                {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    Ok(())
}

/// Long-lived state for the ordered storage append path.
struct SegmentWriter {
    segments_path: PathBuf,
    segment_target_size: u64,
    metadata: Metadata,
    active_segment: SegmentMeta,
    active_file: File,
}

impl SegmentWriter {
    fn open(
        segments_path: PathBuf,
        segment_target_size: u64,
        metadata: Metadata,
    ) -> anyhow::Result<Self> {
        // a crash between creating / deleting a segment file and committing metadata leaves
        // files that nothing references: they would never be trimmed, and the id of a created
        // one is allocated again, `create_new` below fails on every restart
        remove_orphan_segments(&segments_path, &metadata.catalog())?;
        {
            let catalog = metadata.catalog();
            if catalog.state.active_segment_id == 0 {
                let mut state = catalog.state;
                state.active_segment_id = state.next_segment_id;
                state.next_segment_id += 1;
                let segment = SegmentMeta::empty(state.active_segment_id, 0);
                drop(catalog);
                let path = segments_path.join(segment_file_name(segment.segment_id));
                OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&path)
                    .with_context(|| format!("failed to create segment file: {path:?}"))?;
                metadata.initialize_empty(&state, segment)?;
            }
        }

        let active_segment = {
            let catalog = metadata.catalog();
            catalog
                .segments
                .get(&catalog.state.active_segment_id)
                .copied()
                .context("missing active segment metadata")?
        };
        let active_path = segments_path.join(segment_file_name(active_segment.segment_id));
        let mut active_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&active_path)
            .with_context(|| format!("failed to open active segment: {active_path:?}"))?;
        active_file.seek(SeekFrom::Start(active_segment.file_len))?;

        Ok(Self {
            segments_path,
            segment_target_size,
            metadata,
            active_segment,
            active_file,
        })
    }

    fn run(mut self, rx: kanal::Receiver<CompressorOutput>) -> anyhow::Result<()> {
        let mut next_seq: u64 = 0;
        let mut pending: BTreeMap<u64, CompressorOutput> = BTreeMap::new();

        while let Ok(output) = rx.recv() {
            pending.insert(output.seq(), output);
            while let Some(item) = pending.remove(&next_seq) {
                match item {
                    CompressorOutput::CompressedChunk { chunk, .. } => {
                        self.append_chunk(chunk)?;
                    }
                    CompressorOutput::Trim { slot, until, .. } => {
                        self.handle_trim(slot, until)?;
                    }
                }
                next_seq += 1;
            }
        }

        Ok(())
    }

    fn append_chunk(&mut self, chunk: CompressedChunk) -> anyhow::Result<()> {
        let chunk_meta = ChunkMeta {
            segment_id: self.active_segment.segment_id,
            offset: self.active_segment.file_len,
            size: chunk.payload.len() as u64,
            compression: chunk.compression,
            first_index: chunk.first_index,
            last_index: chunk.last_index,
        };

        let append_started_at = Instant::now();
        self.active_file
            .seek(SeekFrom::Start(self.active_segment.file_len))?;
        self.active_file.write_all(&chunk.payload)?;
        self.active_file.sync_data()?;
        gauge!(STORAGE_WRITE_APPEND_SECONDS_TOTAL)
            .increment(duration_to_seconds(append_started_at.elapsed()));

        let commit_started_at = Instant::now();
        let commit = {
            let catalog = self.metadata.catalog();
            Self::build_chunk_commit(
                &catalog,
                self.active_segment,
                chunk_meta,
                &chunk.pending_slots,
                &chunk.pending_finalized,
            )?
        };
        self.metadata.apply_chunk_commit(&commit)?;
        gauge!(STORAGE_WRITE_COMMIT_SECONDS_TOTAL)
            .increment(duration_to_seconds(commit_started_at.elapsed()));

        counter!(CHANNEL_STORAGE_WRITE_INDEX).absolute(chunk_meta.last_index);
        counter!(STORAGE_SEGMENT_CHUNKS_WRITTEN_TOTAL).increment(1);

        self.active_segment = commit.segment;
        if self.active_segment.file_len >= self.segment_target_size {
            self.rotate_segment()?;
        }
        Ok(())
    }

    fn rotate_segment(&mut self) -> anyhow::Result<()> {
        let rotate_started_at = Instant::now();
        let (new_segment, state) = {
            let catalog = self.metadata.catalog();
            let mut state = catalog.state;
            let new_segment_id = state.next_segment_id;
            state.next_segment_id += 1;
            state.active_segment_id = new_segment_id;
            (SegmentMeta::empty(new_segment_id, 0), state)
        };

        let new_path = self
            .segments_path
            .join(segment_file_name(new_segment.segment_id));
        let new_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&new_path)
            .with_context(|| format!("failed to create next segment: {new_path:?}"))?;

        let sealed_segment = SegmentMeta {
            sealed: true,
            ..self.active_segment
        };
        let commit = RotationCommit {
            sealed_segment,
            new_segment,
            state,
        };
        self.metadata.apply_rotation_commit(commit)?;

        gauge!(STORAGE_WRITE_ROTATE_SECONDS_TOTAL)
            .increment(duration_to_seconds(rotate_started_at.elapsed()));
        self.active_segment = new_segment;
        self.active_file = new_file;
        Ok(())
    }

    fn handle_trim(&mut self, slot: Slot, until: Option<u64>) -> anyhow::Result<()> {
        let trim_started_at = Instant::now();
        let commit = {
            let catalog = self.metadata.catalog();
            Self::build_trim_commit(&catalog, slot, until)
        };
        self.metadata.apply_trim_commit(&commit)?;

        for segment_id in &commit.deleted_segments {
            let path = self.segments_path.join(segment_file_name(*segment_id));
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("failed to delete segment {path:?}"));
                }
            }
        }
        gauge!(STORAGE_WRITE_TRIM_SECONDS_TOTAL)
            .increment(duration_to_seconds(trim_started_at.elapsed()));
        Ok(())
    }

    fn build_chunk_commit(
        catalog: &MetadataMirror,
        active_segment: SegmentMeta,
        chunk: ChunkMeta,
        pending_slots: &[PendingSlot],
        pending_finalized: &HashSet<Slot>,
    ) -> anyhow::Result<MetadataChunkCommit> {
        let mut segment = active_segment;
        segment.last_index = chunk.last_index;
        segment.file_len += chunk.size;
        segment.chunk_count += 1;

        let mut new_slots = Vec::with_capacity(pending_slots.len());
        for pending in pending_slots {
            new_slots.push(SlotMeta {
                slot: pending.slot,
                finalized: pending_finalized.contains(&pending.slot),
                first_index: pending.first_index,
                segment_id: chunk.segment_id,
            });
        }

        let mut updated_slots = Vec::with_capacity(pending_finalized.len());
        for slot in pending_finalized {
            if let Some(meta) = catalog.slots.get(slot)
                && !new_slots.iter().any(|new_meta| new_meta.slot == *slot)
            {
                let mut meta = *meta;
                meta.finalized = true;
                updated_slots.push(meta);
            }
        }

        Ok(MetadataChunkCommit {
            new_slots,
            updated_slots,
            chunk,
            segment,
            state: catalog.state,
        })
    }

    fn build_trim_commit(
        catalog: &MetadataMirror,
        slot: Slot,
        until: Option<u64>,
    ) -> MetadataTrimCommit {
        let deleted_segments = until
            .map(|floor| {
                catalog
                    .segments
                    .values()
                    .filter(|segment| {
                        segment.sealed && segment.chunk_count > 0 && segment.last_index < floor
                    })
                    .map(|segment| segment.segment_id)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let deleted_slots = catalog
            .slots
            .values()
            .filter(|meta| deleted_segments.contains(&meta.segment_id))
            .map(|meta| meta.slot)
            .collect::<Vec<_>>();
        let deleted_chunks = catalog
            .chunks
            .iter()
            .filter(|chunk| deleted_segments.contains(&chunk.segment_id))
            .map(|chunk| chunk.first_index)
            .collect::<Vec<_>>();

        MetadataTrimCommit {
            removed_slot: slot,
            deleted_slots,
            deleted_segments,
            deleted_chunks,
        }
    }
}

fn spawn_writer(
    segments_path: PathBuf,
    segment_target_size: u64,
    affinity: Option<Vec<usize>>,
    metadata: Metadata,
    rx: kanal::Receiver<CompressorOutput>,
) -> anyhow::Result<SpawnedThread> {
    let th_name = "richatStrgWrt".to_owned();
    let jh = thread::Builder::new()
        .name(th_name.clone())
        .spawn(move || {
            if let Some(cpus) = affinity {
                affinity_linux::set_thread_affinity(cpus.into_iter())
                    .expect("failed to set affinity");
            }
            SegmentWriter::open(segments_path, segment_target_size, metadata)?.run(rx)
        })?;
    Ok((th_name, Some(jh)))
}

/// Creates channels and spawns collector, compressor, and writer threads.
pub fn spawn_write_pipeline(
    config: &ConfigStorage,
    metadata: Metadata,
) -> anyhow::Result<(WriteQueue, SpawnedThreads)> {
    let (write_tx, write_rx) = WriteQueue::new(
        config.collector_channel_size,
        config.collector_channel_max_bytes,
    );
    let (collector_tx, collector_rx) = kanal::bounded(config.compressor_channel_size);
    let (compressor_tx, compressor_rx) = kanal::bounded(config.writer_channel_size);

    let mut threads = vec![];
    threads.push(spawn_collector(
        config.chunk_target_size,
        config.serialize_affinity.clone(),
        write_rx,
        collector_tx,
    )?);
    threads.extend(spawn_compressor_pool(
        config.commitment_mask(),
        config.compressor_threads,
        config.chunk_compression,
        config.compressor_affinity.clone(),
        collector_rx,
        compressor_tx,
    )?);
    threads.push(spawn_writer(
        config.segments_path(),
        config.segment_target_size as u64,
        config.write_affinity.clone(),
        metadata,
        compressor_rx,
    )?);

    Ok((write_tx, threads))
}

fn segment_file_name(segment_id: u64) -> String {
    format!("{segment_id:012}.seg")
}

/// Removes segment files absent from the catalog, returns the number of removed files
fn remove_orphan_segments(segments_path: &Path, catalog: &MetadataMirror) -> anyhow::Result<usize> {
    let mut removed = 0;
    let entries = std::fs::read_dir(segments_path)
        .with_context(|| format!("failed to read segments path: {segments_path:?}"))?;
    for entry in entries {
        let path = entry?.path();
        let Some(segment_id) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".seg"))
            .filter(|id| id.len() == 12 && id.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|id| id.parse::<u64>().ok())
        else {
            continue;
        };
        if !catalog.segments.contains_key(&segment_id) {
            warn!("remove segment file not referenced by metadata: {path:?}");
            std::fs::remove_file(&path)
                .with_context(|| format!("failed to remove orphan segment {path:?}"))?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        prost::Message as _,
        richat_filter::message::{Message, MessageParserEncoding},
        richat_proto::geyser::{
            SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
            SubscribeUpdateSlot, subscribe_update::UpdateOneof,
        },
        std::borrow::Cow,
    };

    fn slot_message(slot: Slot) -> ParsedMessage {
        Message::parse(Cow::Owned(slot_bytes(slot)), MessageParserEncoding::Prost)
            .unwrap()
            .into()
    }

    /// Account update with `len` bytes of data that depend on `seed`: half of it
    /// zeroes, like a program buffer account that is being filled.
    fn account_message(
        slot: Slot,
        seed: u64,
        len: usize,
        parser: MessageParserEncoding,
    ) -> ParsedMessage {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut data = vec![0u8; len];
        for byte in data.iter_mut().take(len / 2) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = state as u8;
        }
        let bytes = SubscribeUpdate {
            filters: vec![],
            update_oneof: Some(UpdateOneof::Account(SubscribeUpdateAccount {
                account: Some(SubscribeUpdateAccountInfo {
                    pubkey: seed.to_le_bytes().repeat(4),
                    lamports: seed,
                    owner: vec![7; 32],
                    data,
                    write_version: seed,
                    ..Default::default()
                }),
                slot,
                ..Default::default()
            })),
            created_at: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
        }
        .encode_to_vec();
        Message::parse(Cow::Owned(bytes), parser).unwrap().into()
    }

    fn encoded(message: &ParsedMessage) -> Vec<u8> {
        let message_ref: MessageRef = message.into();
        FilteredUpdate {
            filters: FilteredUpdateFilters::new(),
            filtered_update: message_ref.into(),
        }
        .encode_to_vec()
    }

    fn push_command(slot: Slot, head: u64, index: u64, message: ParsedMessage) -> WriterCommand {
        WriterCommand::PushMessage {
            commitment: CommitmentLevel::Processed,
            init: index == head,
            slot,
            head,
            index,
            message,
        }
    }

    fn storage_config(dir: &Path, overrides: serde_json::Value) -> ConfigStorage {
        // sizes are read from strings in a config file, set them on the struct
        let mut overrides = overrides.as_object().unwrap().clone();
        let chunk_target_size = overrides.remove("chunk_target_size");
        let mut config = serde_json::json!({ "path": dir });
        for (key, value) in overrides {
            config[key] = value;
        }
        let mut config: ConfigStorage = serde_json::from_value(config).unwrap();
        config.chunk_compression = Some(ChunkCompression::Zstd(1));
        if let Some(size) = chunk_target_size {
            config.chunk_target_size = size.as_u64().unwrap() as usize;
        }
        config
    }

    /// Runs the whole write pipeline over `messages` and returns how long the
    /// caller spent in `send` and how long until everything was durable.
    fn run_pipeline(
        dir: &Path,
        overrides: serde_json::Value,
        messages: Vec<(Slot, u64, ParsedMessage)>,
    ) -> (Duration, Duration, Metadata) {
        let config = storage_config(dir, overrides);
        std::fs::create_dir_all(config.segments_path()).unwrap();
        let metadata = Metadata::open(&config.metadata_path(), config.segments_path()).unwrap();
        let (queue, threads) = spawn_write_pipeline(&config, metadata.clone()).unwrap();

        let started_at = Instant::now();
        for (index, (slot, head, message)) in messages.into_iter().enumerate() {
            assert!(queue.send(push_command(slot, head, index as u64, message)));
        }
        let ingest = started_at.elapsed();
        drop(queue);
        for (name, handle) in threads {
            handle
                .unwrap()
                .join()
                .unwrap_or_else(|_| panic!("{name} panicked"))
                .unwrap();
        }
        (ingest, started_at.elapsed(), metadata)
    }

    fn read_all(metadata: &Metadata, parser: MessageParserEncoding) -> Vec<(u64, Vec<u8>)> {
        let mut records = vec![];
        for chunk in SegmentReader::new(metadata, 0, parser) {
            let mut chunk = chunk.unwrap();
            while let Some(record) = chunk.next_selected(None) {
                let record = record.unwrap();
                records.push((record.index, encoded(&record.message.unwrap())));
            }
        }
        records
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("richat-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn write_queue_absorbs_a_burst_without_blocking_and_keeps_order() {
        let (tx, rx) = WriteQueue::new(1024, usize::MAX);
        let mut bytes = 0;
        for index in 0..500u64 {
            let message = account_message(10, index, 4096, MessageParserEncoding::Prost);
            bytes += message.size();
            // nobody reads yet: the old 64 message queue blocked here
            assert!(tx.send(push_command(10, 0, index, message)));
        }
        assert_eq!(tx.queued(), (500, bytes));

        let (output_tx, output_rx) = kanal::unbounded();
        drop(tx); // queued commands stay readable after the sender is gone
        let collector = thread::spawn(move || run_collector(64 * 1024, rx, output_tx));
        let mut next_index = 0;
        while let Ok(output) = output_rx.recv() {
            let CollectorOutput::RawChunk {
                first_index,
                last_index,
                records,
                ..
            } = output
            else {
                panic!("expected a data chunk")
            };
            assert_eq!(first_index, next_index);
            assert_eq!(records.len() as u64, last_index - first_index + 1);
            next_index = last_index + 1;
        }
        assert_eq!(next_index, 500);
        collector.join().unwrap().unwrap();
    }

    #[test]
    fn write_queue_waits_instead_of_dropping_when_over_budget() {
        // seeds of the same varint length, so every message has the same size
        let seed = |index: u64| 1_000 + index;
        let size = account_message(10, seed(0), 4096, MessageParserEncoding::Prost).size();
        let (tx, rx) = WriteQueue::new(1024, size * 3);
        let sender = thread::spawn({
            let tx = tx.clone();
            move || {
                for index in 0..200u64 {
                    let message =
                        account_message(10, seed(index), 4096, MessageParserEncoding::Prost);
                    assert!(tx.send(push_command(10, 0, index, message)));
                }
            }
        });

        // the budget admits three messages, the sender waits with the fourth
        thread::sleep(Duration::from_millis(100));
        assert!(!sender.is_finished());
        assert_eq!(tx.queued(), (3, size * 3));

        for expected in 0..200u64 {
            let command = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let WriterCommand::PushMessage { index, .. } = command else {
                panic!("expected a message")
            };
            assert_eq!(index, expected);
            assert!(tx.queued().1 <= size * 3);
        }
        sender.join().unwrap();
        assert_eq!(tx.queued(), (0, 0));

        // a closed pipeline never blocks the caller
        drop(rx);
        for index in 200..210u64 {
            let message = account_message(10, seed(index), 4096, MessageParserEncoding::Prost);
            assert!(!tx.send(push_command(10, 0, index, message)));
        }
        assert_eq!(tx.queued(), (0, 0));
    }

    #[test]
    fn parallel_compressors_keep_every_record_in_order() {
        let dir = temp_dir("parallel-compressors");
        let parser = MessageParserEncoding::Limited;
        let mut messages = vec![];
        let mut expected = vec![];
        for index in 0..3000u64 {
            let slot = 100 + index / 50;
            let head = index - index % 50;
            // sizes from a few bytes to 300 KiB, so chunks differ a lot in cost
            let len = match index % 17 {
                0 => 300 * 1024,
                1..=4 => 20 * 1024,
                _ => (index % 500) as usize,
            };
            let message = if index % 50 == 0 {
                slot_message(slot)
            } else {
                account_message(slot, index, len, parser)
            };
            expected.push((index, encoded(&message)));
            messages.push((slot, head, message));
        }

        let (_, _, metadata) = run_pipeline(
            &dir,
            serde_json::json!({ "compressor_threads": 4, "chunk_target_size": 65536 }),
            messages,
        );
        assert!(metadata.catalog().chunks.len() > 100);
        let stored = read_all(&metadata, parser);
        assert_eq!(stored.len(), expected.len());
        assert!(
            stored == expected,
            "stored records differ from the pushed ones"
        );
        drop(metadata);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A burst of large accounts, as when program deploys rewrite a ~2 MB
    /// account many times per block. Run with
    /// `cargo test -p richat --lib burst_of_large_accounts -- --ignored --nocapture`.
    #[test]
    #[ignore = "writes about 1 GiB to the temp dir twice"]
    fn burst_of_large_accounts_does_not_stall_ingest() {
        let parser = MessageParserEncoding::Limited;
        let burst = || {
            (0..500u64)
                .map(|index| {
                    let slot = 100 + index / 20;
                    let message = account_message(slot, index % 8, 2 * 1024 * 1024, parser);
                    (slot, index - index % 20, message)
                })
                .collect::<Vec<_>>()
        };

        // settings of richat 13.0.0: 64 message queue, one compressor
        let dir = temp_dir("burst-old");
        let (old_ingest, old_total, metadata) = run_pipeline(
            &dir,
            serde_json::json!({
                "collector_channel_size": 64,
                "compressor_threads": 1,
                "compressor_channel_size": 2,
                "writer_channel_size": 2,
            }),
            burst(),
        );
        let old_count = read_all(&metadata, parser).len();
        drop(metadata);
        std::fs::remove_dir_all(&dir).unwrap();

        let dir = temp_dir("burst-new");
        let (new_ingest, new_total, metadata) = run_pipeline(&dir, serde_json::json!({}), burst());
        let new_count = read_all(&metadata, parser).len();
        drop(metadata);
        std::fs::remove_dir_all(&dir).unwrap();

        println!(
            "1 GiB burst of 2 MiB accounts: ingest blocked {old_ingest:?} -> {new_ingest:?}, \
             durable after {old_total:?} -> {new_total:?}"
        );
        assert_eq!((old_count, new_count), (500, 500));
        // how long until the data is durable depends on the disk (fsync per chunk),
        // the caller must not be held to it
        assert!(new_ingest * 5 < old_ingest);
        let _ = (old_total, new_total);
    }

    fn slot_bytes(slot: Slot) -> Vec<u8> {
        SubscribeUpdate {
            filters: vec![],
            update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                slot,
                parent: Some(slot - 1),
                status: SlotStatus::SlotProcessed as i32,
                dead_error: None,
                bank_id: None,
            })),
            created_at: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
        }
        .encode_to_vec()
    }

    #[test]
    fn legacy_processed_records_remain_readable_and_start_is_inclusive() {
        let mut data = vec![];
        for slot in 10..13 {
            let mut record = vec![];
            encode_varint(slot, &mut record);
            record.extend(slot_bytes(slot));
            encode_varint(record.len() as u64, &mut data);
            data.extend(record);
        }
        for parser in [MessageParserEncoding::Prost, MessageParserEncoding::Limited] {
            let chunk = DecompressedChunk::fixture(42, 0, data.clone(), 3, 1, parser).unwrap();
            let records = chunk.collect::<anyhow::Result<Vec<_>>>().unwrap();
            assert_eq!(
                records
                    .iter()
                    .map(|record| record.index)
                    .collect::<Vec<_>>(),
                [43, 44]
            );
            assert_eq!(
                records
                    .iter()
                    .map(|record| record.message.slot())
                    .collect::<Vec<_>>(),
                [11, 12]
            );
            assert!(
                records
                    .iter()
                    .all(|record| record.commitment == CommitmentLevel::Processed)
            );
        }
    }

    #[test]
    fn orphan_segments_are_removed_and_their_ids_reused_on_restart() {
        let dir =
            std::env::temp_dir().join(format!("richat-orphan-segments-{}", std::process::id()));
        let segments_path = dir.join("segments");
        std::fs::create_dir_all(&segments_path).unwrap();
        let open = || {
            let metadata = Metadata::open(&dir.join("metadata"), segments_path.clone()).unwrap();
            SegmentWriter::open(segments_path.clone(), 1, metadata).unwrap()
        };

        let mut writer = open();
        writer.rotate_segment().unwrap();
        assert_eq!(writer.active_segment.segment_id, 2);
        drop(writer);
        // crash after the next segment file was created, before metadata was committed,
        // and after a trim was committed, before its file was deleted
        for name in [
            "000000000003.seg",
            "000000000000.seg",
            "notes.seg",
            "000000000004.tmp",
        ] {
            std::fs::write(segments_path.join(name), b"orphan").unwrap();
        }

        let mut writer = open();
        let mut names = std::fs::read_dir(&segments_path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(
            names,
            [
                "000000000001.seg",
                "000000000002.seg",
                "000000000004.tmp",
                "notes.seg"
            ]
        );
        // the id of the orphan is allocated again
        writer.rotate_segment().unwrap();
        assert_eq!(writer.active_segment.segment_id, 3);
        drop(writer);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn collector_never_splits_a_commitment_promotion_across_chunks() {
        let (tx, rx) = WriteQueue::new(16, usize::MAX);
        let (output_tx, output_rx) = kanal::unbounded();
        for (index, commitment) in [
            CommitmentLevel::Confirmed,
            CommitmentLevel::Finalized,
            CommitmentLevel::Processed,
        ]
        .into_iter()
        .enumerate()
        {
            tx.send(WriterCommand::PushMessage {
                init: index == 0,
                slot: 10,
                head: 0,
                index: index as u64,
                commitment,
                message: Message::parse(Cow::Owned(slot_bytes(10)), MessageParserEncoding::Prost)
                    .unwrap()
                    .into(),
            });
        }
        drop(tx);
        run_collector(1, rx, output_tx).unwrap();
        let CollectorOutput::RawChunk {
            records,
            first_index,
            last_index,
            ..
        } = output_rx.recv().unwrap()
        else {
            panic!("expected a data chunk")
        };
        assert_eq!(records.len(), 3);
        assert_eq!((first_index, last_index), (0, 2));
        assert!(output_rx.recv().is_err());
    }
}
