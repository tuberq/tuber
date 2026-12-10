# Data Structures

## Job

```rust
pub enum JobState { Ready, Reserved, Delayed, Buried }

pub struct Job {
    // Identity
    pub id: u64,
    pub tube_name: String,

    // Core properties
    pub priority: u32,
    pub delay: Duration,
    pub ttr: Duration,
    pub body: Vec<u8>,
    pub state: JobState,

    // Timestamps
    pub created_at: Instant,
    pub deadline_at: Option<Instant>,

    // Who has this job reserved (connection ID)
    pub reserver_id: Option<u64>,

    // Counters
    pub reserve_ct: u32,
    pub timeout_ct: u32,
    pub release_ct: u32,
    pub bury_ct: u32,
    pub kick_ct: u32,
}
```

Jobs are stored centrally in `HashMap<u64, Job>` and referenced by ID everywhere
else. This is the Rust equivalent of the C version's global hash table with
pointer-based references.

## IndexHeap

Custom min-heap with O(log n) insert, remove-min, and remove-by-ID.

```rust
pub struct IndexHeap<K: Ord> {
    data: Vec<(K, u64)>,           // (sort_key, id)
    positions: HashMap<u64, usize>, // id -> index in data
}
```

Used for:
- **Tube ready queue** (`ReadyQueue`, below): key = `(priority, job_id)` -- lowest priority first, FIFO within same priority
- **Tube delay heap**: key = `(deadline_nanos, job_id)` -- soonest deadline first

The C version uses a `setpos` callback to track positions; we use an internal
HashMap instead, which is cleaner.

## ReadyQueue

A tube's ready jobs. Untagged jobs sit in one `IndexHeap`. Jobs with a `con:`
key sit in a `BTreeSet` ordered by key and then `(priority, job_id)`, and each
key's best job also sits in a second `IndexHeap`, `heads`. Whether a key is
blocked depends only on the key (its reservations against its limit, and its
interval), so a reserve walks `heads` best-first and passes one entry per
blocked key, never a key's whole backlog. `heads` keeps blocked keys too: a
key's slots are shared by every tube, so checking at reserve time spares each
tube from tracking them. A key paused with `limit=0`, or waiting out an
interval, is blocked with nothing running, so those can outnumber the jobs in
flight; each costs a reserve about 90 ns.

## ConKeys

Every `con:` key with something running, declared or set, one `ConKey` each in
a `HashMap`, so a reserve asks one table whether a key is blocked. An entry
holds the key's reservations, the limits its ready and reserved jobs declare
(limit → jobs declaring it, so the strictest is the first), its `con-set`
limit and interval, and the time of its last reserve while it has an
interval. It goes once it holds none of them.

Beside the table, a `BinaryHeap` of the times keys' intervals end, for the
engine's timer. A reserve on a key with an interval pushes its next start, and
a `con-set` pushes the key's moved one; an entry left stale costs one pass over
the parked reserves when it comes due. Once the heap holds more than twice the
keys with settings, it's rebuilt from the keys' next starts.

## Tube

```rust
pub struct Tube {
    pub name: String,
    pub ready: ReadyQueue,
    pub delay: IndexHeap<(i64, u64)>,
    pub buried: VecDeque<u64>,
    pub stat: TubeStats,
    pub using_ct: u32,
    pub watching_ct: u32,
    pub pause: Duration,
    pub unpause_at: Option<Instant>,
    pub pause_record: Option<RecordRef>, // its WAL record
}
```

## ConnState (engine-side connection tracking)

```rust
pub struct ConnState {
    pub id: u64,
    pub use_tube: String,
    pub watch_tubes: Vec<(String, u32)>,    // (name, weight)
    pub reserve_mode: ReserveMode,
    pub conn_type: u8,                       // PRODUCER | WORKER | WAITING
    pub reserved_jobs: Vec<u64>,
    pub response_tx: mpsc::Sender<Response>,
    pub waiting_tx: Option<oneshot::Sender<Response>>,
}
```

The `waiting_tx` is the key mechanism for blocking reserve: when no job is
available, the engine stores the oneshot sender. When a matching job arrives
(via put or kick), `process_queue()` pops the sender and delivers the response.

## ServerState

```rust
pub struct ServerState {
    pub jobs: HashMap<u64, Job>,
    pub tubes: HashMap<String, Tube>,
    pub conns: HashMap<u64, ConnState>,
    pub next_job_id: u64,
    pub next_conn_id: u64,
    pub max_job_size: u32,
    pub drain_mode: bool,
    pub started_at: Instant,
    pub stats: GlobalStats,
}
```

All state lives here, owned by the single engine task. No `Arc`, no `Mutex`.
