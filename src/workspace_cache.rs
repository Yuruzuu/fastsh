use std::collections::{HashMap, VecDeque};
#[cfg(windows)]
use std::ffi::OsString;
use std::fs;
#[cfg(windows)]
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
#[cfg(windows)]
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
#[cfg(windows)]
use std::thread;
#[cfg(windows)]
use std::time::Duration;
use std::time::{Instant, UNIX_EPOCH};

#[cfg(windows)]
use crate::runner::OwnedHandle;
use parking_lot::{Condvar, Mutex, RwLock};
#[cfg(windows)]
use windows_sys::Win32::Foundation::{
    GetLastError, ERROR_IO_PENDING, INVALID_HANDLE_VALUE, WAIT_OBJECT_0,
};
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, ReadDirectoryChangesW, FILE_ACTION_MODIFIED, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OVERLAPPED, FILE_LIST_DIRECTORY, FILE_NOTIFY_CHANGE_DIR_NAME,
    FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
#[cfg(windows)]
use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};
#[cfg(windows)]
use windows_sys::Win32::System::Threading::{
    CreateEventW, ResetEvent, SetEvent, WaitForMultipleObjects, INFINITE,
};

const MAX_CACHE_CONTENT_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_SINGLE_CACHED_FILE_BYTES: usize = 512 * 1024;
/// After a walk under a root fails (e.g. unreadable folders in `/tmp`), skip cache capture there
/// for this long: the snapshot would be discarded again, so capturing only costs time.
const FAILED_WALK_BACKOFF: std::time::Duration = std::time::Duration::from_secs(120);
const MAX_CACHED_TREE_ENTRIES: usize = 50_000;
const MAX_WATCHED_ROOTS: usize = 8;

#[derive(Clone, Debug)]
pub struct CachedFileEntry {
    pub abs_path: PathBuf,
    pub rel_path: String,
    pub file_name: String,
    pub ext_lower: String,
    pub is_dir: bool,
    pub is_file: bool,
    pub is_symlink: bool,
}

#[allow(dead_code)]
pub struct TreeRecord {
    pub root: PathBuf,
    pub hidden: bool,
    pub no_ignore: bool,
    pub max_depth: Option<usize>,
    pub entries: Arc<Vec<CachedFileEntry>>,
    pub skipped_ignored: usize,
    pub dirty: Arc<AtomicBool>,
    pub watcher_epoch: u64,
    pub built_at: Instant,
}

#[derive(Hash, PartialEq, Eq, Clone)]
pub struct TreeKey {
    pub root: PathBuf,
    pub hidden: bool,
    pub no_ignore: bool,
    pub max_depth: Option<usize>,
}

/// Number of independently locked content-cache shards, so parallel searches stop contending
/// on one lock and one hit counter.
const CONTENT_SHARDS: usize = 16;
/// CLOCK usage counter ceiling: a hot file survives this many eviction sweeps after its last hit,
/// so a one-off scan of a big tree cannot flush the files that are read over and over.
const MAX_CLOCK_REF: u8 = 3;
/// Budget charged for a binary marker, which keeps no bytes.
const BINARY_MARKER_COST: usize = 128;
/// Binary sniffing window, matching the NUL probe every reader uses.
pub(crate) const BINARY_SNIFF_BYTES: usize = 8192;

/// Whether `bytes` would be skipped as binary by a search: a NUL in the first 8 KiB, unless a
/// UTF-16 byte-order mark says the NULs are text that a transcoding searcher will decode.
pub(crate) fn sniff_binary(bytes: &[u8]) -> bool {
    !bytes.starts_with(b"\xFF\xFE")
        && !bytes.starts_with(b"\xFE\xFF")
        && memchr::memchr(0, &bytes[..bytes.len().min(BINARY_SNIFF_BYTES)]).is_some()
}

/// A file a watched walk read: path, size, mtime signature, and its bytes, or `None` when it
/// is binary and kept only as a marker.
pub type FileRecord = (PathBuf, u64, u128, Option<Arc<Vec<u8>>>);
type KeyedFileRecord = (String, u64, u128, Option<Arc<Vec<u8>>>);

struct FileContentEntry {
    size: u64,
    mtime_ns: u128,
    gen_num: u64,
    /// A marker for a file found to be binary; `bytes` is empty and must never be served.
    is_binary: bool,
    ref_count: AtomicU8,
    bytes: Arc<Vec<u8>>,
}

impl FileContentEntry {
    fn cost(&self) -> usize {
        if self.is_binary {
            BINARY_MARKER_COST
        } else {
            self.bytes.len()
        }
    }

    fn touch(&self) {
        let r = self.ref_count.load(Ordering::Relaxed);
        if r < MAX_CLOCK_REF {
            self.ref_count.store(r + 1, Ordering::Relaxed);
        }
    }
}

/// What a watched search finds in the content cache for one file.
pub enum ContentProbe {
    Miss,
    Bytes(Arc<Vec<u8>>),
    Binary,
}

struct ContentLru {
    map: HashMap<String, FileContentEntry>,
    order: VecDeque<(String, u64)>,
    next_gen: u64,
    total_bytes: usize,
    max_bytes: usize,
}

#[allow(dead_code)]
impl ContentLru {
    fn new(max_bytes: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            next_gen: 0,
            total_bytes: 0,
            max_bytes,
        }
    }

    fn compact_if_needed(&mut self) {
        if self.order.len() > self.map.len().saturating_mul(2).saturating_add(128) {
            let map = &self.map;
            self.order
                .retain(|(k, g)| map.get(k).is_some_and(|e| e.gen_num == *g));
        }
    }

    fn insert(&mut self, key: String, size: u64, mtime_ns: u128, bytes: Arc<Vec<u8>>) {
        let blen = bytes.len();
        if blen > MAX_SINGLE_CACHED_FILE_BYTES || blen > self.max_bytes {
            self.remove(&key);
            return;
        }
        self.insert_entry(key, size, mtime_ns, false, bytes);
    }

    fn insert_binary(&mut self, key: String, size: u64, mtime_ns: u128) {
        self.insert_entry(key, size, mtime_ns, true, Arc::new(Vec::new()));
    }

    fn insert_entry(&mut self, key: String, size: u64, mtime_ns: u128, is_binary: bool, bytes: Arc<Vec<u8>>) {
        let cost = if is_binary { BINARY_MARKER_COST } else { bytes.len() };
        if let Some(old) = self.map.remove(&key) {
            self.total_bytes = self.total_bytes.saturating_sub(old.cost());
        }
        // CLOCK eviction: a referenced entry loses one use and goes to the back instead of out.
        let mut spins = 0usize;
        let spin_limit = self.order.len().saturating_mul(MAX_CLOCK_REF as usize + 1);
        while self.total_bytes + cost > self.max_bytes {
            let Some((evict_key, evict_gen)) = self.order.pop_front() else {
                break;
            };
            let Some(entry) = self.map.get(&evict_key) else {
                continue;
            };
            if entry.gen_num != evict_gen {
                continue;
            }
            let r = entry.ref_count.load(Ordering::Relaxed);
            if r > 0 && spins < spin_limit {
                entry.ref_count.store(r - 1, Ordering::Relaxed);
                spins += 1;
                self.order.push_back((evict_key, evict_gen));
                continue;
            }
            if let Some(removed) = self.map.remove(&evict_key) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.cost());
            }
        }
        self.next_gen = self.next_gen.wrapping_add(1);
        let gen_num = self.next_gen;
        self.total_bytes += cost;
        self.order.push_back((key.clone(), gen_num));
        self.map.insert(
            key,
            FileContentEntry {
                size,
                mtime_ns,
                gen_num,
                is_binary,
                ref_count: AtomicU8::new(0),
                bytes,
            },
        );
        self.compact_if_needed();
    }

    fn get_if_matching(&self, key: &str, size: u64, mtime_ns: u128) -> Option<Arc<Vec<u8>>> {
        let hit = self.map.get(key)?;
        if !hit.is_binary && hit.size == size && hit.mtime_ns == mtime_ns {
            hit.touch();
            Some(hit.bytes.clone())
        } else {
            None
        }
    }

    fn get_unchecked(&self, key: &str) -> Option<Arc<Vec<u8>>> {
        let hit = self.map.get(key)?;
        if hit.is_binary {
            return None;
        }
        hit.touch();
        Some(hit.bytes.clone())
    }

    fn probe(&self, key: &str) -> ContentProbe {
        match self.map.get(key) {
            None => ContentProbe::Miss,
            Some(hit) => {
                hit.touch();
                if hit.is_binary {
                    ContentProbe::Binary
                } else {
                    ContentProbe::Bytes(hit.bytes.clone())
                }
            }
        }
    }

    fn remove(&mut self, key: &str) {
        if let Some(removed) = self.map.remove(key) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.cost());
        }
        self.compact_if_needed();
    }

    fn remove_under(&mut self, prefix: &str) {
        #[cfg(windows)]
        let slash_prefix = format!("{}\\", prefix.trim_end_matches('\\'));
        #[cfg(not(windows))]
        let slash_prefix = if prefix == "/" {
            "/".to_string()
        } else {
            format!("{}/", prefix.trim_end_matches('/'))
        };
        let to_remove: Vec<String> = self
            .map
            .keys()
            .filter(|k| k.as_str() == prefix || k.starts_with(&slash_prefix))
            .cloned()
            .collect();
        for k in to_remove {
            self.remove(&k);
        }
    }

    fn clear(&mut self) {
        self.map.clear();
        self.order.clear();
        self.total_bytes = 0;
    }
}

/// One cache-line-aligned shard (Apple Silicon lines are 128 bytes) with its own lock and counters.
#[repr(align(128))]
struct ContentShard {
    lru: RwLock<ContentLru>,
    hits: AtomicU64,
    misses: AtomicU64,
}

/// File contents keyed by path, split into [`CONTENT_SHARDS`] independently locked CLOCK caches.
struct ShardedContents {
    shards: Box<[ContentShard]>,
}

fn shard_index(key: &str) -> usize {
    // FNV-1a over the tail of the path: sibling files differ at the end, and the tail is cheap.
    let b = key.as_bytes();
    let mut h: u32 = 0x811c_9dc5;
    for &c in &b[b.len().saturating_sub(64)..] {
        h ^= c as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    (h as usize) % CONTENT_SHARDS
}

#[allow(dead_code)]
impl ShardedContents {
    fn new(max_bytes: usize) -> Self {
        let per_shard = (max_bytes / CONTENT_SHARDS).max(MAX_SINGLE_CACHED_FILE_BYTES);
        Self {
            shards: (0..CONTENT_SHARDS)
                .map(|_| ContentShard {
                    lru: RwLock::new(ContentLru::new(per_shard)),
                    hits: AtomicU64::new(0),
                    misses: AtomicU64::new(0),
                })
                .collect(),
        }
    }

    fn shard(&self, key: &str) -> &ContentShard {
        &self.shards[shard_index(key)]
    }

    fn get_unchecked(&self, key: &str) -> Option<Arc<Vec<u8>>> {
        self.shard(key).lru.read().get_unchecked(key)
    }

    fn get_if_matching(&self, key: &str, size: u64, mtime_ns: u128) -> Option<Arc<Vec<u8>>> {
        self.shard(key).lru.read().get_if_matching(key, size, mtime_ns)
    }

    fn probe(&self, key: &str) -> ContentProbe {
        self.shard(key).lru.read().probe(key)
    }

    fn insert(&self, key: String, size: u64, mtime_ns: u128, bytes: Arc<Vec<u8>>) {
        self.shard(&key).lru.write().insert(key, size, mtime_ns, bytes);
    }

    fn insert_binary(&self, key: String, size: u64, mtime_ns: u128) {
        self.shard(&key).lru.write().insert_binary(key, size, mtime_ns);
    }

    fn remove(&self, key: &str) {
        self.shard(key).lru.write().remove(key);
    }

    fn remove_under(&self, prefix: &str) {
        for s in self.shards.iter() {
            s.lru.write().remove_under(prefix);
        }
    }

    fn clear(&self) {
        for s in self.shards.iter() {
            s.lru.write().clear();
        }
    }

    fn total_bytes(&self) -> usize {
        self.shards.iter().map(|s| s.lru.read().total_bytes).sum()
    }

    fn record_hit(&self, key: &str) {
        self.shard(key).hits.fetch_add(1, Ordering::Relaxed);
    }

    fn record_miss(&self, key: &str) {
        self.shard(key).misses.fetch_add(1, Ordering::Relaxed);
    }

    fn hits_and_misses(&self) -> (u64, u64) {
        self.shards.iter().fold((0, 0), |(h, m), s| {
            (h + s.hits.load(Ordering::Relaxed), m + s.misses.load(Ordering::Relaxed))
        })
    }

    /// Commits a walk's captured files, taking each shard's write lock once.
    fn insert_batch(&self, items: Vec<KeyedFileRecord>) {
        let mut buckets: Vec<Vec<KeyedFileRecord>> =
            (0..CONTENT_SHARDS).map(|_| Vec::new()).collect();
        for item in items {
            let idx = shard_index(&item.0);
            buckets[idx].push(item);
        }
        for (idx, bucket) in buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let mut lru = self.shards[idx].lru.write();
            for (key, size, mtime_ns, bytes) in bucket {
                match bytes {
                    Some(b) => lru.insert(key, size, mtime_ns, b),
                    None => lru.insert_binary(key, size, mtime_ns),
                }
            }
        }
    }
}

pub struct DirWatcher {
    active: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    pub(crate) tree_epoch: Arc<AtomicU64>,
    pub(crate) content_epoch: Arc<AtomicU64>,
    #[cfg(windows)]
    stop_event: Option<Arc<OwnedHandle>>,
    #[cfg(target_os = "macos")]
    mac_stream: Mutex<Option<MacFsStream>>,
}

impl DirWatcher {
    fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.active.store(false, Ordering::Release);
        #[cfg(windows)]
        if let Some(evt) = &self.stop_event {
            if evt.is_valid() {
                unsafe {
                    SetEvent(evt.raw());
                }
            }
        }
        #[cfg(target_os = "macos")]
        if let Some(stream) = self.mac_stream.lock().take() {
            stream.stop_and_release();
        }
    }
}

impl Drop for DirWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

/// A cold walk of one tree that other searches of the same tree wait for instead of repeating.
struct WalkFlight {
    done: Mutex<bool>,
    cv: Condvar,
}

/// Held by the search leading a cold walk; dropping it (after `put_tree`, or on unwind) wakes
/// the searches waiting for that tree.
pub struct WalkLeader {
    cache: &'static WorkspaceCache,
    key: TreeKey,
    flight: Arc<WalkFlight>,
}

impl Drop for WalkLeader {
    fn drop(&mut self) {
        self.cache.inflight_walks.lock().remove(&self.key);
        *self.flight.done.lock() = true;
        self.flight.cv.notify_all();
    }
}

/// How long a search waits on another search's cold walk before walking itself.
const WALK_FLIGHT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub struct WorkspaceCache {
    enabled: AtomicBool,
    trees: Mutex<HashMap<TreeKey, Arc<TreeRecord>>>,
    watchers: Mutex<VecDeque<(PathBuf, Arc<DirWatcher>)>>,
    contents: ShardedContents,
    failed_walks: Mutex<HashMap<PathBuf, Instant>>,
    inflight_walks: Mutex<HashMap<TreeKey, Arc<WalkFlight>>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

static WORKSPACE_CACHE: OnceLock<WorkspaceCache> = OnceLock::new();

pub fn global() -> &'static WorkspaceCache {
    WORKSPACE_CACHE.get_or_init(|| {
        let disabled = std::env::var("FASTSH_NO_CACHE")
            .ok()
            .map(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes"))
            .unwrap_or(false);
        WorkspaceCache {
            enabled: AtomicBool::new((cfg!(windows) || cfg!(target_os = "macos")) && !disabled),
            trees: Mutex::new(HashMap::new()),
            watchers: Mutex::new(VecDeque::new()),
            contents: ShardedContents::new(MAX_CACHE_CONTENT_BYTES),
            failed_walks: Mutex::new(HashMap::new()),
            inflight_walks: Mutex::new(HashMap::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    })
}

thread_local! { static LRU_KEY_SCRATCH: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) }; }
#[cfg(windows)]
fn lru_key_into(p: &Path, buf: &mut String) {
    buf.clear();
    let s = p.to_string_lossy();
    let (prefix, raw) = if let Some(unc) = s.strip_prefix(r"\\?\UNC\") { ("\\\\", unc) } else { ("", s.strip_prefix(r"\\?\").unwrap_or(&s)) };
    buf.push_str(prefix);
    buf.extend(raw.chars().map(|c| if c == '/' { '\\' } else { c.to_ascii_lowercase() }));
}
#[cfg(not(windows))]
fn lru_key_into(p: &Path, buf: &mut String) {
    buf.clear();
    let s = p.to_string_lossy();
    let trimmed = s.trim_end_matches('/');
    if trimmed.is_empty() && s.starts_with('/') {
        buf.push('/');
    } else {
        buf.push_str(trimmed);
    }
}
fn lru_key(p: &Path) -> String { let mut buf = String::new(); lru_key_into(p, &mut buf); buf }
fn with_lru_key<T>(p: &Path, f: impl FnOnce(&str) -> T) -> T {
    LRU_KEY_SCRATCH.with(|c| { let mut b = c.borrow_mut(); lru_key_into(p, &mut b); f(&b) })
}

#[cfg(windows)]
fn canonical_key(p: &Path) -> PathBuf {
    let clean = crate::shell::canonicalize_clean(p).unwrap_or_else(|_| p.to_path_buf());
    PathBuf::from(clean.to_string_lossy().replace('/', "\\"))
}

#[cfg(not(windows))]
fn canonical_key(p: &Path) -> PathBuf {
    if let Ok(clean) = crate::shell::canonicalize_clean(p) {
        return clean;
    }
    let mut suffix = Vec::new();
    let mut cur = p;
    while let Some(name) = cur.file_name() {
        suffix.push(name.to_os_string());
        let Some(parent) = cur.parent() else { break };
        if parent.as_os_str().is_empty() {
            break;
        }
        if let Ok(mut resolved) = crate::shell::canonicalize_clean(parent) {
            for part in suffix.into_iter().rev() {
                resolved.push(part);
            }
            return resolved;
        }
        cur = parent;
    }
    p.to_path_buf()
}

#[cfg(windows)]
fn paths_ci_prefix(candidate: &Path, root: &Path) -> bool {
    let c = candidate.to_string_lossy().replace('/', "\\").to_ascii_lowercase();
    let r = root
        .to_string_lossy()
        .replace('/', "\\")
        .trim_end_matches('\\')
        .to_ascii_lowercase();
    if c == r {
        return true;
    }
    c.starts_with(&format!("{r}\\"))
}

#[cfg(not(windows))]
fn paths_ci_prefix(candidate: &Path, root: &Path) -> bool {
    candidate.starts_with(root)
}

pub(crate) fn metadata_sig(meta: &fs::Metadata) -> (u64, u128) {
    let size = meta.len();
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|st| st.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    #[cfg(unix)]
    let mtime_ns = {
        use std::os::unix::fs::MetadataExt;
        ((meta.ino() as u128) << 64) | (mtime_ns & 0xFFFF_FFFF_FFFF_FFFF)
    };
    (size, mtime_ns)
}

impl WorkspaceCache {
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    #[allow(dead_code)]
    pub fn set_enabled(&self, val: bool) {
        let enabled = (cfg!(windows) || cfg!(target_os = "macos")) && val;
        self.enabled.store(enabled, Ordering::Relaxed);
        if !enabled {
            self.clear_all();
        }
    }

    #[allow(dead_code)]
    pub fn clear_all(&self) {
        self.trees.lock().clear();
        let stopped: Vec<Arc<DirWatcher>> = {
            let mut w = self.watchers.lock();
            w.drain(..).map(|(_, dw)| dw).collect()
        };
        for dw in stopped {
            dw.stop();
        }
        self.contents.clear();
    }

    #[allow(dead_code)]
    pub fn unwatch_root(&self, root: &Path) {
        let key_root = canonical_key(root);
        self.trees
            .lock()
            .retain(|k, _| !paths_ci_prefix(&k.root, &key_root));
        let stopped: Vec<Arc<DirWatcher>> = {
            let mut w = self.watchers.lock();
            let mut kept = VecDeque::new();
            let mut to_stop = Vec::new();
            while let Some((p, dw)) = w.pop_front() {
                if paths_ci_prefix(&p, &key_root) || paths_ci_prefix(&key_root, &p) {
                    to_stop.push(dw);
                } else {
                    kept.push_back((p, dw));
                }
            }
            *w = kept;
            to_stop
        };
        for dw in stopped {
            dw.stop();
        }
        self.contents.remove_under(&lru_key(&key_root));
    }

    pub fn invalidate_file_mutation(&self, path: &Path, created_or_deleted: bool) {
        if !self.is_enabled() {
            return;
        }
        let canon = canonical_key(path);
        self.contents.remove(&lru_key(path));
        self.contents.remove(&lru_key(&canon));
        let name = canon
            .file_name()
            .and_then(|n| n.to_str())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();
        if created_or_deleted || name == ".gitignore" || name == ".ignore" || canon.is_dir() {
            self.invalidate_tree(&canon);
        } else {
            let watchers = self.watchers.lock();
            for (p, dw) in watchers.iter() {
                if paths_ci_prefix(&canon, p) {
                    dw.content_epoch.fetch_add(1, Ordering::AcqRel);
                }
            }
        }
    }

    pub fn invalidate_tree(&self, path: &Path) {
        if !self.is_enabled() {
            return;
        }
        let canon = canonical_key(path);
        {
            let watchers = self.watchers.lock();
            for (p, dw) in watchers.iter() {
                if paths_ci_prefix(&canon, p) || paths_ci_prefix(p, &canon) {
                    dw.tree_epoch.fetch_add(1, Ordering::AcqRel);
                    dw.content_epoch.fetch_add(1, Ordering::AcqRel);
                }
            }
        }
        let trees = self.trees.lock();
        for (k, rec) in trees.iter() {
            if paths_ci_prefix(&canon, &k.root) || paths_ci_prefix(&k.root, &canon) {
                rec.dirty.store(true, Ordering::Release);
            }
        }
        drop(trees);
        let raw_key = lru_key(path);
        let canon_key = lru_key(&canon);
        self.contents.remove_under(&raw_key);
        if canon_key != raw_key {
            self.contents.remove_under(&canon_key);
        }
    }

    /// Starts or attaches an active watcher before beginning a tree walk, capturing its epoch.
    pub fn begin_watched_walk(&self, root: &Path) -> Option<(Arc<DirWatcher>, u64)> {
        if !self.is_enabled() {
            return None;
        }
        let canon_root = canonical_key(root);
        if !canon_root.is_dir() {
            return None;
        }
        if self
            .failed_walks
            .lock()
            .get(&canon_root)
            .is_some_and(|at| at.elapsed() < FAILED_WALK_BACKOFF)
        {
            return None;
        }
        let dw = self.ensure_watcher(&canon_root);
        if !dw.active.load(Ordering::Acquire) {
            return None;
        }
        let epoch = dw.tree_epoch.load(Ordering::Acquire);
        Some((dw, epoch))
    }

    /// Records that a watched walk under `root` hit errors, so later walks skip cache capture
    /// for [`FAILED_WALK_BACKOFF`] instead of buffering files that would be discarded again.
    pub fn note_failed_walk(&self, root: &Path) {
        let mut failed = self.failed_walks.lock();
        if failed.len() >= 64 {
            failed.retain(|_, at| at.elapsed() < FAILED_WALK_BACKOFF);
        }
        failed.insert(canonical_key(root), Instant::now());
    }

    /// Returns cached tree entries if the directory has an active non-dirty watcher at matching epoch.
    pub fn get_tree(
        &self,
        root: &Path,
        hidden: bool,
        no_ignore: bool,
        max_depth: Option<usize>,
    ) -> Option<Arc<TreeRecord>> {
        if !self.is_enabled() {
            return None;
        }
        let key = TreeKey {
            root: canonical_key(root),
            hidden,
            no_ignore,
            max_depth,
        };
        let current_epoch = {
            let watchers = self.watchers.lock();
            watchers
                .iter()
                .find(|(p, _)| *p == key.root)
                .and_then(|(_, w)| {
                    if w.active.load(Ordering::Acquire) {
                        Some(w.tree_epoch.load(Ordering::Acquire))
                    } else {
                        None
                    }
                })
        };

        let Some(watcher_epoch) = current_epoch else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };

        let guard = self.trees.lock();
        if let Some(rec) = guard.get(&key) {
            if !rec.dirty.load(Ordering::Acquire) && rec.watcher_epoch == watcher_epoch {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Some(rec.clone());
            }
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_tree(
        &self,
        root: &Path,
        hidden: bool,
        no_ignore: bool,
        max_depth: Option<usize>,
        mut entries: Vec<CachedFileEntry>,
        skipped_ignored: usize,
        walk_ticket: Option<(Arc<DirWatcher>, u64)>,
    ) {
        if !self.is_enabled() || entries.len() > MAX_CACHED_TREE_ENTRIES {
            return;
        }
        let canon_root = canonical_key(root);
        if !canon_root.is_dir() {
            return;
        }
        let (dw, walk_epoch) = match walk_ticket {
            Some((dw, epoch)) => {
                if !dw.active.load(Ordering::Acquire)
                    || dw.tree_epoch.load(Ordering::Acquire) != epoch
                {
                    return;
                }
                (dw, epoch)
            }
            None => {
                let dw = self.ensure_watcher(&canon_root);
                if !dw.active.load(Ordering::Acquire) {
                    return;
                }
                let ep = dw.tree_epoch.load(Ordering::Acquire);
                (dw, ep)
            }
        };

        for e in &mut entries {
            if !e.rel_path.is_empty() && e.rel_path != "." && !e.rel_path.starts_with("..") {
                #[cfg(windows)]
                {
                    e.abs_path = canon_root.join(e.rel_path.replace('/', "\\"));
                }
                #[cfg(not(windows))]
                {
                    e.abs_path = canon_root.join(&e.rel_path);
                }
            }
        }

        if dw.tree_epoch.load(Ordering::Acquire) != walk_epoch {
            return;
        }

        let key = TreeKey {
            root: canon_root.clone(),
            hidden,
            no_ignore,
            max_depth,
        };
        let rec = Arc::new(TreeRecord {
            root: canon_root,
            hidden,
            no_ignore,
            max_depth,
            entries: Arc::new(entries),
            skipped_ignored,
            dirty: Arc::new(AtomicBool::new(false)),
            watcher_epoch: walk_epoch,
            built_at: Instant::now(),
        });
        let mut trees = self.trees.lock();
        if trees.len() >= 24 && !trees.contains_key(&key) {
            trees.clear();
        }
        trees.insert(key, rec);
    }

    fn ensure_watcher(&self, canon_root: &Path) -> Arc<DirWatcher> {
        let mut evicted_roots = Vec::new();
        let mut evicted_watchers = Vec::new();
        let result = {
            let mut watchers = self.watchers.lock();
            let mut i = 0;
            while i < watchers.len() {
                if !watchers[i].1.active.load(Ordering::Acquire)
                    || watchers[i].1.stop.load(Ordering::Acquire)
                {
                    if let Some((dead_root, dead_w)) = watchers.remove(i) {
                        evicted_watchers.push(dead_w);
                        evicted_roots.push(dead_root);
                    }
                } else {
                    i += 1;
                }
            }
            if let Some((_, existing)) = watchers.iter().find(|(p, _)| p == canon_root) {
                existing.clone()
            } else {
                while watchers.len() >= MAX_WATCHED_ROOTS {
                    if let Some((old_root, old_w)) = watchers.pop_front() {
                        evicted_watchers.push(old_w);
                        evicted_roots.push(old_root);
                    }
                }

                let watcher = spawn_dir_watcher(canon_root.to_path_buf());
                if watcher.active.load(Ordering::Acquire) {
                    watchers.push_back((canon_root.to_path_buf(), watcher.clone()));
                }
                watcher
            }
        };
        for dead_w in evicted_watchers {
            dead_w.stop();
        }
        for old_root in evicted_roots {
            self.trees.lock().retain(|k, _| k.root != old_root);
            self.contents.remove_under(&lru_key(&old_root));
        }
        result
    }

    /// Becomes the leader of a cold walk of `root`, or waits for the walk already in flight.
    ///
    /// Returns the leader guard (hold it until the tree is committed with `put_tree`), or
    /// `None` after another search's walk finished, when the caller should retry `get_tree`
    /// and walk on its own only if that still misses.
    pub fn lead_or_wait_walk(
        &'static self,
        root: &Path,
        hidden: bool,
        no_ignore: bool,
        max_depth: Option<usize>,
    ) -> Option<WalkLeader> {
        if !self.is_enabled() {
            return None;
        }
        let key = TreeKey {
            root: canonical_key(root),
            hidden,
            no_ignore,
            max_depth,
        };
        let existing = {
            let mut inflight = self.inflight_walks.lock();
            match inflight.get(&key) {
                Some(flight) => flight.clone(),
                None => {
                    let flight = Arc::new(WalkFlight {
                        done: Mutex::new(false),
                        cv: Condvar::new(),
                    });
                    inflight.insert(key.clone(), flight.clone());
                    return Some(WalkLeader {
                        cache: self,
                        key,
                        flight,
                    });
                }
            }
        };
        let deadline = Instant::now() + WALK_FLIGHT_TIMEOUT;
        let mut done = existing.done.lock();
        while !*done {
            if existing.cv.wait_until(&mut done, deadline).timed_out() {
                break;
            }
        }
        None
    }

    /// Fast O(1) read-lock cache lookup returning `None` on miss (used for cache-only fast path).
    pub fn get_cached_bytes(&self, path: &Path) -> Option<Arc<Vec<u8>>> {
        if !self.is_enabled() {
            return None;
        }
        with_lru_key(path, |k| {
            let hit = self.contents.get_unchecked(k)?;
            self.contents.record_hit(k);
            Some(hit)
        })
    }

    /// Reads a file for a search of a watched tree, trusting the watcher to evict changed files.
    ///
    /// Files found binary (see [`sniff_binary`]) are remembered as markers, so later searches
    /// skip them with no syscalls. `skip_binary` says whether the caller would skip a binary
    /// file anyway; when it would not, a marked file is streamed from disk.
    pub fn read_for_search(&self, path: &Path, skip_binary: bool) -> std::io::Result<SearchRead> {
        if !self.is_enabled() {
            return Ok(SearchRead::Stream);
        }
        let probed = with_lru_key(path, |k| {
            let p = self.contents.probe(k);
            match p {
                ContentProbe::Miss => self.contents.record_miss(k),
                _ => self.contents.record_hit(k),
            }
            p
        });
        match probed {
            ContentProbe::Bytes(b) => return Ok(SearchRead::Bytes(b)),
            ContentProbe::Binary => {
                return Ok(if skip_binary {
                    SearchRead::SkipBinary
                } else {
                    SearchRead::Stream
                });
            }
            ContentProbe::Miss => {}
        }
        let mut file = fs::File::open(path)?;
        let meta = file.metadata()?;
        let (size, mtime_ns) = metadata_sig(&meta);
        if size > MAX_SINGLE_CACHED_FILE_BYTES as u64 {
            // Too big to keep, but a binary file is cheap to remember from its first 8 KiB.
            let mut head = vec![0u8; BINARY_SNIFF_BYTES];
            let mut filled = 0;
            while filled < head.len() {
                match std::io::Read::read(&mut file, &mut head[filled..])? {
                    0 => break,
                    n => filled += n,
                }
            }
            if sniff_binary(&head[..filled]) {
                self.contents.insert_binary(lru_key(path), size, mtime_ns);
                if skip_binary {
                    return Ok(SearchRead::SkipBinary);
                }
            }
            return Ok(SearchRead::Stream);
        }
        let mut raw = Vec::with_capacity((size as usize).saturating_add(1));
        std::io::Read::read_to_end(&mut file, &mut raw)?;
        if raw.len() > MAX_SINGLE_CACHED_FILE_BYTES {
            return Ok(SearchRead::Bytes(Arc::new(raw)));
        }
        if sniff_binary(&raw) {
            self.contents.insert_binary(lru_key(path), size, mtime_ns);
            return Ok(if skip_binary {
                SearchRead::SkipBinary
            } else {
                SearchRead::Bytes(Arc::new(raw))
            });
        }
        let bytes = Arc::new(raw);
        if memchr::memchr(0, &bytes[..bytes.len().min(BINARY_SNIFF_BYTES)]).is_none() {
            self.contents.insert(lru_key(path), size, mtime_ns, bytes.clone());
        }
        Ok(SearchRead::Bytes(bytes))
    }

    /// Reads file bytes with metadata validation against the hot LRU cache.
    pub fn read_file_verified(&self, path: &Path) -> std::io::Result<Arc<Vec<u8>>> {
        if !self.is_enabled() {
            return fs::read(path).map(Arc::new);
        }
        let meta = fs::metadata(path)?;
        let (size, mtime_ns) = metadata_sig(&meta);
        if size as usize <= MAX_SINGLE_CACHED_FILE_BYTES {
            if let Some(hit) = with_lru_key(path, |k| {
                let hit = self.contents.get_if_matching(k, size, mtime_ns);
                if hit.is_some() {
                    self.contents.record_hit(k);
                }
                hit
            }) {
                return Ok(hit);
            }
        }
        let canon = canonical_key(path);
        if canon != path && size as usize <= MAX_SINGLE_CACHED_FILE_BYTES {
            if let Some(hit) = with_lru_key(&canon, |k| {
                let hit = self.contents.get_if_matching(k, size, mtime_ns);
                if hit.is_some() {
                    self.contents.record_hit(k);
                }
                hit
            }) {
                return Ok(hit);
            }
        }
        let canon_key = lru_key(&canon);
        self.contents.record_miss(&canon_key);
        let bytes = Arc::new(fs::read(&canon)?);
        if bytes.len() <= MAX_SINGLE_CACHED_FILE_BYTES
            && memchr::memchr(0, &bytes[..bytes.len().min(BINARY_SNIFF_BYTES)]).is_none()
        {
            self.contents.insert(canon_key, size, mtime_ns, bytes.clone());
        }
        Ok(bytes)
    }

    /// Fast hot-walk file read when the directory watcher guarantees eviction on writes.
    pub fn read_file_for_watched_walk(&self, path: &Path) -> std::io::Result<Arc<Vec<u8>>> {
        if !self.is_enabled() {
            return fs::read(path).map(Arc::new);
        }
        if let Some(hit) = self.get_cached_bytes(path) {
            return Ok(hit);
        }
        let key = lru_key(path);
        self.contents.record_miss(&key);
        let mut file = fs::File::open(path)?;
        let meta = file.metadata()?;
        let (size, mtime_ns) = metadata_sig(&meta);
        let mut raw = Vec::with_capacity(
            (size.min(MAX_SINGLE_CACHED_FILE_BYTES as u64) as usize).saturating_add(1),
        );
        std::io::Read::read_to_end(&mut file, &mut raw)?;
        let bytes = Arc::new(raw);
        if bytes.len() <= MAX_SINGLE_CACHED_FILE_BYTES
            && memchr::memchr(0, &bytes[..bytes.len().min(BINARY_SNIFF_BYTES)]).is_none()
        {
            self.contents.insert(key, size, mtime_ns, bytes.clone());
        }
        Ok(bytes)
    }

    /// Commits the files a watched walk read: text as bytes, binary files (`None`) as markers.
    pub fn put_file_bytes_batch(&self, items: Vec<FileRecord>) {
        if !self.is_enabled() || items.is_empty() {
            return;
        }
        self.contents.insert_batch(
            items
                .into_iter()
                .filter(|(_, _, _, b)| b.as_ref().is_none_or(|b| b.len() <= MAX_SINGLE_CACHED_FILE_BYTES))
                .map(|(p, size, mtime_ns, bytes)| (lru_key(&p), size, mtime_ns, bytes))
                .collect(),
        );
    }

    pub fn stats_summary(&self) -> (usize, usize, usize, u64, u64) {
        let tree_count = self.trees.lock().len();
        let entry_count: usize = self.trees.lock().values().map(|r| r.entries.len()).sum();
        let lru_bytes = self.contents.total_bytes();
        let (content_hits, content_misses) = self.contents.hits_and_misses();
        (
            tree_count,
            entry_count,
            lru_bytes,
            self.hits.load(Ordering::Relaxed) + content_hits,
            self.misses.load(Ordering::Relaxed) + content_misses,
        )
    }
}

/// How a watched search should read one file.
pub enum SearchRead {
    /// The whole file, from the cache or just read.
    Bytes(Arc<Vec<u8>>),
    /// The file is binary and the caller asked to skip binary files.
    SkipBinary,
    /// Search the file by streaming it from disk.
    Stream,
}

#[cfg(windows)]
fn spawn_dir_watcher(root: PathBuf) -> Arc<DirWatcher> {
    let active = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let tree_epoch = Arc::new(AtomicU64::new(1));
    let content_epoch = Arc::new(AtomicU64::new(1));

    let wide: Vec<u16> = root
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let dir_raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_LIST_DIRECTORY,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            null_mut(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OVERLAPPED,
            null_mut(),
        )
    };
    if dir_raw == INVALID_HANDLE_VALUE || dir_raw.is_null() {
        return Arc::new(DirWatcher {
            active,
            stop,
            tree_epoch,
            content_epoch,
            stop_event: None,
        });
    }
    let dir_handle = Arc::new(OwnedHandle(dir_raw));

    let io_raw = unsafe { CreateEventW(null(), 1, 0, null()) };
    let stop_raw = unsafe { CreateEventW(null(), 1, 0, null()) };
    if io_raw.is_null() || stop_raw.is_null() {
        if !io_raw.is_null() {
            drop(OwnedHandle(io_raw));
        }
        if !stop_raw.is_null() {
            drop(OwnedHandle(stop_raw));
        }
        return Arc::new(DirWatcher {
            active,
            stop,
            tree_epoch,
            content_epoch,
            stop_event: None,
        });
    }
    let io_event = Arc::new(OwnedHandle(io_raw));
    let stop_event = Arc::new(OwnedHandle(stop_raw));

    let (ready_tx, ready_rx) = mpsc::sync_channel::<bool>(1);

    let active_t = active.clone();
    let stop_t = stop.clone();
    let tree_ep_t = tree_epoch.clone();
    let content_ep_t = content_epoch.clone();
    let dir_t = dir_handle.clone();
    let io_t = io_event.clone();
    let stop_ev_t = stop_event.clone();
    let root_t = root.clone();

    thread::spawn(move || {
        let mut buf = vec![0u32; 16 * 1024]; // 64 KB, 4-byte aligned
        let filter = FILE_NOTIFY_CHANGE_FILE_NAME
            | FILE_NOTIFY_CHANGE_DIR_NAME
            | FILE_NOTIFY_CHANGE_LAST_WRITE
            | FILE_NOTIFY_CHANGE_SIZE;
        let mut armed_sent = false;

        while !stop_t.load(Ordering::Acquire) {
            unsafe {
                ResetEvent(io_t.raw());
            }
            let mut ov: OVERLAPPED = unsafe { std::mem::zeroed() };
            ov.hEvent = io_t.raw();

            let ok = unsafe {
                ReadDirectoryChangesW(
                    dir_t.raw(),
                    buf.as_mut_ptr() as *mut core::ffi::c_void,
                    (buf.len() * std::mem::size_of::<u32>()) as u32,
                    1,
                    filter,
                    null_mut(),
                    &mut ov,
                    None,
                )
            };
            if ok == 0 {
                let err = unsafe { GetLastError() };
                if err != ERROR_IO_PENDING {
                    if !armed_sent {
                        let _ = ready_tx.send(false);
                    }
                    break;
                }
            }
            if !armed_sent {
                armed_sent = true;
                active_t.store(true, Ordering::Release);
                let _ = ready_tx.send(true);
            }

            let handles = [io_t.raw(), stop_ev_t.raw()];
            let wait_res = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, INFINITE) };
            if wait_res != WAIT_OBJECT_0 || stop_t.load(Ordering::Acquire) {
                unsafe {
                    CancelIoEx(dir_t.raw(), &ov);
                    let mut dummy: u32 = 0;
                    GetOverlappedResult(dir_t.raw(), &ov, &mut dummy, 1);
                }
                break;
            }

            let mut returned: u32 = 0;
            let got = unsafe { GetOverlappedResult(dir_t.raw(), &ov, &mut returned, 1) };
            if got == 0 || stop_t.load(Ordering::Acquire) {
                break;
            }
            if returned == 0 {
                tree_ep_t.fetch_add(1, Ordering::AcqRel);
                content_ep_t.fetch_add(1, Ordering::AcqRel);
                global().contents.remove_under(&lru_key(&root_t));
                continue;
            }

            let ret_len = (returned as usize).min(buf.len() * std::mem::size_of::<u32>());
            let buf_bytes =
                unsafe { std::slice::from_raw_parts(buf.as_ptr() as *const u8, ret_len) };

            let mut offset = 0usize;
            let mut structural_change = false;
            loop {
                if offset.saturating_add(12) > ret_len {
                    break;
                }
                let next_entry =
                    u32::from_le_bytes(buf_bytes[offset..offset + 4].try_into().unwrap()) as usize;
                let action =
                    u32::from_le_bytes(buf_bytes[offset + 4..offset + 8].try_into().unwrap());
                let name_len =
                    u32::from_le_bytes(buf_bytes[offset + 8..offset + 12].try_into().unwrap())
                        as usize;
                let name_start = offset + 12;
                let name_end = name_start.saturating_add(name_len);
                if name_end > ret_len {
                    break;
                }
                let mut wide_name = Vec::with_capacity(name_len / 2);
                for chunk in buf_bytes[name_start..name_end].as_chunks::<2>().0 {
                    wide_name.push(u16::from_le_bytes([chunk[0], chunk[1]]));
                }
                let rel = OsString::from_wide(&wide_name);
                let full_changed = root_t.join(&rel);
                let changed_key = lru_key(&full_changed);
                if action == FILE_ACTION_MODIFIED {
                    global().contents.remove(&changed_key);
                } else {
                    global().contents.remove_under(&changed_key);
                }
                content_ep_t.fetch_add(1, Ordering::AcqRel);

                let rel_lower = rel.to_string_lossy().to_ascii_lowercase();
                if action != FILE_ACTION_MODIFIED
                    || rel_lower.ends_with(".gitignore")
                    || rel_lower.ends_with(".ignore")
                {
                    structural_change = true;
                }

                if next_entry == 0 {
                    break;
                }
                if next_entry < 12 || offset.saturating_add(next_entry) > ret_len {
                    break;
                }
                offset += next_entry;
            }

            if structural_change {
                tree_ep_t.fetch_add(1, Ordering::AcqRel);
            }
        }

        global().contents.remove_under(&lru_key(&root_t));
        content_ep_t.fetch_add(1, Ordering::AcqRel);
        tree_ep_t.fetch_add(1, Ordering::AcqRel);
        active_t.store(false, Ordering::Release);
    });

    let _ = ready_rx.recv_timeout(Duration::from_millis(500));

    Arc::new(DirWatcher {
        active,
        stop,
        tree_epoch,
        content_epoch,
        stop_event: Some(stop_event),
    })
}

#[cfg(target_os = "macos")]
struct MacFsStream {
    stream: *mut core::ffi::c_void,
    queue: *mut core::ffi::c_void,
}

#[cfg(target_os = "macos")]
unsafe impl Send for MacFsStream {}

#[cfg(target_os = "macos")]
impl MacFsStream {
    fn stop_and_release(self) {
        if let Some(api) = fsevents_api() {
            unsafe {
                (api.stream_stop)(self.stream);
                (api.stream_invalidate)(self.stream);
                (api.stream_release)(self.stream);
                dispatch_release(self.queue);
            }
        }
    }
}

#[cfg(target_os = "macos")]
#[repr(C)]
struct FSEventStreamContext {
    version: isize,
    info: *mut core::ffi::c_void,
    retain: Option<unsafe extern "C" fn(*const core::ffi::c_void) -> *const core::ffi::c_void>,
    release: Option<unsafe extern "C" fn(*const core::ffi::c_void)>,
    copy_description: Option<unsafe extern "C" fn(*const core::ffi::c_void) -> *const core::ffi::c_void>,
}

#[cfg(target_os = "macos")]
type FSEventStreamCallback = unsafe extern "C" fn(
    stream_ref: *const core::ffi::c_void,
    client_info: *mut core::ffi::c_void,
    num_events: usize,
    event_paths: *mut core::ffi::c_void,
    event_flags: *const u32,
    event_ids: *const u64,
);

#[cfg(target_os = "macos")]
struct FSEventsApi {
    cf_string_create_with_bytes: unsafe extern "C" fn(
        *const core::ffi::c_void,
        *const u8,
        isize,
        u32,
        u8,
    ) -> *const core::ffi::c_void,
    cf_array_create: unsafe extern "C" fn(
        *const core::ffi::c_void,
        *const *const core::ffi::c_void,
        isize,
        *const core::ffi::c_void,
    ) -> *const core::ffi::c_void,
    cf_release: unsafe extern "C" fn(*const core::ffi::c_void),
    cf_type_array_callbacks: *const core::ffi::c_void,
    stream_create: unsafe extern "C" fn(
        *const core::ffi::c_void,
        FSEventStreamCallback,
        *mut FSEventStreamContext,
        *const core::ffi::c_void,
        u64,
        f64,
        u32,
    ) -> *mut core::ffi::c_void,
    stream_set_dispatch_queue: unsafe extern "C" fn(*mut core::ffi::c_void, *mut core::ffi::c_void),
    stream_start: unsafe extern "C" fn(*mut core::ffi::c_void) -> u8,
    stream_stop: unsafe extern "C" fn(*mut core::ffi::c_void),
    stream_invalidate: unsafe extern "C" fn(*mut core::ffi::c_void),
    stream_release: unsafe extern "C" fn(*mut core::ffi::c_void),
}

#[cfg(target_os = "macos")]
unsafe impl Send for FSEventsApi {}

#[cfg(target_os = "macos")]
unsafe impl Sync for FSEventsApi {}

#[cfg(target_os = "macos")]
extern "C" {
    fn dispatch_queue_create(
        label: *const libc::c_char,
        attr: *const core::ffi::c_void,
    ) -> *mut core::ffi::c_void;
    fn dispatch_release(object: *mut core::ffi::c_void);
}

#[cfg(target_os = "macos")]
fn fsevents_api() -> Option<&'static FSEventsApi> {
    static API: OnceLock<Option<FSEventsApi>> = OnceLock::new();
    API.get_or_init(|| unsafe {
        let cf = libc::dlopen(
            c"/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation".as_ptr(),
            libc::RTLD_LAZY | libc::RTLD_LOCAL,
        );
        let cs = libc::dlopen(
            c"/System/Library/Frameworks/CoreServices.framework/CoreServices".as_ptr(),
            libc::RTLD_LAZY | libc::RTLD_LOCAL,
        );
        if cf.is_null() || cs.is_null() {
            return None;
        }
        macro_rules! load_sym {
            ($lib:expr, $name:literal, $ty:ty) => {{
                let ptr = libc::dlsym($lib, $name.as_ptr());
                if ptr.is_null() {
                    return None;
                }
                std::mem::transmute::<*mut core::ffi::c_void, $ty>(ptr)
            }};
        }
        let cf_type_array_callbacks =
            libc::dlsym(cf, c"kCFTypeArrayCallBacks".as_ptr()) as *const core::ffi::c_void;
        if cf_type_array_callbacks.is_null() {
            return None;
        }
        Some(FSEventsApi {
            cf_string_create_with_bytes: load_sym!(
                cf,
                c"CFStringCreateWithBytes",
                unsafe extern "C" fn(*const core::ffi::c_void, *const u8, isize, u32, u8) -> *const core::ffi::c_void
            ),
            cf_array_create: load_sym!(
                cf,
                c"CFArrayCreate",
                unsafe extern "C" fn(*const core::ffi::c_void, *const *const core::ffi::c_void, isize, *const core::ffi::c_void) -> *const core::ffi::c_void
            ),
            cf_release: load_sym!(cf, c"CFRelease", unsafe extern "C" fn(*const core::ffi::c_void)),
            cf_type_array_callbacks,
            stream_create: load_sym!(
                cs,
                c"FSEventStreamCreate",
                unsafe extern "C" fn(*const core::ffi::c_void, FSEventStreamCallback, *mut FSEventStreamContext, *const core::ffi::c_void, u64, f64, u32) -> *mut core::ffi::c_void
            ),
            stream_set_dispatch_queue: load_sym!(
                cs,
                c"FSEventStreamSetDispatchQueue",
                unsafe extern "C" fn(*mut core::ffi::c_void, *mut core::ffi::c_void)
            ),
            stream_start: load_sym!(cs, c"FSEventStreamStart", unsafe extern "C" fn(*mut core::ffi::c_void) -> u8),
            stream_stop: load_sym!(cs, c"FSEventStreamStop", unsafe extern "C" fn(*mut core::ffi::c_void)),
            stream_invalidate: load_sym!(cs, c"FSEventStreamInvalidate", unsafe extern "C" fn(*mut core::ffi::c_void)),
            stream_release: load_sym!(cs, c"FSEventStreamRelease", unsafe extern "C" fn(*mut core::ffi::c_void)),
        })
    })
    .as_ref()
}

#[cfg(target_os = "macos")]
struct MacWatcherCtx {
    root_key: String,
    stop: Arc<AtomicBool>,
    tree_epoch: Arc<AtomicU64>,
    content_epoch: Arc<AtomicU64>,
}

#[cfg(target_os = "macos")]
unsafe extern "C" fn release_mac_watcher_ctx(info: *const core::ffi::c_void) {
    if !info.is_null() {
        drop(Box::from_raw(info as *mut MacWatcherCtx));
    }
}

#[cfg(target_os = "macos")]
unsafe extern "C" fn mac_fsevents_callback(
    _stream_ref: *const core::ffi::c_void,
    client_info: *mut core::ffi::c_void,
    num_events: usize,
    event_paths: *mut core::ffi::c_void,
    event_flags: *const u32,
    _event_ids: *const u64,
) {
    if client_info.is_null() || num_events == 0 {
        return;
    }
    let ctx = &*(client_info as *const MacWatcherCtx);
    if ctx.stop.load(Ordering::Acquire) {
        return;
    }

    const FLAG_MUST_SCAN_SUBDIRS: u32 = 0x0000_0001;
    const FLAG_USER_DROPPED: u32 = 0x0000_0002;
    const FLAG_KERNEL_DROPPED: u32 = 0x0000_0004;
    const FLAG_ROOT_CHANGED: u32 = 0x0000_0020;
    const FLAG_MOUNT: u32 = 0x0000_0040;
    const FLAG_UNMOUNT: u32 = 0x0000_0080;
    const FLAG_RESCAN_MASK: u32 = FLAG_MUST_SCAN_SUBDIRS
        | FLAG_USER_DROPPED
        | FLAG_KERNEL_DROPPED
        | FLAG_ROOT_CHANGED
        | FLAG_MOUNT
        | FLAG_UNMOUNT;
    const FLAG_ITEM_CREATED: u32 = 0x0000_0100;
    const FLAG_ITEM_REMOVED: u32 = 0x0000_0200;
    const FLAG_ITEM_RENAMED: u32 = 0x0000_0800;
    const FLAG_ITEM_IS_FILE: u32 = 0x0001_0000;
    const FLAG_ITEM_IS_DIR: u32 = 0x0002_0000;
    const FLAG_STRUCTURAL_MASK: u32 =
        FLAG_ITEM_CREATED | FLAG_ITEM_REMOVED | FLAG_ITEM_RENAMED | FLAG_ITEM_IS_DIR;

    let paths = std::slice::from_raw_parts(event_paths as *const *const libc::c_char, num_events);
    let flags = std::slice::from_raw_parts(event_flags, num_events);

    let mut full_rescan = false;
    let mut structural_change = false;
    let mut single_removals: Vec<String> = Vec::new();
    let mut tree_removals: Vec<String> = Vec::new();

    for (&c_path, &fl) in paths.iter().zip(flags.iter()) {
        if (fl & FLAG_RESCAN_MASK) != 0 {
            full_rescan = true;
            structural_change = true;
            break;
        }
        if c_path.is_null() {
            continue;
        }
        let Ok(raw_str) = std::ffi::CStr::from_ptr(c_path).to_str() else {
            full_rescan = true;
            structural_change = true;
            break;
        };
        let key = {
            let trimmed = raw_str.trim_end_matches('/');
            if trimmed.is_empty() && raw_str.starts_with('/') {
                "/".to_string()
            } else {
                trimmed.to_string()
            }
        };
        let is_file_only = (fl & FLAG_ITEM_IS_FILE) != 0 && (fl & FLAG_STRUCTURAL_MASK) == 0;
        let is_ignore_file = key.ends_with("/.gitignore")
            || key.ends_with("/.ignore")
            || key == ".gitignore"
            || key == ".ignore";
        if is_file_only && !is_ignore_file {
            single_removals.push(key);
        } else {
            structural_change = true;
            tree_removals.push(key);
        }
    }

    let contents = &global().contents;
    if full_rescan {
        contents.remove_under(&ctx.root_key);
    } else {
        for k in &single_removals {
            contents.remove(k);
        }
        for k in &tree_removals {
            contents.remove_under(k);
        }
    }
    ctx.content_epoch.fetch_add(1, Ordering::AcqRel);
    if structural_change {
        ctx.tree_epoch.fetch_add(1, Ordering::AcqRel);
    }
}

#[cfg(target_os = "macos")]
fn spawn_dir_watcher(root: PathBuf) -> Arc<DirWatcher> {
    let active = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let tree_epoch = Arc::new(AtomicU64::new(1));
    let content_epoch = Arc::new(AtomicU64::new(1));

    let inactive = || {
        Arc::new(DirWatcher {
            active: active.clone(),
            stop: stop.clone(),
            tree_epoch: tree_epoch.clone(),
            content_epoch: content_epoch.clone(),
            mac_stream: Mutex::new(None),
        })
    };

    let Some(api) = fsevents_api() else {
        return inactive();
    };
    let Some(root_str) = root.to_str() else {
        return inactive();
    };

    const CF_STRING_ENCODING_UTF8: u32 = 0x0800_0100;
    const FS_EVENT_STREAM_EVENT_ID_SINCE_NOW: u64 = 0xFFFF_FFFF_FFFF_FFFF;
    const FS_EVENT_CREATE_FLAGS: u32 = 0x0000_0002 | 0x0000_0004 | 0x0000_0010; // NoDefer | WatchRoot | FileEvents

    unsafe {
        let cf_path = (api.cf_string_create_with_bytes)(
            std::ptr::null(),
            root_str.as_ptr(),
            root_str.len() as isize,
            CF_STRING_ENCODING_UTF8,
            0,
        );
        if cf_path.is_null() {
            return inactive();
        }
        let paths_arr = (api.cf_array_create)(
            std::ptr::null(),
            &cf_path,
            1,
            api.cf_type_array_callbacks,
        );
        (api.cf_release)(cf_path);
        if paths_arr.is_null() {
            return inactive();
        }

        let ctx_box = Box::new(MacWatcherCtx {
            root_key: lru_key(&root),
            stop: stop.clone(),
            tree_epoch: tree_epoch.clone(),
            content_epoch: content_epoch.clone(),
        });
        let ctx_ptr = Box::into_raw(ctx_box);
        let mut fs_ctx = FSEventStreamContext {
            version: 0,
            info: ctx_ptr as *mut core::ffi::c_void,
            retain: None,
            release: Some(release_mac_watcher_ctx),
            copy_description: None,
        };

        let stream = (api.stream_create)(
            std::ptr::null(),
            mac_fsevents_callback,
            &mut fs_ctx,
            paths_arr,
            FS_EVENT_STREAM_EVENT_ID_SINCE_NOW,
            0.0,
            FS_EVENT_CREATE_FLAGS,
        );
        (api.cf_release)(paths_arr);
        if stream.is_null() {
            drop(Box::from_raw(ctx_ptr));
            return inactive();
        }

        let queue = dispatch_queue_create(c"fastsh.fsevents".as_ptr(), std::ptr::null());
        if queue.is_null() {
            (api.stream_release)(stream);
            return inactive();
        }

        (api.stream_set_dispatch_queue)(stream, queue);
        let started = (api.stream_start)(stream) != 0;
        if !started {
            (api.stream_invalidate)(stream);
            (api.stream_release)(stream);
            dispatch_release(queue);
            return inactive();
        }

        active.store(true, Ordering::Release);
        Arc::new(DirWatcher {
            active,
            stop,
            tree_epoch,
            content_epoch,
            mac_stream: Mutex::new(Some(MacFsStream { stream, queue })),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(not(windows))]
    use std::thread;
    #[cfg(not(windows))]
    use std::time::Duration;

    #[test]
    fn cache_invalidates_synchronously_and_via_watcher() {
        let base = std::env::temp_dir().join(format!("fastsh_wcache_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let file = base.join("sample.txt");
        fs::write(&file, "v1\n").unwrap();

        let cache = global();
        assert!(cache.is_enabled());
        let d1 = cache.read_file_verified(&file).unwrap();
        assert_eq!(&*d1, b"v1\n");

        fs::write(&file, "v2_updated\n").unwrap();
        let d2 = cache.read_file_verified(&file).unwrap();
        assert_eq!(&*d2, b"v2_updated\n");

        cache.unwatch_root(&base);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn lru_key_normalizes_unc_and_lru_evicts_old_entries() {
        #[cfg(windows)]
        {
            assert_eq!(
                lru_key(Path::new(r"\\?\UNC\Server\Share\Repo\File.RS")),
                r"\\server\share\repo\file.rs"
            );
            assert_eq!(
                lru_key(Path::new(r"\\?\F:\Repos\Fastsh\SRC\Main.rs")),
                r"f:\repos\fastsh\src\main.rs"
            );
        }
        #[cfg(not(windows))]
        {
            assert_eq!(lru_key(Path::new("/tmp/Repo/Main.rs/")), "/tmp/Repo/Main.rs");
            assert_eq!(lru_key(Path::new("/")), "/");
        }

        let mut lru = ContentLru::new(10);
        lru.insert("a".into(), 1, 0, Arc::new(vec![1; 6]));
        lru.insert("b".into(), 1, 0, Arc::new(vec![2; 6]));
        // 'a' should be evicted because max_bytes is 10
        assert!(lru.get_if_matching("a", 1, 0).is_none());
        assert!(lru.get_if_matching("b", 1, 0).is_some());
    }

    #[test]
    fn clock_eviction_keeps_hot_entries_through_a_cold_scan() {
        let mut lru = ContentLru::new(30);
        lru.insert("hot".into(), 1, 0, Arc::new(vec![0; 10]));
        lru.insert("cold1".into(), 1, 0, Arc::new(vec![0; 10]));
        lru.insert("cold2".into(), 1, 0, Arc::new(vec![0; 10]));
        assert!(lru.get_unchecked("hot").is_some());
        // A scan of new files evicts the unreferenced ones first.
        lru.insert("scan1".into(), 1, 0, Arc::new(vec![0; 10]));
        lru.insert("scan2".into(), 1, 0, Arc::new(vec![0; 10]));
        assert!(lru.get_unchecked("hot").is_some());
        assert!(lru.get_unchecked("cold1").is_none());
        assert!(lru.get_unchecked("cold2").is_none());
        assert!(lru.total_bytes <= 30);
    }

    #[test]
    fn binary_markers_are_never_served_as_bytes_and_cost_little() {
        let mut lru = ContentLru::new(1024);
        lru.insert_binary("bin".into(), 10_000_000, 7);
        assert!(lru.get_unchecked("bin").is_none());
        assert!(lru.get_if_matching("bin", 10_000_000, 7).is_none());
        assert!(matches!(lru.probe("bin"), ContentProbe::Binary));
        assert_eq!(lru.total_bytes, BINARY_MARKER_COST);
        lru.insert("bin".into(), 3, 8, Arc::new(b"txt".to_vec()));
        assert_eq!(lru.get_unchecked("bin").as_deref().map(|v| v.as_slice()), Some(&b"txt"[..]));
        assert_eq!(lru.total_bytes, 3);
        assert!(sniff_binary(b"PK\x03\x04\x00\x00"));
        assert!(!sniff_binary(b"\xFF\xFEa\x00b\x00"));
        assert!(!sniff_binary(b"plain text\n"));
    }

    #[test]
    fn sharded_contents_route_removals_and_batches_to_every_shard() {
        let contents = ShardedContents::new(CONTENT_SHARDS * MAX_SINGLE_CACHED_FILE_BYTES);
        let items: Vec<_> = (0..64)
            .map(|i| (format!("/w/dir/file{i}.txt"), 1, 0, Some(Arc::new(vec![b'x'; 4]))))
            .chain(std::iter::once(("/w/dir/blob.bin".to_string(), 1, 0, None)))
            .collect();
        contents.insert_batch(items);
        assert!(contents.get_unchecked("/w/dir/file5.txt").is_some());
        assert!(matches!(contents.probe("/w/dir/blob.bin"), ContentProbe::Binary));
        assert_eq!(contents.total_bytes(), 64 * 4 + BINARY_MARKER_COST);
        contents.remove_under("/w/dir");
        assert_eq!(contents.total_bytes(), 0);
        assert!(contents.get_unchecked("/w/dir/file5.txt").is_none());
    }

    #[test]
    fn read_for_search_marks_binary_files_and_streams_them_when_asked() {
        let base = std::env::temp_dir().join(format!("fastsh_wcache_bin_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let base = canonical_key(&base);
        let bin = base.join("blob.bin");
        let big_bin = base.join("big.bin");
        let text = base.join("notes.txt");
        let utf16 = base.join("wide.txt");
        fs::write(&bin, b"\x89PNG\x00\x00data").unwrap();
        let mut big = vec![b'a'; MAX_SINGLE_CACHED_FILE_BYTES + 10];
        big[100] = 0;
        fs::write(&big_bin, &big).unwrap();
        fs::write(&text, b"hello\n").unwrap();
        fs::write(&utf16, b"\xFF\xFEh\x00i\x00").unwrap();

        let cache = global();
        let _ = cache.begin_watched_walk(&base);
        assert!(matches!(cache.read_for_search(&bin, true).unwrap(), SearchRead::SkipBinary));
        assert!(matches!(cache.read_for_search(&bin, true).unwrap(), SearchRead::SkipBinary));
        assert!(matches!(cache.read_for_search(&bin, false).unwrap(), SearchRead::Stream));
        assert!(cache.get_cached_bytes(&bin).is_none());
        assert!(matches!(cache.read_for_search(&big_bin, true).unwrap(), SearchRead::SkipBinary));
        assert!(matches!(cache.read_for_search(&big_bin, false).unwrap(), SearchRead::Stream));
        match cache.read_for_search(&text, true).unwrap() {
            SearchRead::Bytes(b) => assert_eq!(&*b, b"hello\n"),
            _ => panic!("text file must be read"),
        }
        assert!(cache.get_cached_bytes(&text).is_some());
        match cache.read_for_search(&utf16, true).unwrap() {
            SearchRead::Bytes(b) => assert_eq!(&*b, b"\xFF\xFEh\x00i\x00"),
            _ => panic!("a UTF-16 file is text, not binary"),
        }

        // A synchronous mutation drops the marker so the new contents are read.
        fs::write(&bin, b"now text\n").unwrap();
        cache.invalidate_file_mutation(&bin, false);
        assert!(matches!(cache.read_for_search(&bin, true).unwrap(), SearchRead::Bytes(_)));

        cache.unwatch_root(&base);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn concurrent_cold_walks_of_one_tree_elect_a_single_leader() {
        let base = std::env::temp_dir().join(format!("fastsh_wcache_flight_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let cache = global();
        let leader = cache.lead_or_wait_walk(&base, false, false, None).expect("first caller leads");
        // A different tree key leads its own walk.
        let other = cache.lead_or_wait_walk(&base, true, false, None).expect("other key leads");
        drop(other);

        let started = std::time::Instant::now();
        let base_t = base.clone();
        let follower =
            std::thread::spawn(move || global().lead_or_wait_walk(&base_t, false, false, None).is_none());
        std::thread::sleep(std::time::Duration::from_millis(80));
        drop(leader);
        assert!(follower.join().unwrap(), "a concurrent caller waits instead of leading");
        assert!(started.elapsed() >= std::time::Duration::from_millis(80));
        // Once the flight lands, the next caller leads a fresh walk.
        assert!(cache.lead_or_wait_walk(&base, false, false, None).is_some());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn stale_walk_epoch_rejects_outdated_tree_snapshot() {
        let base = std::env::temp_dir().join(format!("fastsh_wcache_epoch_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let f = base.join("a.txt");
        fs::write(&f, "hello\n").unwrap();

        let cache = global();
        let ticket = cache.begin_watched_walk(&base).unwrap();
        // Bump tree_epoch via synchronous tree mutation before stale walk commits
        cache.invalidate_tree(&base);
        cache.put_tree(
            &base,
            false,
            false,
            None,
            vec![CachedFileEntry {
                abs_path: f.clone(),
                rel_path: "a.txt".into(),
                file_name: "a.txt".into(),
                ext_lower: "txt".into(),
                is_dir: false,
                is_file: true,
                is_symlink: false,
            }],
            0,
            Some(ticket),
        );
        assert!(cache.get_tree(&base, false, false, None).is_none());

        cache.unwatch_root(&base);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn directory_delete_and_rename_evict_cached_children() {
        let base = std::env::temp_dir().join(format!("fastsh_wcache_dir_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let sub = base.join("nested");
        fs::create_dir_all(&sub).unwrap();
        let child = sub.join("leaf.txt");
        fs::write(&child, "cached_payload\n").unwrap();

        let cache = global();
        let _ = cache.begin_watched_walk(&base);
        let d1 = cache.read_file_verified(&child).unwrap();
        assert_eq!(&*d1, b"cached_payload\n");

        let child_key = lru_key(&canonical_key(&child));
        // Remove child directory directly and wait briefly for directory watcher event
        fs::remove_dir_all(&sub).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < deadline {
            if cache.contents.get_unchecked(&child_key).is_none() {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        assert!(
            cache.contents.get_unchecked(&child_key).is_none(),
            "stale child remained in content LRU after directory deletion"
        );

        cache.unwatch_root(&base);
        let _ = fs::remove_dir_all(&base);
    }
}
