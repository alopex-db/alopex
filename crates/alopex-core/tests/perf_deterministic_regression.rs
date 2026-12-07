//! Deterministic performance regression tests for core hot paths.
//!
//! These tests run in a dedicated test binary so the `#[global_allocator]`
//! observer does not affect unrelated integration tests, and only assert on
//! deterministic metrics (allocation counts, requested bytes, and search work stats)
//! rather than wall-clock timings.
//!
//! Scope note: `measure_allocs` tracks `thread_local!` counters and therefore
//! covers synchronous, single-threaded hot paths; `realloc` counts `new_size`
//! as total requested allocation bytes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use alopex_core::kv::memory::MemoryKV;
use alopex_core::kv::{KVStore, KVTransaction};
use alopex_core::types::TxnMode;
use alopex_core::vector::hnsw::{HnswConfig, HnswIndex};
use alopex_core::vector::Metric;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

struct AllocMeter;

#[derive(Clone, Copy, Debug, Default)]
struct AllocSnapshot {
    calls: usize,
    bytes: usize,
}

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_CALLS: Cell<usize> = const { Cell::new(0) };
    static ALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc(size: usize) {
    let _ = TRACKING.try_with(|tracking| {
        if tracking.get() {
            let _ = ALLOC_CALLS.try_with(|c| c.set(c.get() + 1));
            let _ = ALLOC_BYTES.try_with(|b| b.set(b.get() + size));
        }
    });
}

unsafe impl GlobalAlloc for AllocMeter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_alloc(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_alloc(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_alloc(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: AllocMeter = AllocMeter;

fn measure_allocs<T>(f: impl FnOnce() -> T) -> (T, AllocSnapshot) {
    struct ResetGuard;
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            TRACKING.with(|t| t.set(false));
        }
    }

    ALLOC_CALLS.with(|c| c.set(0));
    ALLOC_BYTES.with(|b| b.set(0));
    TRACKING.with(|t| t.set(true));
    let _guard = ResetGuard;

    let result = f();

    let snapshot = AllocSnapshot {
        calls: ALLOC_CALLS.with(|c| c.get()),
        bytes: ALLOC_BYTES.with(|b| b.get()),
    };
    (result, snapshot)
}

#[test]
fn memory_kv_scan_prefix_bounded_allocations() {
    let store = MemoryKV::new();
    {
        let mut txn = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..1_000u32 {
            let prefix = if i < 50 { "hot:" } else { "cold:" };
            let key = format!("{prefix}{i:04}").into_bytes();
            let val = vec![0xABu8; 32];
            txn.put(key, val).unwrap();
        }
        txn.commit_self().unwrap();
    }

    let mut txn = store.begin(TxnMode::ReadOnly).unwrap();
    let (count, stats) = measure_allocs(|| {
        let iter = txn.scan_prefix(b"hot:").unwrap();
        iter.count()
    });
    assert_eq!(count, 50);
    // Baseline observed: calls=204, bytes=3100 (4 allocs/entry + iterator setup).
    // +1 extra clone/allocation per entry (+50 calls) breaches `calls <= 230`,
    // while `bytes <= 8192` absorbs minor std/allocator layout differences across OSes.
    assert!(stats.calls <= 230, "too many alloc calls: {stats:?}");
    assert!(stats.bytes <= 8192, "too many alloc bytes: {stats:?}");
}

#[test]
fn memory_kv_empty_scan_prefix_minimal_allocations() {
    let store = MemoryKV::new();
    {
        let mut txn = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..200u32 {
            txn.put(format!("k:{i:04}").into_bytes(), vec![1u8; 16])
                .unwrap();
        }
        txn.commit_self().unwrap();
    }

    let mut txn = store.begin(TxnMode::ReadOnly).unwrap();
    let (count, stats) = measure_allocs(|| {
        let iter = txn.scan_prefix(b"missing:").unwrap();
        iter.count()
    });
    assert_eq!(count, 0);
    // Baseline observed: calls=4, bytes=312.
    assert!(stats.calls <= 12, "too many alloc calls: {stats:?}");
    assert!(stats.bytes <= 1024, "too many alloc bytes: {stats:?}");
}

#[test]
fn hnsw_search_bounded_allocations_and_work() {
    let dim = 32;
    let count = 500;
    let mut rng = StdRng::seed_from_u64(42);
    let config = HnswConfig::default()
        .with_dimension(dim)
        .with_metric(Metric::L2)
        .with_m(16)
        .with_ef_construction(64);
    let mut index = HnswIndex::create("perf_guard", config).unwrap();
    let mut query = Vec::new();
    for i in 0..count {
        let key = (i as u64).to_be_bytes();
        let vec: Vec<f32> = (0..dim).map(|_| rng.gen::<f32>()).collect();
        if i == 0 {
            query = vec.clone();
        }
        index.upsert(&key, &vec, &[]).unwrap();
    }

    let ((results, search_stats), stats) =
        measure_allocs(|| index.search(&query, 5, Some(16)).unwrap());
    assert_eq!(results.len(), 5);
    // Baseline observed: distance_computations=294 (< 500 full scan), alloc calls=25, bytes=7496.
    assert!(
        search_stats.distance_computations <= 360,
        "HNSW search work regressed: {search_stats:?}"
    );
    assert!(stats.calls <= 45, "too many alloc calls: {stats:?}");
    assert!(stats.bytes <= 16_384, "too many alloc bytes: {stats:?}");
}
