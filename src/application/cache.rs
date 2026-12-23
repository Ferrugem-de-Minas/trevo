//! Results kept for a while, when the configuration asks for it.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;

/// A larger result is not kept.
pub const RESULT_BYTES: usize = 16 * 1024 * 1024;
const TOTAL_BYTES: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct Kept {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// When it was kept, its size and itself.
type Results = HashMap<String, (Instant, usize, Kept)>;

pub struct Cache {
    lifetime: Duration,
    /// The second number changes with each write, so that a result read before
    /// it is not kept after it.
    results: Mutex<(Results, u64)>,
}

impl Cache {
    pub fn new(lifetime: Duration) -> Option<Self> {
        (!lifetime.is_zero()).then(|| Self { lifetime, results: Default::default() })
    }

    /// The result, or the number to give to `put` after reading it.
    pub fn get(&self, key: &str) -> Result<Kept, u64> {
        let mut slot = self.results.lock().unwrap();
        slot.0.retain(|_, (at, ..)| at.elapsed() < self.lifetime);
        slot.0.get(key).map(|(_, _, kept)| kept.clone()).ok_or(slot.1)
    }

    pub fn put(&self, key: String, generation: u64, kept: Kept) {
        let size = kept.batches.iter().map(RecordBatch::get_array_memory_size).sum::<usize>();
        let mut slot = self.results.lock().unwrap();
        let used: usize = slot.0.values().map(|(_, size, _)| size).sum();
        if slot.1 == generation && size <= RESULT_BYTES && used + size <= TOTAL_BYTES {
            slot.0.insert(key, (Instant::now(), size, kept));
        }
    }

    pub fn clear(&self) {
        let mut slot = self.results.lock().unwrap();
        slot.0.clear();
        slot.1 += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Schema;
    use std::sync::Arc;

    #[test]
    fn forgets_with_time_and_with_writes() {
        let empty = || Kept { schema: Arc::new(Schema::empty()), batches: vec![] };
        assert!(Cache::new(Duration::ZERO).is_none());
        let cache = Cache::new(Duration::from_secs(3600)).unwrap();
        let generation = cache.get("a").err().unwrap();
        cache.put("a".into(), generation, empty());
        assert!(cache.get("a").is_ok());
        cache.clear();
        // Read before the write, delivered after it.
        cache.put("a".into(), generation, empty());
        assert!(cache.get("a").is_err());
        let brief = Cache::new(Duration::from_millis(1)).unwrap();
        brief.put("a".into(), 0, empty());
        std::thread::sleep(Duration::from_millis(5));
        assert!(brief.get("a").is_err());
    }
}
