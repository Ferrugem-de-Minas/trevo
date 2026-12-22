//! Who may use how much of the memory of a session.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::resources_datafusion_err;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};

/// Whoever can go to the disk must do it a little before the memory ends. The
/// rest of the query, that can't, would fail without the few bytes it needs.
#[derive(Debug)]
pub struct Memory {
    limit: usize,
    used: AtomicUsize,
}

impl Memory {
    pub fn new(limit: usize) -> Self {
        Self { limit, used: AtomicUsize::new(0) }
    }
}

impl fmt::Display for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} of {} bytes in use", self.reserved(), self.limit)
    }
}

impl MemoryPool for Memory {
    fn name(&self) -> &str {
        "trevo"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        self.used.fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        self.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        // `grow` may have gone beyond the limit, and asking for nothing is still fine.
        if additional == 0 {
            return Ok(());
        }
        let limit = if reservation.consumer().can_spill() { self.limit - self.limit / 8 } else { self.limit };
        let grown = |used: usize| used.checked_add(additional).filter(|n| *n <= limit);
        let result = self.used.fetch_update(Ordering::Relaxed, Ordering::Relaxed, grown);
        result.map(|_| ()).map_err(|used| {
            let name = reservation.consumer().name();
            resources_datafusion_err!("{name} needs {additional} more bytes, and {used} of {limit} are in use")
        })
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::memory_pool::MemoryConsumer;

    use super::*;

    #[test]
    fn the_disk_leaves_room_for_the_others() {
        let pool: Arc<dyn MemoryPool> = Arc::new(Memory::new(800));
        let sort = MemoryConsumer::new("sort").with_can_spill(true).register(&pool);
        let sum = MemoryConsumer::new("sum").register(&pool);
        assert!(sort.try_grow(700).is_ok() && sort.try_grow(1).is_err());
        assert!(sum.try_grow(100).is_ok() && sum.try_grow(1).is_err());
        sort.grow(50);
        assert!(sum.try_grow(0).is_ok());
        drop(sort);
        assert!(pool.reserved() == 100 && sum.try_grow(700).is_ok());
    }
}
