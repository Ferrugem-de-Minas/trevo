//! Who may use how much of the memory of a session.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::resources_datafusion_err;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

/// Whoever can go to the disk must do it a little before the memory ends. The
/// rest of the query, that can't, would fail without the few bytes it needs.
/// Those that can go share what there is: a sort that took everything would leave
/// another without the memory for its first rows, and that one has nothing to put on the disk.
#[derive(Debug)]
pub struct Memory {
    limit: usize,
    used: AtomicUsize,
    /// By those that can't go to the disk.
    fixed: AtomicUsize,
    /// How many can.
    sharing: AtomicUsize,
}

/// The least that each one can count on: a few batches of rows.
const SHARE: usize = 2 * 1024 * 1024;

impl Memory {
    pub fn new(limit: usize) -> Self {
        Self { limit, used: AtomicUsize::new(0), fixed: AtomicUsize::new(0), sharing: AtomicUsize::new(0) }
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

    fn register(&self, consumer: &MemoryConsumer) {
        self.sharing.fetch_add(consumer.can_spill() as usize, Ordering::Relaxed);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.sharing.fetch_sub(consumer.can_spill() as usize, Ordering::Relaxed);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        if !reservation.consumer().can_spill() {
            self.fixed.fetch_add(additional, Ordering::Relaxed);
        }
        self.used.fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        if !reservation.consumer().can_spill() {
            self.fixed.fetch_sub(shrink, Ordering::Relaxed);
        }
        self.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        // `grow` may have gone beyond the limit, and asking for nothing is still fine.
        if additional == 0 {
            return Ok(());
        }
        let shares = reservation.consumer().can_spill();
        let limit = if shares {
            let most = self.limit - self.limit / 8;
            let sharing = self.sharing.load(Ordering::Relaxed);
            let share = (most.saturating_sub(self.fixed.load(Ordering::Relaxed)) / sharing.max(1)).max(SHARE);
            let wanted = reservation.size().saturating_add(additional);
            if sharing > 1 && wanted > share {
                let name = reservation.consumer().name();
                return Err(resources_datafusion_err!("{name} needs {wanted} bytes, and its share is {share}"));
            }
            // Within its share, it may use what is kept for the others.
            if sharing > 1 {
                self.limit
            } else {
                most
            }
        } else {
            self.limit
        };
        let grown = |used: usize| used.checked_add(additional).filter(|n| *n <= limit);
        let result = self.used.try_update(Ordering::Relaxed, Ordering::Relaxed, grown);
        if result.is_ok() && !shares {
            self.fixed.fetch_add(additional, Ordering::Relaxed);
        }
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

    #[test]
    fn nobody_takes_the_share_of_another() {
        let mb = 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(Memory::new(24 * mb));
        let sorts: Vec<_> =
            (0..4).map(|i| MemoryConsumer::new(format!("sort{i}")).with_can_spill(true).register(&pool)).collect();
        assert!(sorts[0].try_grow(5 * mb).is_ok() && sorts[0].try_grow(mb).is_err());
        let join = MemoryConsumer::new("join").register(&pool);
        assert!(join.try_grow(5 * mb).is_ok());
        for sort in &sorts[1..] {
            assert!(sort.try_grow(4 * mb).is_ok() && sort.try_grow(mb).is_err());
        }
        drop(sorts);
        drop(join);
        let alone = MemoryConsumer::new("alone").with_can_spill(true).register(&pool);
        assert!(pool.reserved() == 0 && alone.try_grow(21 * mb).is_ok());
    }
}
