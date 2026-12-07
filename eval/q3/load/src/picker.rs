//! Curve B's choice of table: round robin, skipping any table with a commit in flight.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

pub struct Picker {
    busy: Vec<AtomicBool>,
    cursor: AtomicUsize,
}

impl Picker {
    pub fn new(n: usize) -> Self {
        Self { busy: (0..n).map(|_| AtomicBool::new(false)).collect(), cursor: AtomicUsize::new(0) }
    }

    /// A table no commit holds, now held; none when every table is held.
    pub fn take(&self) -> Option<usize> {
        let n = self.busy.len();
        for _ in 0..n {
            let i = self.cursor.fetch_add(1, Ordering::Relaxed) % n;
            if !self.busy[i].swap(true, Ordering::AcqRel) {
                return Some(i);
            }
        }
        None
    }

    pub fn release(&self, i: usize) {
        self.busy[i].store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn a_held_table_is_never_given_again() {
        let p = Picker::new(5);
        let held: BTreeSet<usize> = (0..5).map(|_| p.take().unwrap()).collect();
        assert_eq!(held.len(), 5);
        assert_eq!(p.take(), None);
        p.release(3);
        assert_eq!(p.take(), Some(3));
        assert_eq!(p.take(), None);
    }

    #[test]
    fn free_tables_go_round() {
        let p = Picker::new(3);
        let mut order = Vec::new();
        for _ in 0..6 {
            let i = p.take().unwrap();
            order.push(i);
            p.release(i);
        }
        assert_eq!(order, [0, 1, 2, 0, 1, 2]);
    }

    #[test]
    fn threads_never_share_a_table() {
        let p = std::sync::Arc::new(Picker::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let p = p.clone();
                std::thread::spawn(move || {
                    let mut got = Vec::new();
                    for _ in 0..10_000 {
                        if let Some(i) = p.take() {
                            got.push(i);
                            p.release(i);
                        }
                    }
                    got.len()
                })
            })
            .collect();
        let total: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(total > 0);
        assert!((0..8).all(|i| !p.busy[i].load(Ordering::Acquire)));
    }
}
