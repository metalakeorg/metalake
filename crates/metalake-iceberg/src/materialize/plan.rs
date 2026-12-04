use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use uuid::Uuid;

pub(crate) const AT_ONCE: usize = 4;
pub(crate) const ACTIVE: Duration = Duration::from_secs(1);
pub(crate) const WARM: Duration = Duration::from_secs(10);
pub(crate) const QUIET: Duration = Duration::from_secs(30);
pub(crate) const UNMARKED: Duration = Duration::from_secs(60);
pub(crate) const RETRY: Duration = Duration::from_secs(1);
pub(crate) const RETRY_MAX: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Due {
    since: Instant,
    failures: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Loading { due: Due, again: Option<Instant> },
    Waiting { until: Instant, due: Due },
}

#[derive(Debug)]
pub(crate) struct Plan {
    marked: BTreeMap<Uuid, BTreeSet<i32>>,
    states: BTreeMap<Uuid, State>,
    due: BTreeMap<Uuid, Due>,
    pause: Duration,
    active: Option<Instant>,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            marked: BTreeMap::new(),
            states: BTreeMap::new(),
            due: BTreeMap::new(),
            pause: UNMARKED,
            active: None,
        }
    }
}

impl Plan {
    pub(crate) fn marked(&mut self, marked: impl IntoIterator<Item = (i32, Uuid)>, now: Instant) {
        let mut by_table: BTreeMap<Uuid, BTreeSet<i32>> = BTreeMap::new();
        for (ref_id, table) in marked {
            by_table.entry(table).or_default().insert(ref_id);
        }
        let entered: Vec<Uuid> = by_table
            .keys()
            .filter(|t| !self.marked.contains_key(t))
            .copied()
            .collect();
        self.marked = by_table;
        for table in entered {
            self.make_due(table, now);
        }
        let marked = &self.marked;
        self.due.retain(|table, _| marked.contains_key(table));
        self.states
            .retain(|table, state| marked.contains_key(table) || matches!(state, State::Loading { .. }));
        if self.marked.is_empty() {
            self.pause = UNMARKED;
        } else if self.pause == UNMARKED {
            self.pause = ACTIVE;
            self.active = Some(now);
        }
    }

    pub(crate) fn committed(&mut self, touched: &[(i32, Uuid)], now: Instant) {
        let mut any = false;
        for (ref_id, table) in touched {
            if self.marked.get(table).is_some_and(|refs| refs.contains(ref_id)) {
                self.make_due(*table, now);
                any = true;
            }
        }
        if any {
            self.active = Some(now);
        }
        let warm = self.active.is_some_and(|at| now.saturating_duration_since(at) < WARM);
        self.pause = match (self.marked.is_empty(), warm) {
            (true, _) => UNMARKED,
            (false, true) => ACTIVE,
            (false, false) => (self.pause * 2).min(QUIET),
        };
    }

    pub(crate) fn woken(&mut self) {
        self.pause = ACTIVE;
    }

    pub(crate) fn done(&mut self, table: Uuid, loaded: bool, now: Instant) -> Option<Duration> {
        let Some(State::Loading { due, again }) = self.states.remove(&table) else {
            return None;
        };
        let lag = now.saturating_duration_since(due.since);
        if !self.marked.contains_key(&table) {
            return loaded.then_some(lag);
        }
        if loaded {
            if let Some(since) = again {
                self.due.insert(table, Due { since, failures: 0 });
            }
            return Some(lag);
        }
        let failures = due.failures + 1;
        let wait = RETRY.saturating_mul(1 << (failures - 1).min(16)).min(RETRY_MAX);
        let due = Due {
            since: due.since,
            failures,
        };
        self.states.insert(table, State::Waiting { until: now + wait, due });
        None
    }

    pub(crate) fn start(&mut self, now: Instant) -> Vec<Uuid> {
        let over: Vec<(Uuid, Due)> = self
            .states
            .iter()
            .filter_map(|(table, state)| match state {
                State::Waiting { until, due } if *until <= now => Some((*table, *due)),
                _ => None,
            })
            .collect();
        for (table, due) in over {
            self.states.remove(&table);
            self.due.insert(table, due);
        }
        let room = AT_ONCE.saturating_sub(self.loading());
        let started: Vec<(Uuid, Due)> = self.due.iter().take(room).map(|(t, d)| (*t, *d)).collect();
        for (table, due) in &started {
            self.due.remove(table);
            self.states.insert(*table, State::Loading { due: *due, again: None });
        }
        started.into_iter().map(|(table, _)| table).collect()
    }

    pub(crate) fn lag(&self, table: Uuid, now: Instant) -> Option<Duration> {
        let since = match (self.due.get(&table), self.states.get(&table)) {
            (Some(due), _) => due.since,
            (None, Some(State::Loading { due, .. } | State::Waiting { due, .. })) => due.since,
            (None, None) => return None,
        };
        Some(now.saturating_duration_since(since))
    }

    pub(crate) fn pause(&self) -> Duration {
        self.pause
    }

    pub(crate) fn wake_at(&self) -> Option<Instant> {
        self.states
            .values()
            .filter_map(|state| match state {
                State::Waiting { until, .. } => Some(*until),
                State::Loading { .. } => None,
            })
            .min()
    }

    pub(crate) fn any_marked(&self) -> bool {
        !self.marked.is_empty()
    }

    fn loading(&self) -> usize {
        self.states
            .values()
            .filter(|state| matches!(state, State::Loading { .. }))
            .count()
    }

    fn make_due(&mut self, table: Uuid, now: Instant) {
        match self.states.get_mut(&table) {
            Some(State::Loading { again, .. }) => {
                again.get_or_insert(now);
            }
            Some(State::Waiting { .. }) => {}
            None => {
                self.due.entry(table).or_insert(Due {
                    since: now,
                    failures: 0,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAIN: i32 = 1;
    const DEV: i32 = 2;

    fn table(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn loading(tables: &[Uuid], now: Instant) -> Plan {
        let mut plan = Plan::default();
        plan.marked(tables.iter().map(|t| (MAIN, *t)), now);
        let started = plan.start(now);
        assert_eq!(started.len(), tables.len().min(AT_ONCE));
        plan
    }

    #[test]
    fn rest6_commits_during_load_coalesce() {
        let (now, t) = (Instant::now(), table(1));
        let mut plan = loading(&[t], now);
        for _ in 0..50 {
            plan.committed(&[(MAIN, t)], now);
            assert!(plan.start(now).is_empty(), "never two loads of a table");
        }
        plan.done(t, true, now);
        assert_eq!(plan.start(now), [t], "once more, for all fifty");
        plan.done(t, true, now);
        assert!(plan.start(now).is_empty(), "and then nothing");
    }

    #[test]
    fn rest6_marked_table_due_once() {
        let now = Instant::now();
        let (t, u) = (table(1), table(2));
        let mut plan = Plan::default();
        plan.marked([(MAIN, t)], now);
        assert_eq!(plan.start(now), [t], "what it misses is generated");
        plan.done(t, true, now);
        plan.marked([(MAIN, t), (MAIN, u)], now);
        assert_eq!(plan.start(now), [u], "only the table newly marked");
    }

    #[test]
    fn rest6_commit_on_unmarked_ref_skips() {
        let (now, t) = (Instant::now(), table(1));
        let mut plan = Plan::default();
        plan.marked([(MAIN, t)], now);
        plan.start(now);
        plan.done(t, true, now);
        plan.committed(&[(DEV, t), (MAIN, table(9))], now);
        assert!(plan.start(now).is_empty());
        plan.committed(&[(MAIN, t)], now);
        assert_eq!(plan.start(now), [t]);
    }

    #[test]
    fn rest6_concurrent_loads_bounded() {
        let now = Instant::now();
        let tables: Vec<Uuid> = (1..=10).map(table).collect();
        let mut plan = Plan::default();
        plan.marked(tables.iter().map(|t| (MAIN, *t)), now);
        let first = plan.start(now);
        assert_eq!(first.len(), AT_ONCE);
        assert!(plan.start(now).is_empty(), "no room");
        plan.done(first[0], true, now);
        assert_eq!(plan.start(now).len(), 1, "room for one");
        let mut loaded = first.len() + 1;
        while loaded < tables.len() {
            let room: Vec<Uuid> = plan.states.keys().copied().collect();
            for t in room {
                plan.done(t, true, now);
            }
            loaded += plan.start(now).len();
        }
        assert_eq!(loaded, tables.len(), "each loaded once");
    }

    #[test]
    fn rest6_failed_load_retries_with_backoff() {
        let (now, t) = (Instant::now(), table(1));
        let mut plan = loading(&[t], now);
        let mut at = now;
        for wait in [1, 2, 4, 8, 16, 32, 60, 60] {
            plan.done(t, false, at);
            let wait = Duration::from_secs(wait);
            assert_eq!(plan.wake_at(), Some(at + wait));
            assert!(
                plan.start(at + wait - Duration::from_millis(1)).is_empty(),
                "not before its wait"
            );
            at += wait;
            assert_eq!(plan.start(at), [t]);
        }
        plan.done(t, true, at);
        plan.committed(&[(MAIN, t)], now);
        plan.start(at);
        plan.done(t, false, at);
        assert_eq!(
            plan.wake_at(),
            Some(at + RETRY),
            "a load that succeeded starts the waits again"
        );
    }

    #[test]
    fn rest6_unmarked_table_skips() {
        let (now, t, u) = (Instant::now(), table(1), table(2));
        let mut plan = loading(&[t, u], now);
        plan.done(u, false, now);
        plan.committed(&[(MAIN, t)], now);
        plan.marked([], now);
        plan.done(t, true, now);
        assert!(
            plan.start(now + RETRY_MAX).is_empty(),
            "neither loaded again nor tried again"
        );
        assert_eq!(plan.wake_at(), None);
        plan.committed(&[(MAIN, t)], now);
        assert!(plan.start(now).is_empty());
    }

    #[test]
    fn rest6_marked_again_during_load_reloads() {
        let (now, t) = (Instant::now(), table(1));
        let mut plan = loading(&[t], now);
        plan.marked([], now);
        plan.marked([(MAIN, t)], now);
        plan.done(t, true, now);
        assert_eq!(plan.start(now), [t]);
    }

    #[test]
    fn rest6_feed_poll_interval_adapts() {
        let (t0, t) = (Instant::now(), table(1));
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut plan = Plan::default();
        assert_eq!(plan.pause(), UNMARKED, "nothing marked");
        plan.committed(&[(MAIN, t)], at(0));
        assert_eq!(plan.pause(), UNMARKED, "commits of tables not marked");
        plan.marked([(MAIN, t)], at(0));
        assert_eq!(plan.pause(), ACTIVE);
        plan.committed(&[], at(9));
        assert_eq!(
            plan.pause(),
            ACTIVE,
            "reads that find nothing, within WARM of the marking"
        );
        for wait in [2, 4, 8, 16, 30, 30] {
            plan.committed(&[], at(10));
            assert_eq!(
                plan.pause(),
                Duration::from_secs(wait),
                "reads that find nothing, after it"
            );
        }
        plan.committed(&[(MAIN, table(9)), (DEV, t)], at(20));
        assert_eq!(plan.pause(), QUIET, "commits of tables not marked there");
        plan.committed(&[(MAIN, t)], at(30));
        assert_eq!(plan.pause(), ACTIVE, "a commit of a table marked");
        plan.committed(&[], at(35));
        assert_eq!(plan.pause(), ACTIVE, "warm after it");
        plan.committed(&[], at(40));
        assert_eq!(plan.pause(), Duration::from_secs(2), "and then not");
        plan.woken();
        assert_eq!(plan.pause(), ACTIVE, "marked through the service");
        plan.marked([], at(41));
        assert_eq!(plan.pause(), UNMARKED);
        assert!(!plan.any_marked());
    }

    #[test]
    fn rest6_lag_from_first_commit_not_taken() {
        let (t0, t) = (Instant::now(), table(1));
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut plan = Plan::default();
        plan.marked([(MAIN, t)], at(0));
        plan.done(t, true, at(0));
        assert_eq!(plan.lag(t, at(0)), Some(Duration::ZERO), "marked: due since then");

        plan.start(at(1));
        plan.committed(&[(MAIN, t)], at(2));
        plan.committed(&[(MAIN, t)], at(3));
        assert_eq!(
            plan.done(t, true, at(4)),
            Some(Duration::from_secs(4)),
            "from the marking"
        );
        assert_eq!(
            plan.lag(t, at(4)),
            Some(Duration::from_secs(2)),
            "again, since the first commit after the load began"
        );

        plan.start(at(5));
        assert_eq!(plan.done(t, false, at(6)), None, "a failure has none");
        assert_eq!(
            plan.lag(t, at(6)),
            Some(Duration::from_secs(4)),
            "and keeps waiting since then"
        );
        plan.start(at(60));
        assert_eq!(plan.done(t, true, at(61)), Some(Duration::from_secs(59)));
        assert_eq!(plan.lag(t, at(61)), None, "up to date");
    }
}
