//! `SELECT pgcat.next_id()`: an id from pgcat, for the rows of sharded
//! tables. A sequence of each shard's gives the same numbers on every shard;
//! these are told apart by time, so a pool's shards share them, and by the
//! instance's `general.node_id`, so the instances of a deployment do.
//!
//! An id is the milliseconds since 2020 in 41 bits, then a sequence number
//! within the millisecond, then the node in 6 bits. An instance's later ids
//! are greater.
//!
//! - `pgcat.next_id()`, or `pgcat.next_id(64)`: 16 bits of sequence, 63 in
//!   all: a `bigint`.
//! - `pgcat.next_id(53)`: 6 bits of sequence, 53 in all: a whole number a
//!   JavaScript `Number` holds.

use once_cell::sync::Lazy;
use regex::bytes::Regex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{SystemTime, UNIX_EPOCH};

/// 2020-01-01 00:00 UTC, in milliseconds since 1970.
const EPOCH: u64 = 1_577_836_800_000;
const NODE_BITS: u32 = 6;
/// A `general.node_id` is below this.
pub const NODES: u64 = 1 << NODE_BITS;

pub static WIDE: Ids = Ids::new(16);
pub static JS_SAFE: Ids = Ids::new(6);

/// The ids of one layout.
#[derive(Debug)]
pub struct Ids {
    sequence_bits: u32,
    /// The last id's time and sequence number.
    last: AtomicU64,
}

impl Ids {
    const fn new(sequence_bits: u32) -> Ids {
        Ids {
            sequence_bits,
            last: AtomicU64::new(0),
        }
    }

    /// A new id of `node`.
    pub fn next(&self, node: u64) -> i64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        self.next_at(now.map_or(0, |now| now.as_millis() as u64), node)
    }

    /// The time `now`, in milliseconds since 1970, with the sequence number
    /// 0, or what follows the last id's: more ids in a millisecond than its
    /// sequence numbers take the next one's, and a clock set back gives no
    /// id again.
    fn next_at(&self, now: u64, node: u64) -> i64 {
        let now = now.saturating_sub(EPOCH) << self.sequence_bits;
        let next = |last: u64| now.max(last + 1);
        let last = self
            .last
            .fetch_update(Relaxed, Relaxed, |last| Some(next(last)));
        ((next(last.unwrap_or_default()) << NODE_BITS) | node) as i64
    }
}

/// The ids `query` asks for, if it is `SELECT pgcat.next_id()`.
pub fn asked(query: &[u8]) -> Option<&'static Ids> {
    static CALL: Lazy<Regex> = Lazy::new(|| {
        Regex::new(r"(?i)^\s*SELECT\s+pgcat\.next_id\(\s*(?:(53)|64)?\s*\)\s*;?\s*$").unwrap()
    });
    let js_safe = CALL.captures(query)?.get(1).is_some();
    Some(if js_safe { &JS_SAFE } else { &WIDE })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_the_time_a_sequence_number_and_the_node() {
        let ids = Ids::new(16);
        let id = ids.next_at(EPOCH + 5, 3);
        assert_eq!(id, (5 << 22) | 3);
        assert_eq!(ids.next_at(EPOCH + 5, 3), (5 << 22) | (1 << 6) | 3);
        assert_eq!(ids.next_at(EPOCH + 6, 3), (6 << 22) | 3);
        // The other layout, with its own sequence.
        assert_eq!(Ids::new(6).next_at(EPOCH + 5, 63), (5 << 12) | 63);
    }

    #[test]
    fn later_ids_are_greater_whatever_the_clock_says() {
        let ids = Ids::new(6);
        let mut last = ids.next_at(EPOCH + 10, 1);
        // A full millisecond, the same one again, and a clock set back.
        for now in [10; 200].into_iter().chain([9, 0, 11]) {
            let id = ids.next_at(EPOCH + now, 1);
            assert!(id > last, "{} after {}", id, last);
            last = id;
        }
    }

    #[test]
    fn threads_get_different_ids() {
        let threads: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| (0..2000).map(|_| WIDE.next(7)).collect::<Vec<_>>()))
            .collect();
        let mut ids: Vec<i64> = threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 16000);
        assert!(ids.iter().all(|id| *id > 0 && id & 63 == 7));
    }

    #[test]
    fn a_javascript_number_holds_the_53_bit_id() {
        // Until 2089, with the greatest node.
        let last_millisecond = EPOCH + (1 << 41) - 1;
        let id = Ids::new(6).next_at(last_millisecond, NODES - 1);
        assert!(id < 1 << 53, "{}", id);
        assert_eq!(id as f64 as i64, id);
        assert!(Ids::new(16).next_at(last_millisecond, NODES - 1) > 0);
        assert!(JS_SAFE.next(NODES - 1) < 1 << 53);
    }

    #[test]
    fn only_the_whole_statement_asks() {
        let wide = |query: &str| asked(query.as_bytes()).map(|ids| ids.sequence_bits);
        assert_eq!(wide("SELECT pgcat.next_id()"), Some(16));
        assert_eq!(wide("  select  PGCAT.NEXT_ID( ) ; "), Some(16));
        assert_eq!(wide("SELECT pgcat.next_id(64)"), Some(16));
        assert_eq!(wide("SELECT pgcat.next_id(53);"), Some(6));
        for query in [
            "SELECT pgcat.next_id(32)",
            "SELECT pgcat.next_id(), 1",
            "SELECT next_id()",
            "INSERT INTO t VALUES (pgcat.next_id())",
            "SELECT pgcat.next_id() FROM t",
        ] {
            assert_eq!(wide(query), None, "{}", query);
        }
    }
}
