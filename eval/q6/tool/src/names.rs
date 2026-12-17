//! The names of a table's files and orphans: pure functions of the seed, the same in the Java client (Names.java).

use std::collections::BTreeSet;

use md5::{Digest, Md5};
use sha2::Sha256;

pub const PARTITIONS: u64 = 100;
pub const ORPHANS: u64 = 1000;

/// One table of the design: a system, a layout and a number of live files.
#[derive(Debug, Clone)]
pub struct Cell {
    pub system: String,
    pub layout: String,
    pub files: u64,
    pub seed: u64,
    /// `s3://bucket/q6/<layout>/<files>/<system>`, no trailing slash.
    pub root: String,
    /// The root's path within the bucket.
    pub root_path: String,
}

impl Cell {
    pub fn new(out: &str, system: &str, layout: &str, files: u64, seed: u64) -> Result<Self, String> {
        if !["M", "D", "I"].contains(&system) {
            return Err(format!("no system {system}: M, D or I"));
        }
        if !["flat", "partitioned"].contains(&layout) {
            return Err(format!("no layout {layout}: flat or partitioned"));
        }
        let root = format!("{}/{layout}/{files}/{}", out.trim_end_matches('/'), system.to_lowercase());
        let root_path = root
            .split_once("://")
            .and_then(|(_, rest)| rest.split_once('/'))
            .map(|(_, path)| path.to_string())
            .ok_or("--out is s3://bucket/prefix")?;
        Ok(Self { system: system.into(), layout: layout.into(), files, seed, root, root_path })
    }

    pub fn partitioned(&self) -> bool {
        self.layout == "partitioned"
    }

    /// Where the data files go under the root: Delta Lake's at the root, as its writers leave them; the others' in `data/`.
    pub fn data(&self) -> &'static str {
        if self.system == "D" { "" } else { "data/" }
    }

    fn path(&self, kind: &str, i: u64) -> String {
        let hash = format!("{:x}", Md5::digest(format!("{}/{kind}/{i}", self.seed)));
        match self.partitioned() {
            true => format!("{}p={}/{hash}.parquet", self.data(), i % PARTITIONS),
            false => format!("{}{hash}.parquet", self.data()),
        }
    }

    /// Live file `i`, relative to the root.
    pub fn live(&self, i: u64) -> String {
        self.path("live", i)
    }

    /// Orphan `i` of run `run`, relative to the root.
    pub fn orphan(&self, run: u64, i: u64) -> String {
        self.path(&format!("orphan/{run}"), i)
    }

    /// Whether a path relative to the root is a data file's, not one of a table's metadata.
    pub fn is_data(&self, relative: &str) -> bool {
        let Some(name) = relative.strip_prefix(self.data()) else { return false };
        let name = match (self.partitioned(), name.split_once('/')) {
            (true, Some((dir, name))) if dir.starts_with("p=") => name,
            (false, None) => name,
            _ => return false,
        };
        name.strip_suffix(".parquet").is_some_and(|h| h.len() == 32 && h.bytes().all(|b| b.is_ascii_hexdigit()))
    }
}

/// The identity of a set of names: the SHA-256 of them in order, one per line.
pub fn checksum<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    let sorted: BTreeSet<&str> = names.into_iter().collect();
    let mut h = Sha256::new();
    for name in sorted {
        h.update(name.as_bytes());
        h.update(b"\n");
    }
    format!("{:x}", h.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_by_layout() {
        let flat = Cell::new("s3://b/q6/", "M", "flat", 1000, 20261217).unwrap();
        assert_eq!((flat.root.as_str(), flat.root_path.as_str()), ("s3://b/q6/flat/1000/m", "q6/flat/1000/m"));
        assert!(flat.live(7).starts_with("data/") && flat.live(7) != flat.live(8));
        let delta = Cell::new("s3://b/q6", "D", "partitioned", 1000, 20261217).unwrap();
        assert!(delta.orphan(3, 107).starts_with("p=7/") && delta.orphan(3, 107) != delta.orphan(4, 107));
        assert!(delta.is_data(&delta.live(5)) && flat.is_data(&flat.orphan(0, 1)));
        assert!(!delta.is_data("_delta_log/00000000000000000000.json") && !flat.is_data("metadata/v1.metadata.json"));
    }

    #[test]
    fn names_match_java() {
        // Names.java checks the same two.
        let cell = Cell::new("s3://b/q6", "I", "partitioned", 1000, 1).unwrap();
        assert_eq!(cell.live(205), "data/p=5/ff24da1595fbe98cf9fe2d4bda792567.parquet");
        assert_eq!(cell.orphan(2, 0), "data/p=0/a465f70d19537ae10a80082e2d574fb4.parquet");
    }

    #[test]
    fn checksum_ignores_order() {
        assert_eq!(checksum(["b", "a"]), checksum(["a", "b"]));
        assert_ne!(checksum(["a"]), checksum(["a", "b"]));
    }
}
