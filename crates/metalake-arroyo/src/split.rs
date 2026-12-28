pub fn reads(file_id: i64, index: usize, parallelism: usize) -> bool {
    assert!(index < parallelism, "subtask {index} of {parallelism}");
    mix(file_id as u64) % parallelism as u64 == index as u64
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subtask(file_id: i64, parallelism: usize) -> usize {
        let readers: Vec<usize> = (0..parallelism).filter(|i| reads(file_id, *i, parallelism)).collect();
        assert_eq!(readers.len(), 1, "file {file_id} of {parallelism}: {readers:?}");
        readers[0]
    }

    #[test]
    fn reads_one_subtask_per_file() {
        for parallelism in 1..=16 {
            for file_id in (-50..2_000).chain([i64::MIN, i64::MAX]) {
                subtask(file_id, parallelism);
            }
        }
    }

    #[test]
    fn reads_strided_ids_balanced() {
        for (stride, parallelism) in [(2, 2), (2, 4), (7, 7), (16, 8), (3, 5)] {
            let mut counts = vec![0usize; parallelism];
            for k in 0..10_000 {
                counts[subtask(1 + stride * k, parallelism)] += 1;
            }
            let even = 10_000 / parallelism;
            for c in &counts {
                assert!(
                    c.abs_diff(even) * 4 <= even,
                    "stride {stride} over {parallelism}: {counts:?}"
                );
            }
        }
    }

    #[test]
    fn reads_assignment_preserved() {
        for (file_id, parallelism, index) in [
            (1, 4, 1),
            (2, 4, 2),
            (3, 4, 0),
            (42, 7, 3),
            (1_000_003, 16, 3),
            (-5, 3, 0),
        ] {
            assert_eq!(subtask(file_id, parallelism), index, "file {file_id} of {parallelism}");
        }
    }
}
