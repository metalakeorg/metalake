# Q4's sessions on AWS

Q4 is Q1 at 1,000 files and up to 1 TB (`../preregistration.toml`, `[replication]`). One directory per session,
`<UTC start>-<commit>`, as `aws-run.sh` fetched it from the results bucket, where every file is kept as written. In
these copies the AWS account number is replaced by `<account>`; the raw log (`q4.jsonl`) and the analysis
(`results/`) never held it. The harness image (`image/q4-harness.tar.gz`) stays in the bucket only; its SHA-256 is
in `image/`.

| Session | Outcome |
|---|---|
| `20261209T102842Z-0e13abed` | Incomplete. Generation and the load phase passed at every level; the runner was killed (status 137, no traceback) at 16:38 UTC, 5 h 12 min in, after the 8 warm-ups and 20 of the 48 measured runs, all valid. No analysis. |
| `20261209T175618Z-8572e62c` | Incomplete. Resumed the first session's log; generation and the load phase passed again, 8 warm-ups and 16 more measured runs, all valid: 36 of 48. The engine host powered off, and so terminated, at 00:05 UTC, 6 h after it booted: the testbed's lifetime limit, which also stopped the first session (deviation 1). |
| `20261210T091009Z-5756a6c0` | Complete. Resumed the second session's log on a host that lives 12 h; generation and the load phase passed again, 8 warm-ups and the last 12 measured runs, all valid: 48 of 48, no restart. The runner ended at 15:39 UTC, 5 h 47 min after the host booted. The analysis (`results/`) passes H1, H2 and H3. |
