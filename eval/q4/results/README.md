# Q4's sessions on AWS

Q4 is Q1 at 1,000 files and up to 1 TB (`../preregistration.toml`, `[replication]`). One directory per session,
`<UTC start>-<commit>`, as `aws-run.sh` fetched it from the results bucket, where every file is kept as written. In
these copies the AWS account number is replaced by `<account>`; the raw log (`q4.jsonl`) and the analysis
(`results/`) never held it. The harness image (`image/q4-harness.tar.gz`) stays in the bucket only; its SHA-256 is
in `image/`.

| Session | Outcome |
|---|---|
| `20261209T102842Z-0e13abed` | Incomplete. Generation and seeding passed at every level; the runner was killed (status 137, no traceback) at 16:38 UTC, 5 h 12 min in, after the 8 warm-ups and 20 of the 48 measured runs, all valid. No analysis. |
