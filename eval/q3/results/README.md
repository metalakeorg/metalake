# Q3's sessions on AWS

One directory per session, `<UTC start>-<commit>`, as `aws-run.sh` fetched it from the results bucket, where every
file is kept as written. In these copies the AWS account number is replaced by `<account>`; the runner's log
(`q3.jsonl`), the sweeps' steps (`steps/`) and the analysis (`results/`) never held it. The harness image
(`image/q3-harness.tar.gz`) stays in the bucket only; its SHA-256 is in `image/`. `rds-cpu.jsonl` is the catalog
host's CPU, one line per second, from RDS Enhanced Monitoring.

| Session | Outcome |
|---|---|
| `20261208T075108Z-87f0fb28` | **The measured session**: metalake 0.10.2, harness `d057a5e`; nine sweeps, all counted at their first attempt; H1, H2 and H3 pass, H4 and H5 fail |

The session's own analysis ran without the server's CPU. The driver's run of it with `rds-cpu.jsonl` failed (Docker
was not running on the driving machine), so it was run again there, with the same `analyze.py` and the
pre-registration's pinned numpy and matplotlib: `results/` holds that analysis.
