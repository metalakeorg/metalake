# Q2's sessions on AWS

One directory per session, `<UTC start>-<commit>`, as `aws-run.sh` fetched it from the results bucket, where every
file is kept as written. In these copies the AWS account number is replaced by `<account>`; the raw log (`q2.jsonl`)
and the analysis (`results/`) never held it. The harness image (`image/q2-harness.tar.gz`) stays in the bucket only;
its SHA-256 is in `image/`.

| Session | Outcome |
|---|---|
| `20261207T105431Z-ce75f795` | **The measured session**: metalake 0.10.1, sizes 10^3 to 10^7, both formats checked file by file against the design at every size; 120 measured runs, all valid; H1, H2 and H3 pass |

`driver.log` was not copied back to the bucket at the end of the session (the upload was refused); it is kept here.
