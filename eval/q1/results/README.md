# Q1's sessions on AWS

One directory per session, `<UTC start>-<commit>`, as `aws-run.sh` fetched it from the results bucket, where every
file is kept as written. In these copies the AWS account number is replaced by `<account>`; the raw log (`q1.jsonl`)
and the analysis (`results/`) never held it. The harness image (`image/q1-harness.tar.gz`) stays in the bucket only;
its SHA-256 is in `image/`.

| Session | Outcome |
|---|---|
| `20261203T130310Z-dc056675` | Stopped at its first check: the image's Id differs across Docker hosts. Fixed: the archive's SHA-256 is checked instead |
| `20261203T131945Z-ab6cf81a` | The apply lost its credentials (15-minute exports). State recovered by hand. Fixed: Terraform renews the login session itself |
| `20261203T133426Z-b810c8ad` | Stopped at the seeding check across levels, before any measured run: footers 5.04 % apart. Deviation 1 |
| `20261203T135022Z-e3e65e96` | **The measured session**: 36 measured runs, all valid; H1, H2 and H3 pass |
