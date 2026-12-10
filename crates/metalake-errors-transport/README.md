# metalake-errors-transport

How a condition of `metalake-errors` crosses each boundary of MetaLake without losing its type: the capsule
(`Report`: one condition, its frames, the report below it, an instance) and one codec per form of boundary. It is
the third piece of error handling: `metalake-errors` says what a condition is, `metalake-errors-gen` writes it, and
this crate carries it.

## The pieces

| Piece | What it is | Written |
|---|---|---|
| `transport.toml` | the contract: standards and their slots, the capsule's parts, each boundary with its codecs, its `match` rows (inbound), its `project` rows (outbound), its marks, its gaps and its vectors | by hand |
| `glossary.toml` | the words of the contract: every key is one (K12); enumerations travel as their values | by hand |
| `esquema.toml` | the contract's schema, as a document; the validator's constants are kept equal to it by a test | by hand |
| `src/report.rs`, `src/codec/` | the capsule and the codecs: generic logic that reads the generated tables | by hand, once (CT1) |
| `src/generado.rs` | the tables, which `build.rs` writes into `$OUT_DIR` with `metalake-errors-gen transport` | generated |
| `generated/` | `conditions.ts`, `raise.sql` for every condition of the catalog; `_conditions.py` is written into `metalake-py`'s package (`python/metalake/`), whose exceptions it is | generated, committed, checked by `transport --check` |
| `vectores.json` | the contract's vectors, which each language's runner puts through its codec | generated |
| `ejemplares/` | the canon: the generated files written by hand for a few conditions and boundaries; the generator must reproduce them byte for byte | by hand |
| `sondas-esperadas.json` | what each of the legacy channel's probes must give once the migration is done: the migration's acceptance | by hand |

`generated/` is not wired into the console or `sql/v0` yet: doing so changes what MetaLake does, and belongs to the
migration. `metalake-py` raises the exceptions of `_conditions.py`, through the python codec.

## Checks

- `cargo test -p metalake-errors-gen`: the contract's rules (K1–K15) and their mutations; each emitter against its
  exemplar, byte for byte; the command line.
- `cargo test -p metalake-errors-transport [--features python]`: the core, each boundary's codec, the tables against
  the contract's rows, the vectors, the legacy probes at the transport.
- `python ejemplares/python/test_errors.py`, `test_vectors.py`; `node ejemplares/ts/test.ts`.
- `python ejemplares/sql/probar.py`, `probar_vectores.py generated/raise.sql`, `probar_todas.py generated/raise.sql
  render.sql ../metalake-errors/conditions.toml` (a disposable Postgres 17 in Docker).
- `metalake-errors-gen transport --check …`: the committed outputs are what the contract gives.
