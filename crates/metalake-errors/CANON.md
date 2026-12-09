# The canon of a generated condition block

`src/conditions.rs` is written by hand: thirteen exemplars that cover every shape the catalog has (28 shapes over 7
axes). The generator is finished when it reproduces this file byte for byte from `conditions.toml`. Any
improvement to a block is made here first, then in the generator.

Each rule names where it comes from.

| Rule | What every block does | Source |
|---|---|---|
| C1 | One `pub struct` per condition, `#[non_exhaustive]` (only its constructors build it; adding a parameter later is not a breaking change) | Rust API Guidelines C-STRUCT-PRIVATE, `#[non_exhaustive]` |
| C2 | Derives `Debug, Clone, PartialEq`; `Send + Sync + 'static`; implements `std::error::Error` and `Display` | Rust API Guidelines C-GOOD-ERR, C-COMMON-TRAITS |
| C3 | One `pub` field per parameter, in canonical order (subject, required, optional, `cause` last), typed by the vocabulary; optional ones are `Option<T>`; never a bare `String` | conditions.toml, vocabulary.toml |
| C4 | Parameters named like Rust keywords keep their contract name as raw identifiers (`r#type`, `r#ref`); `from` and `to` are not keywords and stay plain | one rule, no per-condition exceptions |
| C5 | `new` takes the required parameters as `impl Into<T>`, in canonical order; `#[must_use]`, `#[track_caller]` (records the site) | `snafu` context selectors; `#[track_caller]` |
| C6 | One `#[must_use]` setter per optional parameter, named like it, taking `impl Into<T>` | builder pattern, Rust API Guidelines C-BUILDER |
| C7 | Subconditions: a sub without parameters is a unit variant chosen by a setter (`.field_id()`); a sub with parameters is a struct in a module named after the condition, its required parameters are arguments and its optional ones are set in a typed closure (`…_with(.., \|s\| s.file(p))`) | no positional `Option` arguments |
| C8 | An internal condition (class `internal`) has no parameters of its own and its subcondition is required: it is built only through its subconditions' constructors | the catalog: internals are raised by their reason |
| C9 | A `cause` parameter is also the error's `source()`: the chain survives. A `cause` inside subconditions is reached through `caused_by()`, a `match` with one arm per subcondition that has it and one arm (no `_`) for the rest | `std::error::Error::source`, `thiserror` `#[source]` |
| C10 | The block holds its catalog row as `pub const SPEC`: name, class, area, SQLSTATE, kind, retry, HTTP, Spark alignment, message template already parsed, parameters, subconditions | Postgres `errcodes.txt` → `errcodes.h`; Spark `SparkThrowable` |
| C11 | `impl Condition`: `spec`, `sub`, `values` (the wire form, lossless: `ParamValue::encode`, in contract order), `caused_by` (not `cause`, which is the setter's name), `site`; rendering, serialization and decoding are generic code, written once | generate data, not logic |
| C12 | `decode` rebuilds the condition from its wire form (name, sub, parameters as text), without loss: `parse(encode(v)) == v` for every value a constructor accepts (an empty text, a list as a JSON array, a duration to the nanosecond); the message shows values as people read them (`render`): unknown subcondition, unknown parameter, missing required parameter or unparsable value are errors | the round trip from Postgres (`detail`) and from the API |
| C13 | `From<X> for Error`, boxed: the `Error` enum stays one pointer wide | Rust API Guidelines C-SIZE (keep `Result<T, Error>` small) |
| C14 | Documentation on every public item: the condition's name and message template on the type, SQLSTATE/kind/retry/HTTP and alignment, each field's contract name and type, both in backticks (`` `table`: `qualified_name` ``) | `#![deny(missing_docs)]`, clippy `doc_markdown` |

The file is formatted with MetaLake's `rustfmt.toml` (`max_width = 120`). The generator's snapshot test generates
from the exemplars' entries, formats with the same `rustfmt` and compares byte for byte with `src/conditions.rs`.

What the canon guarantees is checked by the crate's tests, not by reading:
`compile_fail` doctests (a missing required parameter, a wrong type, a struct literal do not compile), the
render vectors that the Python exporter writes with its own implementation of the render rule, and the round
trip `decode(to_raw(e)) == e` for every exemplar and subcondition.
