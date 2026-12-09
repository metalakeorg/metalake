//! What metalake-errors-gen writes from transport.toml, concepts.toml and glossary.toml (`build.rs`, into
//! `$OUT_DIR`): one module per boundary, `concept` and `vocabulario`. The canon is `ejemplares/rust/`.

include!(concat!(env!("OUT_DIR"), "/generado.rs"));
