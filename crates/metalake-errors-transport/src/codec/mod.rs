//! The generic codecs, written by hand: one per form of boundary (CT1). Each reads what is generated for its
//! boundary in [`crate::generado`] and the capsule through the `Condition` trait.

pub mod arroyo;
pub mod cli;
#[cfg(feature = "datafusion")]
pub mod datafusion;
pub mod entrada;
pub mod iceberg_rest;
#[cfg(feature = "parquet")]
pub mod parquet;
pub mod postgres;
pub mod predicado;
pub mod problem;
pub mod proceso;
#[cfg(feature = "python")]
pub mod python;
pub mod servicio;
pub mod spark;

/// Why a codec could not decode what a boundary brought (CT10: no panic, no guess; what came stays).
#[derive(Debug, Clone, PartialEq)]
pub enum Undecoded {
    /// A part is missing or has the wrong shape.
    Malformed(String),
}
