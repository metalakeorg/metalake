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

#[derive(Debug, Clone, PartialEq)]
pub enum Undecoded {
    Malformed(String),
}
