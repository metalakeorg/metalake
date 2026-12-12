//! MetaLake error conditions.
//!
//! Every error MetaLake raises is one condition of the catalog (`conditions.toml`): a stable name, a SQLSTATE,
//! a kind, a retry policy, an HTTP status, a message template and typed parameters. Each condition is a type
//! with a constructor that takes its required parameters, so an error cannot be built without them:
//!
//! ```
//! use metalake_errors::{ColumnNotFound, Condition, Error};
//!
//! let e: Error = ColumnNotFound::new("amount").table("test.default.orders").usage("filter").into();
//! assert_eq!(e.name(), "COLUMN_NOT_FOUND");
//! assert_eq!(e.sqlstate(), "42703");
//! assert_eq!(e.to_string(), "column amount not found: table test.default.orders, usage filter");
//! ```
//!
//! A required parameter cannot be left out:
//!
//! ```compile_fail,E0061
//! let e = metalake_errors::TableNotFound::new();
//! ```
//!
//! nor given with the wrong type (a sequence is not a table name):
//!
//! ```compile_fail,E0277
//! let e = metalake_errors::ColumnNotFound::new("amount").table(metalake_errors::CommitSeq::from(42));
//! ```
//!
//! nor skipped by writing the struct by hand:
//!
//! ```compile_fail,E0639
//! let e = metalake_errors::MissingStatement { sub: None };
//! ```
//!
//! nor, for an internal condition, raised without its reason:
//!
//! ```compile_fail,E0599
//! let e = metalake_errors::InternalErrorCommit::new();
//! ```

mod condition;
mod conditions;
mod error;
mod render;
mod spec;
mod types;

pub use condition::{Condition, Site};
pub use conditions::*;
pub use error::{DecodeError, Error, Raw};
pub use spec::{Class, Kind, ParamSpec, Retry, Seg, Spec, SubSpec};
pub use types::{
    Cause, CommitSeq, Identifier, ParamValue, ParseError, Point, QualifiedName, RefName, Sql, StoragePath, Timestamp,
    TypeName, Url, Value, Version,
};
