//! The canonical exemplars of MetaLake's transport of conditions (`CANON.md`).
//!
//! - [`report`]: the core, written by hand: the capsule, its frames, its instance, and the downcast that finds it in
//!   any tunnel.
//! - [`generado`]: what `metalake-errors-gen` will emit for each form of boundary, written here by hand as the target
//!   it has to reproduce byte for byte (CT12 header on each file).
//! - [`codec`]: the generic codec of each form, written by hand, that reads what is generated (CT1).

pub mod codec;
pub mod generado;
pub mod report;
pub mod warning;
