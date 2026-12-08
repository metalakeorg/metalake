//! The conditions of the catalog, one block each, generated from `conditions.toml` by `metalake-errors-gen` in
//! `build.rs`. The generator's target is `ejemplares/conditions.rs`, written by hand; the rules each block
//! follows are in `CANON.md`.

#![allow(clippy::too_many_lines)]

use std::error::Error as StdError;
use std::fmt;
#[allow(unused_imports)]
use std::time::Duration;

use crate::condition::{Condition, Site};
use crate::error::{DecodeError, Params, Raw, sub_of};
#[allow(unused_imports)]
use crate::spec::Seg::{Lit, Mark, Opt};
use crate::spec::{Class, Kind, ParamSpec, Retry, Spec, SubSpec};
#[allow(unused_imports)]
use crate::types::{
    Cause, CommitSeq, Identifier, ParamValue, Point, QualifiedName, RefName, Sql, StoragePath, Timestamp, TypeName,
    Url, Value, Version,
};

include!(concat!(env!("OUT_DIR"), "/conditions.rs"));
