//! The census of shapes, and the gate: a condition is generated only if every feature of its shape is one the
//! exemplars cover. A shape no exemplar covers stops the build; it needs an exemplar first.

use std::collections::BTreeSet;

use crate::model::{Class, Cond};

/// The features the exemplars (`ejemplares/conditions.rs`) cover. A test checks that this list is exactly the
/// features of the exemplars' entries, so it cannot drift from the canon.
pub const SUPPORTED: &[&str] = &[
    "boundary",
    "cause:optional",
    "cause:required",
    "condition",
    "condition-sub:params-optional",
    "condition-sub:unit",
    "internal",
    "internal-sub:params-optional",
    "internal-sub:params-required",
    "internal-sub:params-required+optional",
    "internal-sub:unit",
    "internal-sub-param:cause",
    "internal-sub-param:keyword",
    "internal-sub-param:list",
    "keyword",
    "list:optional",
    "list:required",
    "no-params",
    "param:optional",
    "param:required",
    "subs:none",
];

/// The features of a condition's shape: what the emitter has to do for it.
#[must_use]
pub fn features(c: &Cond) -> BTreeSet<&'static str> {
    let mut f = BTreeSet::new();
    f.insert(match c.class {
        Class::Condition => "condition",
        Class::Internal => "internal",
        Class::Boundary => "boundary",
    });
    if c.params.is_empty() && c.class != Class::Internal {
        f.insert("no-params");
    }
    let all = c.params.iter().chain(c.subs.iter().flat_map(|s| &s.params));
    for p in &c.params {
        f.insert(if p.optional { "param:optional" } else { "param:required" });
    }
    for p in all {
        if p.ty.is_cause() {
            f.insert(if p.optional { "cause:optional" } else { "cause:required" });
        }
        if p.ty.is_list() {
            f.insert(if p.optional { "list:optional" } else { "list:required" });
        }
        if p.ident.starts_with("r#") {
            f.insert("keyword");
        }
    }
    if c.subs.is_empty() {
        f.insert("subs:none");
    }
    let prefix = if c.class == Class::Internal {
        "internal-sub"
    } else {
        "condition-sub"
    };
    for s in &c.subs {
        let req = s.required().next().is_some();
        let opt = s.optional().next().is_some();
        f.insert(match (req, opt) {
            (false, false) => {
                if prefix == "internal-sub" {
                    "internal-sub:unit"
                } else {
                    "condition-sub:unit"
                }
            }
            (true, false) => {
                if prefix == "internal-sub" {
                    "internal-sub:params-required"
                } else {
                    "condition-sub:params-required"
                }
            }
            (false, true) => {
                if prefix == "internal-sub" {
                    "internal-sub:params-optional"
                } else {
                    "condition-sub:params-optional"
                }
            }
            (true, true) => {
                if prefix == "internal-sub" {
                    "internal-sub:params-required+optional"
                } else {
                    "condition-sub:params-required+optional"
                }
            }
        });
        let internal = c.class == Class::Internal;
        for p in &s.params {
            if p.ty.is_cause() {
                f.insert(if internal {
                    "internal-sub-param:cause"
                } else {
                    "condition-sub-param:cause"
                });
            }
            if p.ty.is_list() {
                f.insert(if internal {
                    "internal-sub-param:list"
                } else {
                    "condition-sub-param:list"
                });
            }
            if p.ident.starts_with("r#") {
                f.insert(if internal {
                    "internal-sub-param:keyword"
                } else {
                    "condition-sub-param:keyword"
                });
            }
        }
    }
    f
}

/// The features of a condition the exemplars do not cover.
#[must_use]
pub fn uncovered(c: &Cond) -> Vec<&'static str> {
    features(c).into_iter().filter(|f| !SUPPORTED.contains(f)).collect()
}
