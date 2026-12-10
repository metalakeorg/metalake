//! Emission: the model → the Rust of every condition, one block per condition, each block the same shape as its
//! exemplar in `ejemplares/conditions.rs`. Text in, `rustfmt` decides the layout; what this module fixes is the
//! content, the order of items, the comments and the blank lines.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::model::{Catalog, Class, Cond, Param, Sub};
use crate::template::Seg;

const HEADER_WIDTH: usize = 112;

/// The first line of the generated file.
pub const HEADER: &str = "// Generated from conditions.toml by metalake-errors-gen: do not edit. The canon is ejemplares/conditions.rs and CANON.md.";

fn section(title: &str) -> String {
    let head = format!("// ── {title} ");
    let pad = HEADER_WIDTH.saturating_sub(head.chars().count());
    format!("{head}{}", "─".repeat(pad))
}

fn lit(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn segs(s: &[Seg]) -> String {
    let parts: Vec<String> = s
        .iter()
        .map(|g| match g {
            Seg::Lit(t) => format!("Lit({})", lit(t)),
            Seg::Mark(i) => format!("Mark({i})"),
            Seg::Opt(inner) => format!("Opt({})", segs(inner)),
        })
        .collect();
    format!("&[{}]", parts.join(", "))
}

fn param_specs(ps: &[Param]) -> String {
    let parts: Vec<String> = ps
        .iter()
        .map(|p| {
            format!(
                "ParamSpec {{ name: {}, ty: {}, optional: {} }}",
                lit(&p.name),
                lit(&p.ty.name),
                p.optional
            )
        })
        .collect();
    format!("&[{}]", parts.join(", "))
}

fn field_ty(p: &Param) -> String {
    if p.optional {
        format!("Option<{}>", p.ty.rust)
    } else {
        p.ty.rust.clone()
    }
}

fn field_doc(p: &Param) -> String {
    format!(
        "/// `{}`: `{}`{}.",
        p.name,
        p.ty.name,
        if p.optional { " (optional)" } else { "" }
    )
}

fn arg(p: &Param) -> String {
    if p.ty.is_list() {
        format!("{}: impl IntoIterator<Item = impl Into<String>>", p.ident)
    } else {
        format!("{}: impl Into<{}>", p.ident, p.ty.rust)
    }
}

fn conv(p: &Param) -> String {
    if p.ty.is_list() {
        format!("{}.into_iter().map(Into::into).collect()", p.ident)
    } else {
        format!("{}.into()", p.ident)
    }
}

fn value(p: &Param, owner: &str) -> String {
    if p.optional {
        format!("{owner}{}.as_ref().map(ParamValue::encode)", p.ident)
    } else {
        format!("Some({owner}{}.encode())", p.ident)
    }
}

fn take(p: &Param) -> String {
    format!(
        "{}: p.{}({})?",
        p.ident,
        if p.optional { "take" } else { "need" },
        lit(&p.name)
    )
}

fn setter(out: &mut String, p: &Param, indent: &str) {
    let doc = if p.ty.is_cause() {
        format!("Sets `{}`, which is also the error's `source()`.", p.name)
    } else {
        format!("Sets `{}`.", p.name)
    };
    let _ = writeln!(out, "\n{indent}/// {doc}\n{indent}#[must_use]");
    let _ = writeln!(out, "{indent}pub fn {}(mut self, {}) -> Self {{", p.ident, arg(p));
    let _ = writeln!(
        out,
        "{indent}    self.{} = Some({});\n{indent}    self\n{indent}}}",
        p.ident,
        conv(p)
    );
}

fn metadata(c: &Cond) -> String {
    let kind = c.kind.to_ascii_lowercase();
    let retry = match c.retry.as_str() {
        "Never" => "never retried",
        "Transaction" => "retry the transaction",
        _ => "retry the call",
    };
    let place = match c.class {
        Class::Condition => format!("area `{}`", c.area),
        Class::Boundary => format!("boundary `{}`", c.area),
        Class::Internal => "internal: raised only through its subconditions".to_owned(),
    };
    let aligned = c
        .aligned
        .as_ref()
        .map(|a| format!(" · aligned with `{a}`"))
        .unwrap_or_default();
    let rules = if c.rules.is_empty() {
        String::new()
    } else {
        format!(
            " · rules {}",
            c.rules.iter().map(|r| format!("`{r}`")).collect::<Vec<_>>().join(", ")
        )
    };
    format!(
        "/// SQLSTATE `{}` · {kind} · {retry} · HTTP {} · {place}{aligned}{rules}.",
        c.sqlstate, c.http
    )
}

fn sub_struct_path(c: &Cond, s: &Sub) -> String {
    format!("{}::{}", c.snake, s.camel)
}

fn sub_value(c: &Cond, s: &Sub) -> String {
    format!("{}Sub::{}", c.camel, s.camel)
}

fn spec(c: &Cond) -> String {
    let subs: Vec<String> = c
        .subs
        .iter()
        .map(|s| {
            format!(
                "SubSpec {{ name: {}, message: {}, params: {} }}",
                lit(&s.name),
                segs(&s.segs),
                param_specs(&s.params)
            )
        })
        .collect();
    let class = match c.class {
        Class::Condition => "Condition",
        Class::Internal => "Internal",
        Class::Boundary => "Boundary",
    };
    let aligned = c
        .aligned
        .as_ref()
        .map_or_else(|| "None".to_owned(), |a| format!("Some({})", lit(a)));
    format!(
        "    /// The catalog row of `{name}`.\n    pub const SPEC: &'static Spec = &Spec {{\n        name: {nl},\n        class: Class::{class},\n        area: {area},\n        sqlstate: {sql},\n        kind: Kind::{kind},\n        retry: Retry::{retry},\n        http: {http},\n        aligned: {aligned},\n        rules: &[{rules}],\n        message: {msg},\n        params: {params},\n        subs: &[{subs}],\n    }};\n",
        name = c.name,
        nl = lit(&c.name),
        area = lit(&c.area),
        sql = lit(&c.sqlstate),
        kind = c.kind,
        retry = c.retry,
        http = c.http,
        msg = segs(&c.segs),
        rules = c.rules.iter().map(|r| lit(r)).collect::<Vec<_>>().join(", "),
        params = param_specs(&c.params),
        subs = subs.join(", "),
    )
}

fn sub_types_import(c: &Cond) -> Option<String> {
    let mut imports: BTreeSet<String> = BTreeSet::new();
    for s in c.subs.iter().filter(|s| s.has_params()) {
        for p in &s.params {
            if let Some(i) = p.ty.import() {
                imports.insert(i);
            }
        }
    }
    let crate_types: Vec<String> = imports
        .iter()
        .filter_map(|i| i.strip_prefix("crate::types::").map(str::to_owned))
        .collect();
    let mut lines = Vec::new();
    if imports.contains("std::time::Duration") {
        lines.push("    use std::time::Duration;".to_owned());
    }
    match crate_types.len() {
        0 => {}
        1 => lines.push(format!("    use crate::types::{};", crate_types[0])),
        _ => lines.push(format!("    use crate::types::{{{}}};", crate_types.join(", "))),
    }
    if lines.is_empty() { None } else { Some(lines.join("\n")) }
}

fn block(c: &Cond) -> String {
    let mut o = String::new();
    types(&mut o, c);
    inherent(&mut o, c);
    traits(&mut o, c);
    o
}

/// The struct, the enum of subconditions, the module of those with parameters, and `Sub::spec`.
fn types(o: &mut String, c: &Cond) {
    let cm = &c.camel;
    let internal = c.class == Class::Internal;
    let has_subs = !c.subs.is_empty();

    // The struct.
    let _ = writeln!(o, "{}\n", section(&c.name));
    let _ = writeln!(o, "/// `{}`: `{}`\n///\n{}", c.name, c.message, metadata(c));
    let _ = writeln!(
        o,
        "#[derive(Debug, Clone, PartialEq)]\n#[non_exhaustive]\npub struct {cm} {{"
    );
    for p in &c.params {
        let _ = writeln!(o, "    {}\n    pub {}: {},", field_doc(p), p.ident, field_ty(p));
    }
    if internal {
        let _ = writeln!(
            o,
            "    /// The subcondition: the broken invariant.\n    pub sub: {cm}Sub,"
        );
    } else if has_subs {
        let _ = writeln!(o, "    /// The subcondition, if any.\n    pub sub: Option<{cm}Sub>,");
    }
    let _ = writeln!(o, "    site: Site,\n}}");

    if has_subs {
        // The subconditions.
        let _ = writeln!(
            o,
            "\n/// The subconditions of [`{cm}`].\n#[derive(Debug, Clone, PartialEq)]\n#[non_exhaustive]"
        );
        let _ = writeln!(o, "pub enum {cm}Sub {{");
        for s in &c.subs {
            let data = if s.has_params() {
                format!("({})", sub_struct_path(c, s))
            } else {
                String::new()
            };
            let _ = writeln!(o, "    /// `{}.{}`\n    {}{data},", c.name, s.name, s.camel);
        }
        let _ = writeln!(o, "}}");

        if c.subs.iter().any(Sub::has_params) {
            let _ = writeln!(
                o,
                "\n/// The subconditions of [`{cm}`] that have parameters of their own.\npub mod {} {{",
                c.snake
            );
            if let Some(imports) = sub_types_import(c) {
                let _ = writeln!(o, "{imports}");
            }
            for s in c.subs.iter().filter(|s| s.has_params()) {
                let _ = writeln!(o, "\n    /// `{}.{}`: `{}`", c.name, s.name, s.message);
                let _ = writeln!(
                    o,
                    "    #[derive(Debug, Clone, PartialEq)]\n    #[non_exhaustive]\n    pub struct {} {{",
                    s.camel
                );
                for p in &s.params {
                    let _ = writeln!(o, "        {}\n        pub {}: {},", field_doc(p), p.ident, field_ty(p));
                }
                let _ = writeln!(o, "    }}");
                if s.optional().next().is_some() {
                    let _ = writeln!(o, "\n    impl {} {{", s.camel);
                    let mut first = true;
                    for p in s.optional() {
                        let mut buf = String::new();
                        setter(&mut buf, p, "        ");
                        o.push_str(if first {
                            buf.strip_prefix('\n').unwrap_or(&buf)
                        } else {
                            &buf
                        });
                        first = false;
                    }
                    let _ = writeln!(o, "    }}");
                }
            }
            let _ = writeln!(o, "}}");
        }

        let _ = writeln!(
            o,
            "\nimpl {cm}Sub {{\n    fn spec(&self) -> &'static SubSpec {{\n        match self {{"
        );
        for (i, s) in c.subs.iter().enumerate() {
            let data = if s.has_params() { "(_)" } else { "" };
            let _ = writeln!(o, "            Self::{}{data} => &{cm}::SPEC.subs[{i}],", s.camel);
        }
        let _ = writeln!(o, "        }}\n    }}\n}}");
    }
}

/// The inherent impl: catalog row, constructors, setters, subcondition selectors, decode.
fn inherent(o: &mut String, c: &Cond) {
    let cm = &c.camel;
    let internal = c.class == Class::Internal;
    let has_subs = !c.subs.is_empty();
    let _ = writeln!(o, "\nimpl {cm} {{");
    o.push_str(&spec(c));
    if internal {
        let _ = writeln!(
            o,
            "\n    #[track_caller]\n    fn of(sub: {cm}Sub) -> Self {{\n        Self {{ sub, site: Site::here() }}\n    }}"
        );
        for s in &c.subs {
            internal_constructors(o, c, s);
        }
    } else {
        let req: Vec<&Param> = c.required().collect();
        let doc = if req.is_empty() {
            format!("Builds `{}`, which has no required parameters.", c.name)
        } else {
            format!("Builds `{}` with its required parameters.", c.name)
        };
        let _ = writeln!(o, "\n    /// {doc}\n    #[must_use]\n    #[track_caller]");
        if req.is_empty() {
            let _ = writeln!(o, "    #[allow(clippy::new_without_default)]");
        }
        let args: Vec<String> = req.iter().map(|p| arg(p)).collect();
        let mut inits: Vec<String> = c
            .params
            .iter()
            .map(|p| {
                if p.optional {
                    format!("{}: None", p.ident)
                } else {
                    format!("{}: {}", p.ident, conv(p))
                }
            })
            .collect();
        if has_subs {
            inits.push("sub: None".to_owned());
        }
        inits.push("site: Site::here()".to_owned());
        let _ = writeln!(
            o,
            "    pub fn new({}) -> Self {{\n        Self {{ {} }}\n    }}",
            args.join(", "),
            inits.join(", ")
        );
        for p in c.optional() {
            setter(o, p, "    ");
        }
        for s in &c.subs {
            condition_selectors(o, c, s);
        }
    }
    decode(o, c);
    let _ = writeln!(o, "}}");
}

/// `Condition`, `Display`, `std::error::Error` and `From<_> for Error`.
fn traits(o: &mut String, c: &Cond) {
    let cm = &c.camel;
    let internal = c.class == Class::Internal;
    let has_subs = !c.subs.is_empty();
    let _ = writeln!(
        o,
        "\nimpl Condition for {cm} {{\n    fn spec(&self) -> &'static Spec {{\n        Self::SPEC\n    }}"
    );
    let sub = if internal {
        "Some(self.sub.spec())".to_owned()
    } else if has_subs {
        format!("self.sub.as_ref().map({cm}Sub::spec)")
    } else {
        "None".to_owned()
    };
    let _ = writeln!(
        o,
        "    fn sub(&self) -> Option<&'static SubSpec> {{\n        {sub}\n    }}"
    );
    let _ = writeln!(o, "    fn values(&self) -> Vec<Option<String>> {{");
    values(o, c);
    let _ = writeln!(o, "    }}");
    let sub_causes: Vec<&Sub> = c
        .subs
        .iter()
        .filter(|s| s.params.iter().any(|p| p.ty.is_cause()))
        .collect();
    if c.cause().is_none() && !sub_causes.is_empty() {
        let _ = writeln!(
            o,
            "    fn caused_by(&self) -> Option<&Cause> {{
        match &self.sub {{"
        );
        for s in &sub_causes {
            let p = s.params.iter().find(|p| p.ty.is_cause()).expect("filtered");
            let get = if p.optional {
                "s.cause.as_ref()"
            } else {
                "Some(&s.cause)"
            };
            let _ = writeln!(o, "            {cm}Sub::{}(s) => {get},", s.camel);
        }
        let rest: Vec<String> = c
            .subs
            .iter()
            .filter(|s| !sub_causes.iter().any(|t| t.name == s.name))
            .map(|s| format!("{cm}Sub::{}{}", s.camel, if s.has_params() { "(_)" } else { "" }))
            .collect();
        if !rest.is_empty() {
            let _ = writeln!(o, "            {} => None,", rest.join(" | "));
        }
        let _ = writeln!(
            o,
            "        }}
    }}"
        );
    }
    if let Some(cause) = c.cause() {
        let get = if cause.optional {
            "self.cause.as_ref()".to_owned()
        } else {
            "Some(&self.cause)".to_owned()
        };
        let _ = writeln!(o, "    fn caused_by(&self) -> Option<&Cause> {{\n        {get}\n    }}");
    }
    let _ = writeln!(o, "    fn site(&self) -> Site {{\n        self.site\n    }}\n}}");
    let _ = writeln!(
        o,
        "\nimpl fmt::Display for {cm} {{\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {{\n        f.write_str(&self.message())\n    }}\n}}"
    );
    match c.cause() {
        None if !sub_causes.is_empty() => {
            let _ = writeln!(
                o,
                "\nimpl StdError for {cm} {{\n    fn source(&self) -> Option<&(dyn StdError + 'static)> {{\n        self.caused_by()?.error().map(|e| e as &(dyn StdError + 'static))\n    }}\n}}"
            );
        }
        None => {
            let _ = writeln!(o, "\nimpl StdError for {cm} {{}}");
        }
        Some(cause) => {
            let get = if cause.optional {
                "self.cause.as_ref()?.error()"
            } else {
                "self.cause.error()"
            };
            let _ = writeln!(
                o,
                "\nimpl StdError for {cm} {{\n    fn source(&self) -> Option<&(dyn StdError + 'static)> {{\n        {get}.map(|e| e as &(dyn StdError + 'static))\n    }}\n}}"
            );
        }
    }
    let _ = writeln!(
        o,
        "\nimpl From<{cm}> for Error {{\n    fn from(e: {cm}) -> Self {{\n        Error::{cm}(Box::new(e))\n    }}\n}}"
    );
}

fn sub_init(c: &Cond, s: &Sub, with_closure: bool) -> String {
    if !s.has_params() {
        return format!("{}Sub::{}", c.camel, s.camel);
    }
    let fields: Vec<String> = s
        .params
        .iter()
        .map(|p| {
            if p.optional {
                format!("{}: None", p.ident)
            } else {
                format!("{}: {}", p.ident, conv(p))
            }
        })
        .collect();
    let inner = format!("{} {{ {} }}", sub_struct_path(c, s), fields.join(", "));
    if with_closure {
        format!("{}(f({inner}))", sub_value(c, s))
    } else {
        format!("{}({inner})", sub_value(c, s))
    }
}

fn closure_arg(c: &Cond, s: &Sub) -> String {
    let path = sub_struct_path(c, s);
    format!("f: impl FnOnce({path}) -> {path}")
}

fn internal_constructors(o: &mut String, c: &Cond, s: &Sub) {
    let full = format!("{}.{}", c.name, s.name);
    let req: Vec<&Param> = s.required().collect();
    let has_opt = s.optional().next().is_some();
    let args: Vec<String> = req.iter().map(|p| arg(p)).collect();
    let doc = if req.is_empty() {
        format!("Builds `{full}`.")
    } else {
        format!("Builds `{full}` with its required parameters.")
    };
    let _ = writeln!(
        o,
        "\n    /// {doc}\n    #[must_use]\n    #[track_caller]\n    pub fn {}({}) -> Self {{",
        s.snake,
        args.join(", ")
    );
    if has_opt {
        let mut call: Vec<String> = req.iter().map(|p| p.ident.clone()).collect();
        call.push("|s| s".to_owned());
        let _ = writeln!(o, "        Self::{}_with({})\n    }}", s.snake, call.join(", "));
        let doc = if req.is_empty() {
            format!("Builds `{full}`, setting its optional parameters.")
        } else {
            format!("Builds `{full}` with its required parameters, setting its optional ones.")
        };
        let mut args = args.clone();
        args.push(closure_arg(c, s));
        let _ = writeln!(
            o,
            "\n    /// {doc}\n    #[must_use]\n    #[track_caller]\n    pub fn {}_with({}) -> Self {{",
            s.snake,
            args.join(", ")
        );
        let _ = writeln!(o, "        Self::of({})\n    }}", sub_init(c, s, true));
    } else {
        let _ = writeln!(o, "        Self::of({})\n    }}", sub_init(c, s, false));
    }
}

fn condition_selectors(o: &mut String, c: &Cond, s: &Sub) {
    let full = format!("{}.{}", c.name, s.name);
    if !s.has_params() {
        let _ = writeln!(
            o,
            "\n    /// Makes it `{full}`.\n    #[must_use]\n    pub fn {}(mut self) -> Self {{\n        self.sub = Some({}Sub::{});\n        self\n    }}",
            s.snake, c.camel, s.camel
        );
        return;
    }
    // Only optional parameters reach here: the census stops the other shapes.
    let _ = writeln!(
        o,
        "\n    /// Makes it `{full}`.\n    #[must_use]\n    pub fn {sn}(self) -> Self {{\n        self.{sn}_with(|s| s)\n    }}",
        sn = s.snake
    );
    let _ = writeln!(
        o,
        "\n    /// Makes it `{full}`, setting its optional parameters.\n    #[must_use]\n    pub fn {}_with(mut self, {}) -> Self {{\n        self.sub = Some({});\n        self\n    }}",
        s.snake,
        closure_arg(c, s),
        sub_init(c, s, true)
    );
}

fn decode(o: &mut String, c: &Cond) {
    let any_params = !c.params.is_empty() || c.subs.iter().any(Sub::has_params);
    let _ = writeln!(
        o,
        "\n    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {{"
    );
    let unknown = "return Err(DecodeError::UnknownSub { condition: Self::SPEC.name, sub: other.to_owned() })";
    if c.class == Class::Internal {
        let _ = writeln!(
            o,
            "        let spec_sub = sub_of(Self::SPEC, sub)?.ok_or(DecodeError::MissingSub(Self::SPEC.name))?;"
        );
        if any_params {
            let _ = writeln!(o, "        let p = Params::new(Self::SPEC, Some(spec_sub), pairs)?;");
        } else {
            let _ = writeln!(o, "        Params::new(Self::SPEC, Some(spec_sub), pairs)?;");
        }
        let _ = writeln!(o, "        let sub = match spec_sub.name {{");
        for s in &c.subs {
            let _ = writeln!(o, "            {} => {},", lit(&s.name), sub_decode(c, s));
        }
        let _ = writeln!(
            o,
            "            other => {unknown},\n        }};\n        Ok(Self {{ sub, site: Site::UNKNOWN }})\n    }}"
        );
        return;
    }
    let _ = writeln!(o, "        let spec_sub = sub_of(Self::SPEC, sub)?;");
    if any_params {
        let _ = writeln!(o, "        let p = Params::new(Self::SPEC, spec_sub, pairs)?;");
    } else {
        let _ = writeln!(o, "        Params::new(Self::SPEC, spec_sub, pairs)?;");
    }
    let mut fields: Vec<String> = c.params.iter().map(take).collect();
    if !c.subs.is_empty() {
        let _ = writeln!(
            o,
            "        let sub = match spec_sub.map(|s| s.name) {{\n            None => None,"
        );
        for s in &c.subs {
            let _ = writeln!(o, "            Some({}) => Some({}),", lit(&s.name), sub_decode(c, s));
        }
        let _ = writeln!(o, "            Some(other) => {unknown},\n        }};");
        fields.push("sub".to_owned());
    }
    fields.push("site: Site::UNKNOWN".to_owned());
    let _ = writeln!(o, "        Ok(Self {{ {} }})\n    }}", fields.join(", "));
}

fn sub_decode(c: &Cond, s: &Sub) -> String {
    if !s.has_params() {
        return format!("{}Sub::{}", c.camel, s.camel);
    }
    let fields: Vec<String> = s.params.iter().map(take).collect();
    format!(
        "{}({} {{ {} }})",
        sub_value(c, s),
        sub_struct_path(c, s),
        fields.join(", ")
    )
}

fn values(o: &mut String, c: &Cond) {
    if c.class == Class::Internal {
        let _ = writeln!(o, "        match &self.sub {{");
        let units: Vec<String> = c
            .subs
            .iter()
            .filter(|s| !s.has_params())
            .map(|s| format!("{}Sub::{}", c.camel, s.camel))
            .collect();
        if !units.is_empty() {
            let _ = writeln!(o, "            {} => vec![],", units.join(" | "));
        }
        for s in c.subs.iter().filter(|s| s.has_params()) {
            let vals: Vec<String> = s.params.iter().map(|p| value(p, "s.")).collect();
            let _ = writeln!(
                o,
                "            {}Sub::{}(s) => vec![{}],",
                c.camel,
                s.camel,
                vals.join(", ")
            );
        }
        let _ = writeln!(o, "        }}");
        return;
    }
    let vals: Vec<String> = c.params.iter().map(|p| value(p, "self.")).collect();
    let with_params: Vec<&Sub> = c.subs.iter().filter(|s| s.has_params()).collect();
    if with_params.is_empty() {
        let _ = writeln!(o, "        vec![{}]", vals.join(", "));
        return;
    }
    let _ = writeln!(o, "        let mut v = vec![{}];", vals.join(", "));
    for s in with_params {
        let _ = writeln!(o, "        if let Some({}Sub::{}(s)) = &self.sub {{", c.camel, s.camel);
        for p in &s.params {
            let _ = writeln!(o, "            v.push({});", value(p, "s."));
        }
        let _ = writeln!(o, "        }}");
    }
    let _ = writeln!(o, "        v");
}

fn catalog(o: &mut String, cat: &Catalog) {
    let _ = writeln!(o, "{}\n", section("The catalog"));
    let _ = writeln!(
        o,
        "/// Every condition's catalog row, by name.\npub static CATALOG: &[&Spec] = &["
    );
    for c in &cat.conditions {
        let _ = writeln!(o, "    {}::SPEC,", c.camel);
    }
    let _ = writeln!(o, "];\n");
    let aliases: Vec<String> = cat
        .aliases
        .iter()
        .map(|(a, b)| format!("({}, {})", lit(a), lit(b)))
        .collect();
    let _ = writeln!(
        o,
        "/// Obsolete names and the names that replaced them (the registry's `obsoleto` entries). A name is never\n/// reused: an error decoded under an old name comes back under the new one.\npub static ALIASES: &[(&str, &str)] = &[{}];\n",
        aliases.join(", ")
    );
    let _ = writeln!(
        o,
        "/// Any condition of the catalog.\n#[derive(Debug, Clone, PartialEq)]\n#[non_exhaustive]\npub enum Error {{"
    );
    for c in &cat.conditions {
        let _ = writeln!(o, "    /// [`{0}`]\n    {0}(Box<{0}>),", c.camel);
    }
    let _ = writeln!(
        o,
        "}}\n\nimpl Error {{\n    /// The condition inside.\n    #[must_use]\n    pub fn condition(&self) -> &dyn Condition {{\n        match self {{"
    );
    for c in &cat.conditions {
        let _ = writeln!(o, "            Self::{}(e) => &**e,", c.camel);
    }
    let _ = writeln!(o, "        }}\n    }}\n");
    let _ = writeln!(
        o,
        "    /// Rebuilds a condition from its wire form; an obsolete name is read as the name that replaced it.\n    ///\n    /// # Errors\n    /// [`DecodeError`] when the name, a subcondition, a parameter or a value is not the catalog's.\n    pub fn decode(raw: &Raw) -> Result<Self, DecodeError> {{\n        let name = ALIASES.iter().find(|(old, _)| *old == raw.name).map_or(raw.name.as_str(), |(_, new)| new);\n        let (condition, sub) = match name.split_once('.') {{\n            Some((c, s)) => (c, Some(s)),\n            None => (name, None),\n        }};\n        Ok(match condition {{"
    );
    for c in &cat.conditions {
        let _ = writeln!(
            o,
            "            {} => {}::decode(sub, &raw.params)?.into(),",
            lit(&c.name),
            c.camel
        );
    }
    let _ = writeln!(
        o,
        "            _ => return Err(DecodeError::UnknownCondition(raw.name.clone())),\n        }})\n    }}\n}}"
    );
    o.push_str(
        "
impl Condition for Error {
    fn spec(&self) -> &'static Spec {
        self.condition().spec()
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.condition().sub()
    }
    fn values(&self) -> Vec<Option<String>> {
        self.condition().values()
    }
    fn caused_by(&self) -> Option<&Cause> {
        self.condition().caused_by()
    }
    fn site(&self) -> Site {
        self.condition().site()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.caused_by()?.error().map(|e| e as &(dyn StdError + 'static))
    }
}
",
    );
}

/// The whole file: header, one block per condition, the catalog.
#[must_use]
pub fn file(cat: &Catalog) -> String {
    let mut o = format!("{HEADER}\n\n");
    for c in &cat.conditions {
        o.push_str(&block(c));
        o.push('\n');
    }
    catalog(&mut o, cat);
    o
}
