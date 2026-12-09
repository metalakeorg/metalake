//! The SQL emitter: `raise.sql`, one `raise_<condition>` per condition of the catalog (D11). Each raises its SQLSTATE
//! (`C`), its message rendered by the hand-written `render` (`M`), and its `Raw` in its wire form (`D`), which the
//! postgres codec decodes (`[boundary.postgres.encode]`). Which site raises which condition is the migration's.
//!
//! Its rules, which the exemplar fixes:
//! - functions by name; each with a comment: `NAME: SQLSTATE · kind · retry.`, its optional parameters and its
//!   subconditions, wrapped at 120 columns;
//! - the signature on one line when the condition has neither optional parameters nor subconditions; otherwise one
//!   parameter per line, the optional ones `default null`, then `reason text default null`;
//! - a condition with subconditions chooses its template by `reason` and refuses a reason it does not have; an
//!   `internal` one refuses no reason at all (it is only raised through its subconditions);
//! - an argument list goes on one line when it fits in 120 columns, wrapped otherwise;
//! - parameter types: `commit_seq`, `number` and `size` are `bigint`; `list` is `text[]`; every other is `text`, in its
//!   wire form. A parameter whose name Postgres reserves is quoted.

use std::fmt::Write as _;

use crate::model::{Catalog, Class, Cond, Param};

use crate::transport::read::Contract;

const WIDTH: usize = 120;

/// The words a parameter cannot be named without quotes: every keyword of Postgres 17 that is not "unreserved"
/// (`select word from pg_get_keywords() where catcode <> 'U'`), and PL/pgSQL's reserved words.
const RESERVED: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "begin",
    "between",
    "bigint",
    "binary",
    "bit",
    "boolean",
    "both",
    "by",
    "case",
    "cast",
    "char",
    "character",
    "check",
    "coalesce",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "dec",
    "decimal",
    "declare",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "execute",
    "exists",
    "extract",
    "false",
    "fetch",
    "float",
    "for",
    "foreach",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "greatest",
    "group",
    "grouping",
    "having",
    "if",
    "ilike",
    "in",
    "initially",
    "inner",
    "inout",
    "int",
    "integer",
    "intersect",
    "interval",
    "into",
    "is",
    "isnull",
    "join",
    "json",
    "json_array",
    "json_arrayagg",
    "json_exists",
    "json_object",
    "json_objectagg",
    "json_query",
    "json_scalar",
    "json_serialize",
    "json_table",
    "json_value",
    "lateral",
    "leading",
    "least",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "loop",
    "merge_action",
    "national",
    "natural",
    "nchar",
    "none",
    "normalize",
    "not",
    "notnull",
    "null",
    "nullif",
    "numeric",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "out",
    "outer",
    "overlaps",
    "overlay",
    "placing",
    "position",
    "precision",
    "primary",
    "real",
    "references",
    "returning",
    "right",
    "row",
    "select",
    "session_user",
    "setof",
    "similar",
    "smallint",
    "some",
    "strict",
    "substring",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "time",
    "timestamp",
    "to",
    "trailing",
    "treat",
    "trim",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "values",
    "varchar",
    "variadic",
    "verbose",
    "when",
    "where",
    "while",
    "window",
    "with",
    "xmlattributes",
    "xmlconcat",
    "xmlelement",
    "xmlexists",
    "xmlforest",
    "xmlnamespaces",
    "xmlparse",
    "xmlpi",
    "xmlroot",
    "xmlserialize",
    "xmltable",
];

fn ident(name: &str) -> String {
    if RESERVED.contains(&name) {
        format!("\"{name}\"")
    } else {
        name.to_owned()
    }
}

fn sql_type(p: &Param) -> &'static str {
    match p.ty.name.as_str() {
        "commit_seq" | "number" | "size" => "bigint",
        "list" => "text[]",
        _ => "text",
    }
}

/// A parameter as text in the message (`render` reads text).
fn shown(p: &Param) -> String {
    match sql_type(p) {
        "bigint" => format!("{}::text", ident(&p.name)),
        "text[]" => format!("array_to_string({}, ', ')", ident(&p.name)),
        _ => ident(&p.name),
    }
}

/// A parameter in its wire form, in `D`'s `params`: a list as its JSON array, as Rust writes it.
fn wire(p: &Param) -> String {
    match sql_type(p) {
        "bigint" => format!("{}::text", ident(&p.name)),
        "text[]" => format!("to_jsonb({})::text", ident(&p.name)),
        _ => ident(&p.name),
    }
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Words joined by spaces, wrapped at [`WIDTH`] with `prefix` at the start of each line.
fn wrap(prefix: &str, text: &str) -> String {
    let mut out = String::new();
    let mut line = prefix.to_owned();
    for word in text.split(' ') {
        if line.len() > prefix.len() && line.chars().count() + 1 + word.chars().count() > WIDTH {
            out.push_str(line.trim_end());
            out.push('\n');
            line.clear();
            line.push_str(prefix);
        }
        if line.len() > prefix.len() {
            line.push(' ');
        }
        line.push_str(word);
    }
    out.push_str(&line);
    out.push('\n');
    out
}

/// `jsonb_build_object(…)` of these pairs after `head` (`message = @schema@.render(…, `): on one line if it fits, with
/// one pair list per line at `indent` otherwise, closed by `tail`.
fn object(head: &str, pairs: &[String], tail: &str, indent: usize) -> String {
    let one = format!("{head}jsonb_build_object({}){tail}", pairs.join(", "));
    if one.chars().count() <= WIDTH {
        return format!("{one}\n");
    }
    let pad = " ".repeat(indent);
    let mut out = format!("{head}jsonb_build_object(\n");
    let mut line = String::new();
    for (i, pair) in pairs.iter().enumerate() {
        let piece = if i + 1 < pairs.len() {
            format!("{pair},")
        } else {
            pair.clone()
        };
        if !line.is_empty() && pad.len() + line.chars().count() + 1 + piece.chars().count() > WIDTH {
            let _ = writeln!(out, "{pad}{line}");
            line.clear();
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(&piece);
    }
    let _ = writeln!(out, "{pad}{line}");
    let _ = writeln!(out, "{}){tail}", " ".repeat(indent - 2));
    out
}

/// Its parameters: the condition's, then those its subconditions add (optional: only their reason brings them).
fn parameters(c: &Cond) -> Vec<&Param> {
    let mut params: Vec<&Param> = c.params.iter().collect();
    for s in &c.subs {
        for p in &s.params {
            if !params.iter().any(|q| q.name == p.name) {
                params.push(p);
            }
        }
    }
    params
}

/// The comment and the signature of its function.
fn head(c: &Cond, params: &[&Param]) -> String {
    let optional = |p: &Param| p.optional || !c.params.iter().any(|q| q.name == p.name);
    let snake = &c.snake;
    let mut o = String::new();
    let mut about = format!(
        "{}: SQLSTATE {} · {} · {}.",
        c.name,
        c.sqlstate,
        c.kind.to_lowercase(),
        c.retry.to_lowercase()
    );
    let optionals: Vec<&str> = params
        .iter()
        .copied()
        .filter(|p| optional(p))
        .map(|p| p.name.as_str())
        .collect();
    if !optionals.is_empty() {
        let _ = write!(about, " Optional: {}.", optionals.join(", "));
    }
    let reasons: Vec<&str> = c.subs.iter().map(|s| s.name.as_str()).collect();
    if !reasons.is_empty() {
        let _ = write!(about, " Subconditions, by `reason`: {}.", reasons.join(", "));
    }
    o.push_str(&wrap("-- ", &about));
    if optionals.is_empty() && reasons.is_empty() {
        let args: Vec<String> = params
            .iter()
            .map(|p| format!("{} {}", ident(&p.name), sql_type(p)))
            .collect();
        let _ = writeln!(
            o,
            "create or replace function @schema@.raise_{snake}({}) returns void",
            args.join(", ")
        );
    } else {
        let _ = writeln!(o, "create or replace function @schema@.raise_{snake}(");
        // Postgres wants the parameters with a default after the others: the required ones first, then the optional
        // ones, each in the catalog's order (the message and `D` keep the catalog's order).
        let mut signature: Vec<&Param> = params.iter().copied().filter(|p| !optional(p)).collect();
        signature.extend(params.iter().copied().filter(|p| optional(p)));
        let mut args: Vec<String> = signature
            .iter()
            .map(|p| {
                format!(
                    "  {} {}{}",
                    ident(&p.name),
                    sql_type(p),
                    if optional(p) { " default null" } else { "" }
                )
            })
            .collect();
        if !reasons.is_empty() {
            args.push("  reason text default null".to_owned());
        }
        let _ = writeln!(o, "{}\n) returns void", args.join(",\n"));
    }
    o
}

fn function(c: &Cond) -> String {
    let params = parameters(c);
    let reasons: Vec<&str> = c.subs.iter().map(|s| s.name.as_str()).collect();
    let mut o = head(c, &params);
    o.push_str("language plpgsql as $$\n");
    let template = if reasons.is_empty() {
        literal(&c.message)
    } else {
        o.push_str("declare\n  template text := case reason\n");
        for s in &c.subs {
            let _ = writeln!(o, "    when {} then {}", literal(&s.name), literal(&s.message));
        }
        let _ = writeln!(o, "    else {}\n  end;", literal(&c.message));
        "template".to_owned()
    };
    o.push_str("begin\n");
    if !reasons.is_empty() {
        let quoted: Vec<String> = reasons.iter().map(|r| literal(r)).collect();
        let null = if c.class == Class::Internal {
            "reason is null or "
        } else {
            "reason is not null and "
        };
        let _ = writeln!(o, "  if {null}reason not in ({}) then", quoted.join(", "));
        let _ = writeln!(
            o,
            "    raise exception '{} has no subcondition %', reason using errcode = 'XX000';\n  end if;",
            c.name
        );
    }
    let _ = writeln!(o, "  raise exception using\n    errcode = '{}',", c.sqlstate);
    let message: Vec<String> = params
        .iter()
        .map(|p| format!("{}, {}", literal(&p.name), shown(p)))
        .collect();
    o.push_str(&object(
        &format!("    message = @schema@.render({template}, "),
        &message,
        "),",
        6,
    ));
    o.push_str("    detail = jsonb_build_object(\n");
    let name = if reasons.is_empty() {
        literal(&c.name)
    } else {
        format!(
            "case when reason is null then {} else {} || reason end",
            literal(&c.name),
            literal(&format!("{}.", c.name))
        )
    };
    let _ = writeln!(o, "      'condition', {name},");
    let wired: Vec<String> = params
        .iter()
        .map(|p| format!("{}, {}", literal(&p.name), wire(p)))
        .collect();
    o.push_str(&object("      'params', jsonb_strip_nulls(", &wired, ")", 8));
    o.push_str("    )::text;\nend $$;\n");
    o
}

/// `raise.sql` for the conditions of the catalog, by name; with `only`, those of these names alone (the exemplars).
///
/// # Errors
/// When the contract has no `postgres` boundary.
pub fn file(contract: &Contract, catalog: &Catalog, only: Option<&[&str]>) -> Result<String, Vec<String>> {
    let Some(b) = contract.boundaries.iter().find(|b| b.id == "postgres") else {
        return Err(vec!["transport.toml no tiene la frontera postgres".to_owned()]);
    };
    let [medium, direction, control, fidelity] = &b.axes;
    let mut o =
        String::from("-- Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.\n");
    let _ = writeln!(
        o,
        "-- Boundary: postgres (medium {medium}, direction {direction}, control {control}, fidelity {fidelity})."
    );
    let _ = writeln!(
        o,
        "-- Standard: {}. Discriminator: {}.",
        b.standard,
        b.discriminator.join(", then ")
    );
    let mut conds: Vec<&Cond> = catalog
        .conditions
        .iter()
        .filter(|c| only.is_none_or(|o| o.contains(&c.name.as_str())))
        .collect();
    conds.sort_by(|a, b| a.name.cmp(&b.name));
    for c in conds {
        o.push('\n');
        o.push_str(&function(c));
    }
    Ok(o)
}
