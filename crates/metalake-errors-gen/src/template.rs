//! Message templates: `column <column> not found: table <table>[, usage <usage>]` → segments, parsed once.

use std::collections::BTreeSet;

/// A piece of a template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seg {
    /// Literal text.
    Lit(String),
    /// The parameter at this index.
    Mark(usize),
    /// A bracketed part, left out when a parameter inside has no value.
    Opt(Vec<Seg>),
}

/// A parsed template and the parameters it names.
#[derive(Debug, Clone)]
pub struct Template {
    /// The segments.
    pub segs: Vec<Seg>,
    /// Every parameter index it names.
    pub marks: BTreeSet<usize>,
    /// The indices named inside brackets.
    pub optional_marks: BTreeSet<usize>,
}

/// Parses a template against the parameter names, in order.
///
/// # Errors
/// An unknown `<name>`, an unclosed `<` or `[`, a stray `]`, or a bracket with no parameter inside.
pub fn parse_template(text: &str, params: &[&str]) -> Result<Template, String> {
    let chars: Vec<char> = text.chars().collect();
    let mut t = Template {
        segs: Vec::new(),
        marks: BTreeSet::new(),
        optional_marks: BTreeSet::new(),
    };
    let mut i = 0;
    t.segs = parse(&chars, &mut i, params, &mut t.marks, &mut t.optional_marks, false)?;
    Ok(t)
}

fn parse(
    chars: &[char],
    i: &mut usize,
    params: &[&str],
    marks: &mut BTreeSet<usize>,
    opt: &mut BTreeSet<usize>,
    inside: bool,
) -> Result<Vec<Seg>, String> {
    let mut segs: Vec<Seg> = Vec::new();
    let mut lit = String::new();
    let flush = |lit: &mut String, segs: &mut Vec<Seg>| {
        if !lit.is_empty() {
            segs.push(Seg::Lit(std::mem::take(lit)));
        }
    };
    while *i < chars.len() {
        match chars[*i] {
            '<' => {
                let end = chars[*i..].iter().position(|&c| c == '>').ok_or("an unclosed <")? + *i;
                let name: String = chars[*i + 1..end].iter().collect();
                let idx = params
                    .iter()
                    .position(|p| *p == name)
                    .ok_or(format!("<{name}> is not a parameter"))?;
                flush(&mut lit, &mut segs);
                segs.push(Seg::Mark(idx));
                marks.insert(idx);
                if inside {
                    opt.insert(idx);
                }
                *i = end + 1;
            }
            '[' => {
                flush(&mut lit, &mut segs);
                *i += 1;
                let before = marks.len();
                let inner = parse(chars, i, params, marks, opt, true)?;
                if !inner.iter().any(|s| matches!(s, Seg::Mark(_))) && marks.len() == before {
                    return Err("a bracket with no parameter inside".to_owned());
                }
                segs.push(Seg::Opt(inner));
            }
            ']' => {
                if !inside {
                    return Err("a ] with no [".to_owned());
                }
                flush(&mut lit, &mut segs);
                *i += 1;
                return Ok(segs);
            }
            c => {
                lit.push(c);
                *i += 1;
            }
        }
    }
    if inside {
        return Err("an unclosed [".to_owned());
    }
    flush(&mut lit, &mut segs);
    Ok(segs)
}
