use crate::spec::Seg;

const HOLE: char = '\u{0}';

pub(crate) fn render(segs: &[Seg], values: &[Option<String>]) -> String {
    let mut skeleton = String::new();
    let mut taken = Vec::new();
    walk(segs, values, &mut skeleton, &mut taken);
    let comma = skeleton.find(", ");
    let colon = skeleton.find(": ");
    if let Some(c) = comma
        && colon.is_none_or(|k| c < k)
    {
        skeleton.replace_range(c..c + 2, ": ");
    }
    let mut out = String::with_capacity(skeleton.len() + taken.iter().map(String::len).sum::<usize>());
    let mut it = taken.into_iter();
    for ch in skeleton.chars() {
        if ch == HOLE {
            out.push_str(&it.next().unwrap_or_default());
        } else {
            out.push(ch);
        }
    }
    out
}

fn walk(segs: &[Seg], values: &[Option<String>], skeleton: &mut String, taken: &mut Vec<String>) {
    for seg in segs {
        match seg {
            Seg::Lit(s) => skeleton.push_str(s),
            Seg::Mark(i) => {
                skeleton.push(HOLE);
                taken.push(
                    values
                        .get(*i)
                        .cloned()
                        .flatten()
                        .unwrap_or_default()
                        .replace(HOLE, "\u{FFFD}"),
                );
            }
            Seg::Opt(inner) => {
                if present(inner, values) {
                    walk(inner, values, skeleton, taken);
                }
            }
        }
    }
}

fn present(segs: &[Seg], values: &[Option<String>]) -> bool {
    segs.iter().all(|s| match s {
        Seg::Lit(_) => true,
        Seg::Mark(i) => values.get(*i).is_some_and(Option::is_some),
        Seg::Opt(inner) => present(inner, values),
    })
}
