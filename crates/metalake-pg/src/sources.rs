#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Table,
    Reference,
    Protocol,
}

include!(concat!(env!("OUT_DIR"), "/sources.rs"));

pub(crate) struct Source {
    pub name: &'static str,
    pub sql: String,
}

pub(crate) fn sources(schema: &str, kinds: &[Kind]) -> Vec<Source> {
    SOURCES
        .iter()
        .filter(|(_, kind, _)| kinds.contains(kind))
        .map(|&(name, kind, text)| Source {
            name,
            sql: if kind == Kind::Protocol {
                render(text, schema)
            } else {
                text.to_string()
            },
        })
        .collect()
}

pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn render(source: &str, schema: &str) -> String {
    source.replace("@schema@", &quote_ident(schema))
}

pub(crate) fn created(sql: &str) -> Vec<(&'static str, &str)> {
    sql.lines()
        .filter_map(|line| {
            let line = line.trim_start();
            let rest = line
                .strip_prefix("create or replace ")
                .or_else(|| line.strip_prefix("create "))?;
            let (kind, rest) = [("function", "function "), ("type", "type "), ("view", "view ")]
                .into_iter()
                .find_map(|(kind, prefix)| rest.strip_prefix(prefix).map(|r| (kind, r)))?;
            let name = rest.split(|c: char| c == '(' || c.is_whitespace()).next()?;
            Some((kind, name))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_order() {
        let kinds: Vec<Kind> = SOURCES.iter().map(|(_, kind, _)| *kind).collect();
        let first_protocol = kinds.iter().position(|k| *k == Kind::Protocol).unwrap();
        assert!(kinds.iter().take_while(|k| **k == Kind::Table).count() > 0);
        assert!(kinds[..first_protocol].iter().all(|k| *k != Kind::Protocol));
        assert!(
            kinds
                .iter()
                .skip_while(|k| **k == Kind::Table)
                .all(|k| *k != Kind::Table)
        );
    }

    #[test]
    fn install_order_before_reused_file() {
        let names: Vec<&str> = SOURCES.iter().map(|(name, _, _)| *name).collect();
        let retention = names
            .iter()
            .position(|n| *n == "spec/v0/reference/13-retention.sql")
            .unwrap();
        assert_eq!(names[retention + 1], "sql/v0/50-retention.sql");
    }

    #[test]
    fn render_qualified_schema() {
        assert_eq!(
            render("create function @schema@.f()", "a\"b"),
            "create function \"a\"\"b\".f()"
        );
        let protocol = sources("cat", &[Kind::Protocol]);
        assert!(protocol.iter().all(|s| !s.sql.contains("@schema@")));
        assert!(
            sources("cat", &[Kind::Table])
                .iter()
                .all(|s| s.name.starts_with("spec/v0/schema/"))
        );
    }

    #[test]
    fn parse_created_objects() {
        let sql = "create function \"c\".plan(r int)\n  create or replace view \"c\".refs as\ncreate type \"c\".file_add as (";
        assert_eq!(
            created(sql),
            vec![
                ("function", "\"c\".plan"),
                ("view", "\"c\".refs"),
                ("type", "\"c\".file_add")
            ]
        );
    }
}
