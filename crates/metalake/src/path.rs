use metalake_errors_transport::report::Report;
use std::fmt;

use metalake_errors::InvalidRefName;

pub const MAIN: &str = "main";
pub use metalake_pg::{DEFAULT_CATALOG, DEFAULT_NAMESPACE};
pub const NAMESPACE_SEPARATOR: char = '.';
pub const POINT_SEPARATOR: char = '@';

pub fn split_point(name: &str) -> Option<(&str, &str)> {
    name.rsplit_once(POINT_SEPARATOR)
}

pub fn check_ref_name(name: &str) -> crate::Result<()> {
    if name.contains(POINT_SEPARATOR) {
        return Err(crate::Error::new(InvalidRefName::new(name).core()));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TablePath {
    pub on: String,
    pub namespace: Vec<String>,
    pub name: String,
}

pub type InvalidPath = Report;

impl TablePath {
    pub fn parse(text: &str) -> Result<Self, InvalidPath> {
        Self::parse_on(text, MAIN)
    }

    pub fn parse_on(text: &str, on: &str) -> Result<Self, InvalidPath> {
        let parts: Vec<&str> = text.split(NAMESPACE_SEPARATOR).collect();
        if parts.iter().any(|part| part.is_empty()) {
            return Err(InvalidPath::new(metalake_errors::InvalidTablePath::new(text)));
        }
        let (namespace, name) = match parts.as_slice() {
            [name] => (vec![DEFAULT_CATALOG, DEFAULT_NAMESPACE], *name),
            [schema, name] => (vec![DEFAULT_CATALOG, *schema], *name),
            [namespace @ .., name] => (namespace.to_vec(), *name),
            [] => unreachable!("a split has a part"),
        };
        Ok(Self {
            on: on.to_string(),
            namespace: namespace.into_iter().map(str::to_string).collect(),
            name: name.to_string(),
        })
    }

    pub fn from_parts(on: &str, catalog: Option<&str>, schema: Option<&str>, table: &str) -> Self {
        let mut namespace = vec![catalog.unwrap_or(DEFAULT_CATALOG).to_string()];
        namespace.extend(levels(schema.unwrap_or(DEFAULT_NAMESPACE)));
        Self {
            on: on.to_string(),
            namespace,
            name: table.to_string(),
        }
    }

    pub fn catalog_name(&self) -> &str {
        self.namespace.first().map_or(DEFAULT_CATALOG, String::as_str)
    }

    pub fn schema_name(&self) -> String {
        schema_of(&self.namespace)
    }

    pub fn quoted(&self) -> String {
        format!(
            "{}.{}.{}",
            quoted(self.catalog_name()),
            quoted(&self.schema_name()),
            quoted(&self.name)
        )
    }
}

pub fn levels(schema: &str) -> Vec<String> {
    schema.split(NAMESPACE_SEPARATOR).map(str::to_string).collect()
}

pub fn schema_of(namespace: &[String]) -> String {
    namespace
        .get(1..)
        .unwrap_or_default()
        .join(&NAMESPACE_SEPARATOR.to_string())
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl fmt::Display for TablePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}",
            self.namespace.join(&NAMESPACE_SEPARATOR.to_string()),
            self.name
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn br4_a_point_is_after_the_last_at_and_a_new_name_holds_none() {
        assert_eq!(split_point("main@1234"), Some(("main", "1234")));
        assert_eq!(split_point("team@prod@1234"), Some(("team@prod", "1234")));
        assert_eq!(split_point("main"), None);
        assert!(check_ref_name("dev").is_ok());
        let refused = check_ref_name("y@x").unwrap_err();
        let report = &refused;
        assert_eq!(report.condition().name(), "INVALID_REF_NAME.CORE");
        assert_eq!(report.param("ref").as_deref(), Some("y@x"));
    }

    fn name(on: &str, namespace: &[&str], table: &str) -> TablePath {
        TablePath {
            on: on.into(),
            namespace: namespace.iter().map(|n| n.to_string()).collect(),
            name: table.into(),
        }
    }

    #[test]
    fn i7_parse_defaults_and_levels() {
        assert_eq!(
            TablePath::parse("t").unwrap(),
            name("main", &["workspace", "default"], "t")
        );
        assert_eq!(TablePath::parse("s.t").unwrap(), name("main", &["workspace", "s"], "t"));
        assert_eq!(TablePath::parse("c.s.t").unwrap(), name("main", &["c", "s"], "t"));
        assert_eq!(
            TablePath::parse("c.a.b.t").unwrap(),
            name("main", &["c", "a", "b"], "t")
        );
        assert_eq!(TablePath::parse("c.a.b.t").unwrap().to_string(), "c.a.b.t");
        assert_eq!(TablePath::parse("t").unwrap().to_string(), "workspace.default.t");
    }

    #[test]
    fn i7_parse_on_another_ref() {
        assert_eq!(
            TablePath::parse_on("t", "dev").unwrap(),
            name("dev", &["workspace", "default"], "t")
        );
        assert_eq!(
            TablePath::parse_on("s.t", "dev").unwrap(),
            name("dev", &["workspace", "s"], "t")
        );
        assert_eq!(
            TablePath::parse_on("c.s.t", "dev").unwrap(),
            name("dev", &["c", "s"], "t")
        );
    }

    #[test]
    fn parse_empty_part_refused() {
        for text in ["", ".", "a..b", ".t", "n."] {
            let refused = TablePath::parse(text).unwrap_err();
            assert!(refused.is("INVALID_TABLE_PATH"), "{refused}");
            assert_eq!(refused.param("path").as_deref(), Some(text));
        }
    }

    #[test]
    fn i7_from_parts_as_parse() {
        assert_eq!(
            TablePath::from_parts("main", None, None, "t"),
            TablePath::parse("t").unwrap()
        );
        assert_eq!(
            TablePath::from_parts("main", None, Some("s"), "t"),
            TablePath::parse("s.t").unwrap()
        );
        assert_eq!(
            TablePath::from_parts("main", Some("c"), Some("s"), "t"),
            TablePath::parse("c.s.t").unwrap()
        );
        assert_eq!(
            TablePath::from_parts("dev", Some("c"), Some("a.b"), "t"),
            TablePath::parse_on("c.a.b.t", "dev").unwrap(),
            "a schema of several levels is one name with dots"
        );
    }

    #[test]
    fn i7_quoted_names_no_ref() {
        let path = TablePath::parse_on("c.a.b.t", "dev").unwrap();
        assert_eq!(path.quoted(), r#""c"."a.b"."t""#);
        assert_eq!((path.catalog_name(), path.schema_name().as_str()), ("c", "a.b"));
        assert_eq!(
            TablePath::from_parts("main", None, None, r#"we"ird"#).quoted(),
            r#""workspace"."default"."we""ird""#
        );
    }
}
