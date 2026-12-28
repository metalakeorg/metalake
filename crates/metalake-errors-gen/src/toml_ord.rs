use toml_edit::{DocumentMut, Item, Value};

#[derive(Debug, Clone)]
pub enum Node {
    Str(String),
    Int(i64),
    Bool(bool),
    Array(Vec<Node>),
    Table(Table),
    Other,
}

#[derive(Debug, Clone, Default)]
pub struct Table(Vec<(String, Node)>);

impl Table {
    #[must_use]
    pub fn new() -> Self {
        Self(Vec::new())
    }
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Node> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Node)> {
        self.0.iter().map(|(k, v)| (k, v))
    }
}

impl<'a> IntoIterator for &'a Table {
    type Item = (&'a String, &'a Node);
    type IntoIter = Box<dyn Iterator<Item = (&'a String, &'a Node)> + 'a>;
    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl Node {
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        if let Self::Str(s) = self { Some(s) } else { None }
    }
    #[must_use]
    pub fn as_integer(&self) -> Option<i64> {
        if let Self::Int(i) = self { Some(*i) } else { None }
    }
    #[must_use]
    pub fn as_bool(&self) -> Option<bool> {
        if let Self::Bool(b) = self { Some(*b) } else { None }
    }
    #[must_use]
    pub fn as_array(&self) -> Option<&[Node]> {
        if let Self::Array(a) = self { Some(a) } else { None }
    }
    #[must_use]
    pub fn as_table(&self) -> Option<&Table> {
        if let Self::Table(t) = self { Some(t) } else { None }
    }
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Node> {
        self.as_table()?.get(key)
    }
}

fn value(v: &Value) -> Node {
    match v {
        Value::String(s) => Node::Str(s.value().clone()),
        Value::Integer(i) => Node::Int(*i.value()),
        Value::Boolean(b) => Node::Bool(*b.value()),
        Value::Array(a) => Node::Array(a.iter().map(value).collect()),
        Value::InlineTable(t) => Node::Table(Table(t.iter().map(|(k, v)| (k.to_owned(), value(v))).collect())),
        _ => Node::Other,
    }
}

fn item(i: &Item) -> Node {
    match i {
        Item::Value(v) => value(v),
        Item::Table(t) => Node::Table(Table(t.iter().map(|(k, v)| (k.to_owned(), item(v))).collect())),
        Item::ArrayOfTables(a) => Node::Array(
            a.iter()
                .map(|t| Node::Table(Table(t.iter().map(|(k, v)| (k.to_owned(), item(v))).collect())))
                .collect(),
        ),
        Item::None => Node::Other,
    }
}

pub fn parse(text: &str) -> Result<Table, String> {
    let doc: DocumentMut = text.parse().map_err(|e: toml_edit::TomlError| e.to_string())?;
    match item(doc.as_item()) {
        Node::Table(t) => Ok(t),
        _ => Err("the document is not a table".to_owned()),
    }
}
