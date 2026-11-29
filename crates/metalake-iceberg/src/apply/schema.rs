//! A schema an Iceberg client makes current, as the core's changes of a table's columns (TYP-2, TYP-3, ID-5): the
//! client's schema held to the table's fields by field id, as Iceberg's `SchemaUpdate` builds it. A column added last, one
//! dropped, renamed, widened or made optional is a change the core makes; anything else is refused, and the client
//! hears what, rather than a schema the catalog would not hold.

use std::collections::BTreeMap;

use metalake::schema::{arrow_type, spec_type};
use metalake::{Field, TableChange};
use serde_json::Value;

use super::Refused;
use super::create::field_rows;

fn refused<T>(message: impl Into<String>) -> Result<T, Refused> {
    Err(Refused::Invalid(message.into()))
}

/// A field of the client's schema, as the catalog's rows hold it.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    parent: Option<i32>,
    position: i64,
    name: String,
    ty: String,
    required: bool,
    doc: Option<String>,
}

impl Row {
    fn of(row: &Value) -> Option<(i32, Self)> {
        let id = i32::try_from(row["field_id"].as_i64()?).ok()?;
        Some((
            id,
            Self {
                parent: row["parent_field_id"].as_i64().and_then(|p| i32::try_from(p).ok()),
                position: row["position"].as_i64()?,
                name: row["name"].as_str()?.to_string(),
                ty: row["type"].as_str()?.to_string(),
                required: row["required"].as_bool().unwrap_or(false),
                doc: row["doc"].as_str().map(str::to_string),
            },
        ))
    }
}

/// The Arrow type of a primitive type, if the core writes it back as the same type: what a new or widened column takes.
fn column_type(ty: &str, column: &str) -> Result<arrow_schema::DataType, Refused> {
    let arrow = arrow_type(ty)
        .ok()
        .filter(|arrow| spec_type(arrow).ok().as_deref() == Some(ty));
    arrow.map_or_else(|| refused(format!("{column}: a column of type {ty} is not served")), Ok)
}

/// The changes that make `fields`, a table's visible fields, the client's `schema`: drops first, then the columns that
/// stay changed in place, then the new ones, last, in the client's order. The ids of new columns are the core's to draw,
/// whatever the client proposed.
pub fn schema_changes(fields: &[Field], schema: &Value) -> Result<Vec<TableChange>, Refused> {
    let mut wanted = BTreeMap::new();
    for row in field_rows(schema)? {
        let (id, row) = Row::of(&row).ok_or_else(|| Refused::Invalid(format!("a malformed field: {row}")))?;
        wanted.insert(id, row);
    }
    let have: BTreeMap<i32, &Field> = fields.iter().map(|f| (f.field_id, f)).collect();

    // Below a column, the schema stays as it is: the core changes a table's columns.
    let nested_have = fields.iter().filter(|f| f.parent_field_id.is_some());
    for field in nested_have {
        let same = wanted.get(&field.field_id).is_some_and(|row| {
            row.parent == field.parent_field_id
                && row.name == field.name
                && row.ty == field.ty
                && row.required == field.required
                && row.doc == field.doc
        });
        if !same {
            return refused(format!(
                "{}: a field below a column changes only through MetaLake; a table's columns change here",
                field.name
            ));
        }
    }
    if let Some((_, row)) = wanted
        .iter()
        .find(|(id, row)| row.parent.is_some() && !have.contains_key(id))
    {
        return refused(format!(
            "{}: a field below a column changes only through MetaLake; a table's columns change here",
            row.name
        ));
    }

    let mut top: Vec<&Field> = fields.iter().filter(|f| f.parent_field_id.is_none()).collect();
    top.sort_by_key(|f| f.position);
    let mut asked: Vec<(i32, &Row)> = wanted
        .iter()
        .filter(|(_, r)| r.parent.is_none())
        .map(|(i, r)| (*i, r))
        .collect();
    asked.sort_by_key(|(_, r)| r.position);

    let mut changes: Vec<TableChange> = top
        .iter()
        .filter(|f| !wanted.contains_key(&f.field_id))
        .map(|f| TableChange::DropColumn(f.name.clone()))
        .collect();
    let kept: Vec<i32> = top
        .iter()
        .map(|f| f.field_id)
        .filter(|id| wanted.contains_key(id))
        .collect();
    let (mut in_place, mut added) = (Vec::new(), Vec::new());
    let mut order = Vec::new();
    for (id, row) in &asked {
        let Some(field) = have.get(id) else {
            if matches!(row.ty.as_str(), "struct" | "list" | "map") {
                return refused(format!("{}: a new column of type {} is not served", row.name, row.ty));
            }
            added.push(TableChange::AddColumn {
                name: row.name.clone(),
                ty: column_type(&row.ty, &row.name)?,
                required: row.required,
                default: None,
                doc: row.doc.clone(),
            });
            continue;
        };
        if !added.is_empty() {
            return refused(format!("{}: a new column goes last", row.name));
        }
        order.push(*id);
        if row.doc != field.doc {
            return refused(format!("{}: a column's doc changes only through MetaLake", field.name));
        }
        if row.name != field.name {
            in_place.push(TableChange::RenameColumn {
                from: field.name.clone(),
                to: row.name.clone(),
            });
        }
        if row.ty != field.ty {
            in_place.push(TableChange::Widen {
                column: row.name.clone(),
                ty: column_type(&row.ty, &row.name)?,
            });
        }
        match (field.required, row.required) {
            (true, false) => in_place.push(TableChange::DropNotNull(row.name.clone())),
            (false, true) => return refused(format!("{}: an optional column is not made required", row.name)),
            _ => {}
        }
    }
    if order != kept {
        return refused("the columns keep their order: a column is not moved");
    }
    changes.extend(in_place);
    changes.extend(added);
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;
    use serde_json::json;

    use super::*;

    fn field(id: i32, parent: Option<i32>, position: i32, name: &str, ty: &str, required: bool) -> Field {
        Field {
            field_id: id,
            parent_field_id: parent,
            position,
            name: name.into(),
            ty: ty.into(),
            required,
            doc: None,
            initial_default: None,
            write_default: None,
        }
    }

    /// `k long required, s string, p struct<x int>`.
    fn table() -> Vec<Field> {
        vec![
            field(1, None, 0, "k", "long", true),
            field(2, None, 1, "s", "string", false),
            field(3, None, 2, "p", "struct", false),
            field(4, Some(3), 0, "x", "int", false),
        ]
    }

    fn schema(fields: Value) -> Value {
        json!({"type": "struct", "schema-id": 1, "fields": fields})
    }

    fn p() -> Value {
        json!({"id": 3, "name": "p", "required": false,
               "type": {"type": "struct", "fields": [{"id": 4, "name": "x", "required": false, "type": "int"}]}})
    }

    #[test]
    fn column_changes_from_schema() {
        let asked = schema(json!([
            {"id": 1, "name": "key", "required": false, "type": "long"},
            p(),
            {"id": 9, "name": "n", "required": false, "type": "int"}]));
        assert_eq!(
            schema_changes(&table(), &asked).unwrap(),
            [
                TableChange::DropColumn("s".into()),
                TableChange::RenameColumn {
                    from: "k".into(),
                    to: "key".into()
                },
                TableChange::DropNotNull("key".into()),
                TableChange::AddColumn {
                    name: "n".into(),
                    ty: DataType::Int32,
                    required: false,
                    default: None,
                    doc: None
                },
            ]
        );
        let same = schema(json!([
            {"id": 1, "name": "k", "required": true, "type": "long"},
            {"id": 2, "name": "s", "required": false, "type": "string"}, p()]));
        assert!(schema_changes(&table(), &same).unwrap().is_empty());
    }

    #[test]
    fn widened_column() {
        let fields = vec![field(1, None, 0, "v", "int", false)];
        let asked = schema(json!([{"id": 1, "name": "v", "required": false, "type": "long"}]));
        assert_eq!(
            schema_changes(&fields, &asked).unwrap(),
            [TableChange::Widen {
                column: "v".into(),
                ty: DataType::Int64
            }]
        );
    }

    #[test]
    fn unexpressed_changes_refused() {
        let k = json!({"id": 1, "name": "k", "required": true, "type": "long"});
        let s = json!({"id": 2, "name": "s", "required": false, "type": "string"});
        let cases = [
            (json!([s, k, p()]), "order"),
            (
                json!([{"id": 9, "name": "n", "required": false, "type": "int"}, k, s, p()]),
                "last",
            ),
            (
                json!([k, {"id": 2, "name": "s", "required": true, "type": "string"}, p()]),
                "made required",
            ),
            (
                json!([k, {"id": 2, "name": "s", "required": false, "type": "string", "doc": "d"}, p()]),
                "doc",
            ),
            (
                json!([k, s, {"id": 3, "name": "p", "required": false, "type": {"type": "struct", "fields": [
                    {"id": 4, "name": "y", "required": false, "type": "int"}]}}]),
                "below a column",
            ),
            (
                json!([k, s, p(), {"id": 9, "name": "q", "required": false,
                                   "type": {"type": "list", "element-id": 10, "element": "int", "element-required": false}}]),
                "below a column",
            ),
        ];
        for (fields, says) in cases {
            match schema_changes(&table(), &schema(fields.clone())) {
                Err(Refused::Invalid(message)) => assert!(message.contains(says), "{fields}: {message}"),
                other => panic!("{fields}: {other:?}"),
            }
        }
    }
}
