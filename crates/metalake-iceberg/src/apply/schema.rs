//! A schema an Iceberg client makes current, as the core's changes of a table's columns (TYP-2, TYP-3, TYP-5, ID-5):
//! the client's schema held to the table's fields by field id, as Iceberg's `SchemaUpdate` builds it. A column added
//! last, one dropped, renamed, widened or made optional is a change the core makes; anything else is refused, and the
//! client hears what, rather than a schema the catalog would not hold.

use std::collections::{BTreeMap, BTreeSet};

use metalake::schema::{arrow_type, spec_type};
use metalake::{Field, TableChange};
use serde_json::Value;

use super::Refused;
use super::create::schema_rows;

fn refused<T>(condition: impl Into<metalake_errors::Error>) -> Result<T, Refused> {
    Err(Refused::new(condition))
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
    initial_default: Option<Value>,
    write_default: Option<Value>,
}

impl Row {
    fn of(row: &Value) -> Option<(i32, Self)> {
        let id = i32::try_from(row["field_id"].as_i64()?).ok()?;
        let given = |key: &str| row.get(key).filter(|v| !v.is_null()).cloned();
        Some((
            id,
            Self {
                parent: row["parent_field_id"].as_i64().and_then(|p| i32::try_from(p).ok()),
                position: row["position"].as_i64()?,
                name: row["name"].as_str()?.to_string(),
                ty: row["type"].as_str()?.to_string(),
                required: row["required"].as_bool().unwrap_or(false),
                doc: row["doc"].as_str().map(str::to_string),
                initial_default: given("initial_default"),
                write_default: given("write_default"),
            },
        ))
    }

    /// Whether it is the field as the table has it, but for its place among its siblings.
    fn is(&self, field: &Field) -> bool {
        self.parent == field.parent_field_id
            && self.name == field.name
            && self.ty == field.ty
            && self.required == field.required
            && self.doc == field.doc
            && self.initial_default == field.initial_default
            && self.write_default == field.write_default
    }
}

/// The Arrow type of a primitive type, if the core writes it back as the same type: what a new or widened column takes.
fn column_type(ty: &str, column: &str) -> Result<arrow_schema::DataType, Refused> {
    let arrow = arrow_type(ty)
        .ok()
        .filter(|arrow| spec_type(arrow).ok().as_deref() == Some(ty));
    arrow.map_or_else(
        || {
            refused(
                metalake_errors::IcebergRequestInvalid::new()
                    .feature("column-type")
                    .column(column)
                    .r#type(ty)
                    .unsupported(),
            )
        },
        Ok,
    )
}

fn below_a_column<T>(name: &str) -> Result<T, Refused> {
    refused(
        metalake_errors::IcebergRequestInvalid::new()
            .part("nested-field")
            .column(name)
            .only_through_metalake(),
    )
}

/// The renames that take each column from its name to the one asked, in an order where no name is taken while another
/// column still has it: a chain goes from its free end, and a cycle goes through a name of its own.
fn renames(mut pending: Vec<(i32, String, String)>, mut names: BTreeSet<String>) -> Vec<TableChange> {
    let mut changes = Vec::new();
    while !pending.is_empty() {
        let free = pending.iter().position(|(_, _, to)| !names.contains(to));
        let at = match free {
            Some(at) => at,
            None => {
                // A cycle: one column steps aside under a name no column has, and the chain then starts there.
                // A name no column has, the names this plan gives included.
                let mut aside = format!("_metalake_rename_{}", pending[0].0);
                while names.contains(&aside) || pending.iter().any(|(_, _, to)| *to == aside) {
                    aside.push('_');
                }
                let (_, from, _) = &mut pending[0];
                changes.push(TableChange::RenameColumn {
                    from: from.clone(),
                    to: aside.clone(),
                });
                names.remove(from.as_str());
                names.insert(aside.clone());
                *from = aside;
                continue;
            }
        };
        let (_, from, to) = pending.remove(at);
        names.remove(&from);
        names.insert(to.clone());
        changes.push(TableChange::RenameColumn { from, to });
    }
    changes
}

/// The changes that make `fields`, a table's visible fields, the client's `schema`: drops first, then renames, then the
/// columns that stay changed in place, then the new ones, last, in the client's order. The ids of new columns are the
/// core's to draw, whatever the client proposed.
pub fn schema_changes(fields: &[Field], schema: &Value) -> Result<Vec<TableChange>, Refused> {
    if schema["identifier-field-ids"]
        .as_array()
        .is_some_and(|ids| !ids.is_empty())
    {
        return refused(
            metalake_errors::IcebergRequestInvalid::new()
                .feature("identifier-fields")
                .unsupported(),
        );
    }
    let mut wanted = BTreeMap::new();
    for row in schema_rows(schema)? {
        let (id, row) = Row::of(&row).ok_or_else(|| {
            Refused::new(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("field")
                    .value(row.to_string())
                    .malformed(),
            )
        })?;
        wanted.insert(id, row);
    }
    let have: BTreeMap<i32, &Field> = fields.iter().map(|f| (f.field_id, f)).collect();

    // Below a column, the schema stays as it is, the order of siblings with it: the core changes a table's columns.
    for field in fields.iter().filter(|f| f.parent_field_id.is_some()) {
        if !wanted.get(&field.field_id).is_some_and(|row| row.is(field)) {
            return below_a_column(&field.name);
        }
    }
    if let Some((_, row)) = wanted
        .iter()
        .find(|(id, row)| row.parent.is_some() && !have.contains_key(id))
    {
        return below_a_column(&row.name);
    }
    let parents: BTreeSet<i32> = fields.iter().filter_map(|f| f.parent_field_id).collect();
    for parent in parents {
        let mut theirs: Vec<&Field> = fields.iter().filter(|f| f.parent_field_id == Some(parent)).collect();
        theirs.sort_by_key(|f| f.position);
        let mut asked: Vec<(&i32, &Row)> = wanted.iter().filter(|(_, r)| r.parent == Some(parent)).collect();
        asked.sort_by_key(|(_, r)| r.position);
        if theirs.iter().map(|f| f.field_id).ne(asked.iter().map(|(id, _)| **id)) {
            return below_a_column(&have[&parent].name);
        }
    }

    let mut top: Vec<&Field> = fields.iter().filter(|f| f.parent_field_id.is_none()).collect();
    top.sort_by_key(|f| f.position);
    let mut asked: Vec<(i32, &Row)> = wanted
        .iter()
        .filter(|(_, r)| r.parent.is_none())
        .map(|(i, r)| (*i, r))
        .collect();
    asked.sort_by_key(|(_, r)| r.position);

    let dropped: Vec<&Field> = top
        .iter()
        .copied()
        .filter(|f| !wanted.contains_key(&f.field_id))
        .collect();
    let mut changes: Vec<TableChange> = dropped
        .iter()
        .map(|f| TableChange::DropColumn(f.name.clone()))
        .collect();
    let kept: Vec<i32> = top
        .iter()
        .map(|f| f.field_id)
        .filter(|id| wanted.contains_key(id))
        .collect();
    let (mut renamed, mut in_place, mut added) = (Vec::new(), Vec::new(), Vec::new());
    let mut order = Vec::new();
    for (id, row) in &asked {
        let Some(field) = have.get(id) else {
            if matches!(row.ty.as_str(), "struct" | "list" | "map") {
                return refused(
                    metalake_errors::IcebergRequestInvalid::new()
                        .feature("column-type")
                        .column(row.name.as_str())
                        .r#type(row.ty.as_str())
                        .unsupported(),
                );
            }
            // A default is held only to its shape at commit (TYP-5), not to its type's range: it is added through
            // MetaLake, which takes it as a value of the column's type.
            if row.initial_default.is_some() || row.write_default.is_some() {
                return refused(
                    metalake_errors::IcebergRequestInvalid::new()
                        .part("new-column-default")
                        .column(row.name.as_str())
                        .only_through_metalake(),
                );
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
            return refused(
                metalake_errors::IcebergRequestInvalid::new()
                    .column(row.name.as_str())
                    .new_column_not_last(),
            );
        }
        order.push(*id);
        if row.doc != field.doc {
            return refused(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("doc")
                    .column(field.name.as_str())
                    .only_through_metalake(),
            );
        }
        if row.initial_default != field.initial_default || row.write_default != field.write_default {
            return refused(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("defaults")
                    .column(field.name.as_str())
                    .only_through_metalake(),
            );
        }
        if row.name != field.name {
            renamed.push((*id, field.name.clone(), row.name.clone()));
        }
        let defaulted = field.initial_default.is_some() || field.write_default.is_some();
        // A date default keeps its form under a timestamp, which a read of the timestamp does not take; a float default
        // is read as a double, which is another value unless the float holds it exactly. An integer and a decimal's
        // text keep their value (TYP-3).
        let float_exact = |v: &Option<Value>| {
            v.as_ref()
                .and_then(Value::as_f64)
                .is_none_or(|x| f64::from(x as f32) == x)
        };
        let keeps_value = match field.ty.as_str() {
            "date" => !defaulted,
            "float" => float_exact(&field.initial_default) && float_exact(&field.write_default),
            _ => true,
        };
        if row.ty != field.ty && !keeps_value {
            return refused(
                metalake_errors::IcebergRequestInvalid::new()
                    .part("widening")
                    .column(field.name.as_str())
                    .r#type(field.ty.as_str())
                    .only_through_metalake(),
            );
        }
        if row.ty != field.ty {
            in_place.push(TableChange::Widen {
                column: row.name.clone(),
                ty: column_type(&row.ty, &row.name)?,
            });
        }
        match (field.required, row.required) {
            (true, false) => in_place.push(TableChange::DropNotNull(row.name.clone())),
            (false, true) => {
                return refused(
                    metalake_errors::IcebergRequestInvalid::new()
                        .column(row.name.as_str())
                        .made_required(),
                );
            }
            _ => {}
        }
    }
    if order != kept {
        return refused(metalake_errors::IcebergRequestInvalid::new().column_moved());
    }
    // TYP-2: siblings have distinct names, which the renames below rely on to end.
    let mut seen = BTreeSet::new();
    if let Some((_, row)) = asked.iter().find(|(_, row)| !seen.insert(row.name.as_str())) {
        return refused(
            metalake_errors::IcebergRequestInvalid::new()
                .column(row.name.as_str())
                .duplicate_column(),
        );
    }
    let names = top
        .iter()
        .filter(|f| wanted.contains_key(&f.field_id))
        .map(|f| f.name.clone())
        .collect();
    changes.extend(renames(renamed, names));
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

    /// `k long required, s string, p struct<x int, y int>`.
    fn table() -> Vec<Field> {
        vec![
            field(1, None, 0, "k", "long", true),
            field(2, None, 1, "s", "string", false),
            field(3, None, 2, "p", "struct", false),
            field(4, Some(3), 0, "x", "int", false),
            field(5, Some(3), 1, "y", "int", false),
        ]
    }

    fn schema(fields: Value) -> Value {
        json!({"type": "struct", "schema-id": 1, "fields": fields})
    }

    fn p() -> Value {
        json!({"id": 3, "name": "p", "required": false,
               "type": {"type": "struct", "fields": [{"id": 4, "name": "x", "required": false, "type": "int"},
                                                     {"id": 5, "name": "y", "required": false, "type": "int"}]}})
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
    fn defaults_kept_not_given() {
        let mut fields = vec![field(1, None, 0, "v", "int", true)];
        fields[0].initial_default = Some(json!(7));
        fields[0].write_default = Some(json!(7));
        let v =
            json!({"id": 1, "name": "v", "required": true, "type": "int", "initial-default": 7, "write-default": 7});
        let added = json!({"id": 2, "name": "n", "required": false, "type": "long"});
        assert_eq!(schema_changes(&fields, &schema(json!([v, added]))).unwrap().len(), 1);
        let given = json!({"id": 2, "name": "n", "required": true, "type": "long",
                           "initial-default": 1, "write-default": 1});
        let changed =
            json!({"id": 1, "name": "v", "required": true, "type": "int", "initial-default": 7, "write-default": 8});
        let widened =
            json!({"id": 1, "name": "v", "required": true, "type": "long", "initial-default": 7, "write-default": 7});
        assert_eq!(
            schema_changes(&fields, &schema(json!([widened]))).unwrap(),
            [TableChange::Widen {
                column: "v".into(),
                ty: DataType::Int64
            }],
            "an integer default stays one under long"
        );
        let mut dated = vec![field(1, None, 0, "d", "date", false)];
        dated[0].initial_default = Some(json!("2026-01-01"));
        dated[0].write_default = Some(json!("2026-01-01"));
        let to_timestamp = json!({"id": 1, "name": "d", "required": false, "type": "timestamp",
                                  "initial-default": "2026-01-01", "write-default": "2026-01-01"});
        assert!(schema_changes(&dated, &schema(json!([to_timestamp]))).is_err());
        let mut floated = vec![field(1, None, 0, "f", "float", false)];
        floated[0].initial_default = Some(json!(0.1));
        floated[0].write_default = Some(json!(0.1));
        let to_double = json!({"id": 1, "name": "f", "required": false, "type": "double",
                               "initial-default": 0.1, "write-default": 0.1});
        assert!(schema_changes(&floated, &schema(json!([to_double]))).is_err());
        floated[0].initial_default = Some(json!(0.5));
        floated[0].write_default = Some(json!(0.5));
        let exact = json!({"id": 1, "name": "f", "required": false, "type": "double",
                           "initial-default": 0.5, "write-default": 0.5});
        assert_eq!(
            schema_changes(&floated, &schema(json!([exact]))).unwrap().len(),
            1,
            "0.5 is the same double"
        );
        let cases = [
            (json!([v, given]), "only through metalake"),
            (json!([changed]), "part defaults"),
            (
                json!([v, {"id": 2, "name": "v", "required": false, "type": "long"}]),
                "duplicate column",
            ),
        ];
        for (asked, says) in cases {
            match schema_changes(&fields, &schema(asked.clone())) {
                Err(e) => {
                    let message = e.condition().message();
                    assert!(message.contains(says), "{asked}: {message}")
                }
                other => panic!("{asked}: {other:?}"),
            }
        }
    }

    #[test]
    fn renames_ordered_by_names_free() {
        let fields = vec![
            field(1, None, 0, "a", "int", false),
            field(2, None, 1, "b", "int", false),
        ];
        let rename = |from: &str, to: &str| TableChange::RenameColumn {
            from: from.into(),
            to: to.into(),
        };
        let chain = schema(json!([{"id": 1, "name": "b", "required": false, "type": "int"},
                                  {"id": 2, "name": "c", "required": false, "type": "int"}]));
        assert_eq!(
            schema_changes(&fields, &chain).unwrap(),
            [rename("b", "c"), rename("a", "b")]
        );
        let swap = schema(json!([{"id": 1, "name": "b", "required": false, "type": "int"},
                                 {"id": 2, "name": "a", "required": false, "type": "int"}]));
        assert_eq!(
            schema_changes(&fields, &swap).unwrap(),
            [
                rename("a", "_metalake_rename_1"),
                rename("b", "a"),
                rename("_metalake_rename_1", "b")
            ]
        );
        // A column already has the name the cycle would step aside under.
        let taken = vec![
            field(1, None, 0, "_metalake_rename_1", "int", false),
            field(2, None, 1, "b", "int", false),
        ];
        let swap = schema(json!([{"id": 1, "name": "b", "required": false, "type": "int"},
                                 {"id": 2, "name": "_metalake_rename_1", "required": false, "type": "int"}]));
        assert_eq!(
            schema_changes(&taken, &swap).unwrap(),
            [
                rename("_metalake_rename_1", "_metalake_rename_1_"),
                rename("b", "_metalake_rename_1"),
                rename("_metalake_rename_1_", "b")
            ]
        );
    }

    #[test]
    fn unexpressed_changes_refused() {
        let k = json!({"id": 1, "name": "k", "required": true, "type": "long"});
        let s = json!({"id": 2, "name": "s", "required": false, "type": "string"});
        let cases = [
            (json!([s, k, p()]), "column moved"),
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
                    {"id": 4, "name": "z", "required": false, "type": "int"},
                    {"id": 5, "name": "y", "required": false, "type": "int"}]}}]),
                "nested-field",
            ),
            (
                json!([k, s, {"id": 3, "name": "p", "required": false, "type": {"type": "struct", "fields": [
                    {"id": 5, "name": "y", "required": false, "type": "int"},
                    {"id": 4, "name": "x", "required": false, "type": "int"}]}}]),
                "nested-field",
            ),
            (
                json!([k, s, p(), {"id": 9, "name": "q", "required": false,
                                   "type": {"type": "list", "element-id": 10, "element": "int", "element-required": false}}]),
                "nested-field",
            ),
            (
                json!([k, s, p(), {"id": 9, "name": "n", "required": false, "type": "int",
                                   "initial-default": 1, "write-default": 2}]),
                "only through metalake",
            ),
        ];
        for (fields, says) in cases {
            match schema_changes(&table(), &schema(fields.clone())) {
                Err(e) => {
                    let message = e.condition().message();
                    assert!(message.contains(says), "{fields}: {message}")
                }
                other => panic!("{fields}: {other:?}"),
            }
        }
    }
}
