use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::DataType;
use metalake_errors::{
    CannotChangeColumnType, CannotDropPartitionSourceColumn, Cause, ColumnAlreadyExists, ColumnNotFound,
    DuplicatePartitionField, DuplicateTimeTransform, InternalErrorLake, InvalidPartitionField,
    InvalidPartitionTransform, MissingColumnDefault, PartitionFieldAlreadyExists, PartitionFieldNotFound,
    UnsupportedArrowType, UnsupportedPartitionSourceType,
};
use serde_json::{Map, Value, json};

use crate::error::{Error, Result};
use crate::partition::Transform;
use crate::schema::spec_type;
use crate::table::{Field, Table};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionSource {
    Column(String),
    FieldId(i32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionTerm {
    pub source: PartitionSource,
    pub transform: String,
    pub name: Option<String>,
}

impl PartitionTerm {
    pub fn new(column: impl Into<String>, transform: impl Into<String>) -> Self {
        Self {
            source: PartitionSource::Column(column.into()),
            transform: transform.into(),
            name: None,
        }
    }

    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum TableChange {
    AddColumn {
        name: String,
        ty: DataType,
        required: bool,
        default: Option<Value>,
        doc: Option<String>,
    },
    DropColumn(String),
    RenameColumn {
        from: String,
        to: String,
    },
    Widen {
        column: String,
        ty: DataType,
    },
    DropNotNull(String),
    Rename {
        namespace: Vec<String>,
        name: String,
    },
    AddPartitionField(PartitionTerm),
    DropPartitionField(PartitionTerm),
    ReplacePartitionField {
        field: PartitionTerm,
        with: PartitionTerm,
    },
    SetPartitioning(Vec<PartitionTerm>),
}

pub(crate) async fn definition<F, Fut>(table: &Table, changes: &[TableChange], mut next_id: F) -> Result<Value>
where
    F: FnMut(&'static str) -> Fut,
    Fut: Future<Output = Result<i32>>,
{
    let mut fields: BTreeMap<i32, Field> = table.fields().iter().map(|f| (f.field_id, f.clone())).collect();
    let (mut added, mut changed, mut dropped) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    let mut definition = Map::new();
    let mut spec: Option<Vec<SpecField>> = None;
    for change in changes {
        let partitions = matches!(
            change,
            TableChange::AddPartitionField(_)
                | TableChange::DropPartitionField(_)
                | TableChange::ReplacePartitionField { .. }
                | TableChange::SetPartitioning(_)
        );
        if partitions && spec.is_none() {
            spec = Some(default_spec(table)?);
        }
        match change {
            TableChange::AddColumn {
                name,
                ty,
                required,
                default,
                doc,
            } => {
                if column(&fields, table.name(), name).is_ok() {
                    return Err(Error::new(ColumnAlreadyExists::new(name, table.name().to_string())));
                }
                if *required && default.as_ref().is_none_or(Value::is_null) {
                    return Err(Error::new(
                        MissingColumnDefault::new(table.name().to_string()).column(name),
                    ));
                }
                let ty = spec_type(ty).map_err(|e| {
                    Error::new(
                        UnsupportedArrowType::new(ty.to_string())
                            .column(name)
                            .cause(Cause::of(e)),
                    )
                })?;
                let position = fields
                    .values()
                    .filter(|f| f.parent_field_id.is_none())
                    .map(|f| f.position)
                    .max()
                    .map_or(0, |p| p + 1);
                let id = next_id("field").await?;
                fields.insert(
                    id,
                    Field {
                        field_id: id,
                        parent_field_id: None,
                        position,
                        name: name.clone(),
                        ty,
                        required: *required,
                        doc: doc.clone(),
                        initial_default: default.clone(),
                        write_default: default.clone(),
                    },
                );
                added.insert(id);
            }
            TableChange::DropColumn(name) => {
                let id = column(&fields, table.name(), name)?;
                if let Some(spec_id) = spec_over(table, id) {
                    return Err(Error::new(CannotDropPartitionSourceColumn::new(name, spec_id)));
                }
                fields.remove(&id);
                if !added.remove(&id) {
                    changed.remove(&id);
                    dropped.push(id);
                }
            }
            TableChange::RenameColumn { from, to } => {
                let id = column(&fields, table.name(), from)?;
                if column(&fields, table.name(), to).is_ok() {
                    return Err(Error::new(ColumnAlreadyExists::new(to, table.name())));
                }
                fields.get_mut(&id).expect("found").name = to.clone();
                changed.insert(id);
            }
            TableChange::Widen { column: name, ty } => {
                let id = column(&fields, table.name(), name)?;
                let to = spec_type(ty).map_err(|e| {
                    Error::new(
                        UnsupportedArrowType::new(ty.to_string())
                            .column(name)
                            .cause(Cause::of(e)),
                    )
                })?;
                let field = fields.get_mut(&id).expect("found");
                if !widens(&field.ty, &to) {
                    return Err(Error::new(CannotChangeColumnType::new(name, to, field.ty.to_string())));
                }
                field.ty = to;
                changed.insert(id);
            }
            TableChange::DropNotNull(name) => {
                let id = column(&fields, table.name(), name)?;
                fields.get_mut(&id).expect("found").required = false;
                changed.insert(id);
            }
            TableChange::Rename { namespace, name } => {
                definition.insert("rename".into(), json!({"namespace": namespace, "name": name}));
            }
            TableChange::AddPartitionField(term) => {
                let spec = spec.as_mut().expect("read");
                add(spec, resolve(&fields, table.name(), term)?, &fields, table.name())?;
            }
            TableChange::DropPartitionField(term) => {
                let spec = spec.as_mut().expect("read");
                spec.remove(find(spec, term, &fields, table.name())?);
            }
            TableChange::ReplacePartitionField { field, with } => {
                let spec = spec.as_mut().expect("read");
                spec.remove(find(spec, field, &fields, table.name())?);
                add(spec, resolve(&fields, table.name(), with)?, &fields, table.name())?;
            }
            TableChange::SetPartitioning(terms) => {
                let spec = spec.as_mut().expect("read");
                spec.clear();
                for term in terms {
                    add(spec, resolve(&fields, table.name(), term)?, &fields, table.name())?;
                }
            }
        }
    }
    if let Some(spec) = spec
        && let Some(spec) = evolved(table, spec, &mut next_id).await?
    {
        definition.insert("partition_spec".into(), spec);
    }
    let rows: Vec<Value> = added
        .iter()
        .chain(changed.iter().filter(|id| !added.contains(id)))
        .map(|id| row(&fields[id], added.contains(id)))
        .collect();
    if !rows.is_empty() {
        definition.insert("fields".into(), Value::Array(rows));
    }
    if !dropped.is_empty() {
        definition.insert("drop_fields".into(), json!(dropped));
    }
    Ok(Value::Object(definition))
}

fn column(fields: &BTreeMap<i32, Field>, table: &str, name: &str) -> Result<i32> {
    fields
        .values()
        .find(|f| f.parent_field_id.is_none() && f.name == name)
        .map(|f| f.field_id)
        .ok_or_else(|| Error::new(ColumnNotFound::new(name).table(table)))
}

#[derive(Debug, Clone, PartialEq)]
struct SpecField {
    source_id: i32,
    transform: Transform,
    name: String,
    field_id: Option<i32>,
}

impl SpecField {
    fn of(value: &Value) -> Result<Self> {
        let malformed = || Error::new(InternalErrorLake::malformed_partition_field());
        let int = |v: &Value| v.as_i64().and_then(|v| i32::try_from(v).ok());
        Ok(Self {
            source_id: int(&value["source_ids"][0]).ok_or_else(malformed)?,
            transform: Transform::parse(
                value["transform"].as_str().ok_or_else(malformed)?,
                value["name"].as_str().unwrap_or_default(),
            )?,
            name: value["name"].as_str().ok_or_else(malformed)?.to_string(),
            field_id: Some(int(&value["field_id"]).ok_or_else(malformed)?),
        })
    }

    fn same_term(&self, other: &SpecField) -> bool {
        self.source_id == other.source_id && self.transform == other.transform
    }
}

fn spec_fields(table: &Table, spec_id: i32) -> Result<Vec<SpecField>> {
    let fields = table.specs().get(&spec_id).and_then(Value::as_array);
    fields.into_iter().flatten().map(SpecField::of).collect()
}

fn default_spec(table: &Table) -> Result<Vec<SpecField>> {
    spec_fields(table, table.spec_id().unwrap_or(0))
}

fn resolve(fields: &BTreeMap<i32, Field>, table: &str, term: &PartitionTerm) -> Result<SpecField> {
    let source_id = match &term.source {
        PartitionSource::Column(name) => column(fields, table, name)?,
        PartitionSource::FieldId(id) if fields.contains_key(id) => *id,
        PartitionSource::FieldId(id) => {
            return Err(Error::new(ColumnNotFound::new(id.to_string()).table(table).field_id()));
        }
    };
    let source = &fields[&source_id];
    let transform =
        Transform::parse(&term.transform, term.name.as_deref().unwrap_or(&term.transform)).map_err(|_| {
            Error::new(
                InvalidPartitionTransform::new(term.name.as_deref().unwrap_or(&term.transform)).value(&term.transform),
            )
        })?;
    if !usable_source(fields, source) {
        return Err(Error::new(
            InvalidPartitionField::new()
                .partition_field((term.name.as_deref().unwrap_or(&term.transform)).to_string())
                .column(source.name.to_string())
                .source_not_primitive(),
        ));
    }
    if !transform.applies(&source.ty) {
        return Err(Error::new(
            InvalidPartitionField::new()
                .partition_field(transform.to_string())
                .column(source.name.to_string())
                .r#type(source.ty.to_string())
                .transform_type_mismatch(),
        ));
    }
    let served = ["boolean", "int", "long", "float", "double", "string", "date"];
    let keeps_type = matches!(transform, Transform::Identity | Transform::Truncate(_));
    if keeps_type && !served.contains(&source.ty.as_str()) {
        return Err(Error::new(UnsupportedPartitionSourceType::new(
            transform.to_string(),
            source.name.to_string(),
            source.ty.to_string(),
        )));
    }
    Ok(SpecField {
        source_id,
        name: term.name.clone().unwrap_or_else(|| transform.field_name(&source.name)),
        transform,
        field_id: None,
    })
}

fn spec_over(table: &Table, id: i32) -> Option<i32> {
    let over = |fields: &Value| {
        let fields = fields.as_array().map_or(&[][..], Vec::as_slice);
        fields
            .iter()
            .any(|f| f["source_ids"][0].as_i64() == Some(i64::from(id)))
    };
    table
        .specs()
        .iter()
        .find(|(_, fields)| over(fields))
        .map(|(spec_id, _)| *spec_id)
}

fn usable_source(fields: &BTreeMap<i32, Field>, field: &Field) -> bool {
    let nested = |ty: &str| matches!(ty, "struct" | "list" | "map");
    let mut parent = field.parent_field_id;
    while let Some(id) = parent {
        match fields.get(&id) {
            Some(p) if p.ty == "struct" => parent = p.parent_field_id,
            _ => return false,
        }
    }
    !nested(&field.ty)
}

fn add(spec: &mut Vec<SpecField>, new: SpecField, fields: &BTreeMap<i32, Field>, table: &str) -> Result<()> {
    let source = &fields[&new.source_id];
    if let Some(same) = spec.iter().find(|f| f.same_term(&new)) {
        return Err(Error::new(DuplicatePartitionField::new(
            new.transform.to_string(),
            same.name.to_string(),
        )));
    }
    if spec
        .iter()
        .any(|f| f.source_id == new.source_id && f.transform.is_time() && new.transform.is_time())
    {
        return Err(Error::new(DuplicateTimeTransform::new(
            new.transform.to_string(),
            source.name.to_string(),
        )));
    }
    if spec.iter().any(|f| f.name == new.name) {
        return Err(Error::new(
            PartitionFieldAlreadyExists::new(&new.name, table).partition_field(),
        ));
    }
    let own_identity = new.transform == Transform::Identity && source.name == new.name;
    if !own_identity
        && fields
            .values()
            .any(|f| f.parent_field_id.is_none() && f.name == new.name)
    {
        return Err(Error::new(
            PartitionFieldAlreadyExists::new(&new.name, table).column_name(),
        ));
    }
    spec.push(new);
    Ok(())
}

fn find(spec: &[SpecField], term: &PartitionTerm, fields: &BTreeMap<i32, Field>, table: &str) -> Result<usize> {
    if let (PartitionSource::Column(name), "identity", None) = (&term.source, term.transform.as_str(), &term.name)
        && let Some(at) = spec.iter().position(|f| &f.name == name)
    {
        return Ok(at);
    }
    let missing = || {
        let refused = PartitionFieldNotFound::new(&term.transform, table);
        Error::new(match &term.source {
            PartitionSource::Column(name) => refused.column(name.as_str()),
            PartitionSource::FieldId(id) => refused.field(id.to_string()),
        })
    };
    let wanted = resolve(fields, table, term).map_err(|_| missing())?;
    spec.iter().position(|f| f.same_term(&wanted)).ok_or_else(missing)
}

async fn evolved<F, Fut>(table: &Table, spec: Vec<SpecField>, next_id: &mut F) -> Result<Option<Value>>
where
    F: FnMut(&'static str) -> Fut,
    Fut: Future<Output = Result<i32>>,
{
    let current = default_spec(table)?;
    let unchanged = |a: &SpecField, b: &SpecField| a.same_term(b) && a.name == b.name;
    if spec.len() == current.len() && spec.iter().zip(&current).all(|(a, b)| unchanged(a, b)) {
        return Ok(None);
    }
    let mut history = Vec::new();
    for id in table.specs().keys() {
        history.extend(spec_fields(table, *id)?);
    }
    let mut rows = Vec::with_capacity(spec.len());
    for field in spec {
        let had = field
            .field_id
            .or_else(|| history.iter().find(|f| f.same_term(&field)).and_then(|f| f.field_id));
        let field_id = match had {
            Some(id) => id,
            None => next_id("partition_field").await?,
        };
        rows.push(
            json!({"source_ids": [field.source_id], "field_id": field_id, "name": field.name,
                         "transform": field.transform.to_string()}),
        );
    }
    Ok(Some(Value::Array(rows)))
}

fn row(f: &Field, new: bool) -> Value {
    let mut row = json!({
        "field_id": f.field_id, "parent_field_id": f.parent_field_id, "position": f.position, "name": f.name,
        "type": f.ty, "required": f.required, "doc": f.doc,
        "initial_default": f.initial_default, "write_default": f.write_default,
    });
    if new {
        row["new"] = json!(true);
    }
    row
}

pub(crate) fn widens(from: &str, to: &str) -> bool {
    let decimal = |ty: &str| -> Option<(u32, u32)> {
        let (p, s) = ty.strip_prefix("decimal(")?.strip_suffix(')')?.split_once(',')?;
        Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
    };
    match (from, to) {
        _ if from == to => true,
        ("unknown", _) | ("int", "long") | ("float", "double") => true,
        ("date", "timestamp" | "timestamp_ns") => true,
        _ => matches!((decimal(from), decimal(to)), (Some((p, s)), Some((q, t))) if s == t && q > p),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typ3_widenings() {
        for (from, to) in [
            ("int", "long"),
            ("float", "double"),
            ("date", "timestamp"),
            ("date", "timestamp_ns"),
            ("decimal(10,2)", "decimal(12,2)"),
            ("unknown", "string"),
            ("long", "long"),
        ] {
            assert!(widens(from, to), "{from} to {to}");
        }
        for (from, to) in [
            ("long", "int"),
            ("int", "double"),
            ("string", "long"),
            ("decimal(10,2)", "decimal(10,3)"),
            ("decimal(12,2)", "decimal(10,2)"),
            ("timestamp", "date"),
        ] {
            assert!(!widens(from, to), "{from} to {to}");
        }
    }
}
