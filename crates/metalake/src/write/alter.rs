//! Changes of a table's definition, as SQL's `alter table` asks them, put in the protocol's shape against the table as a
//! read saw it (§6, §7): a column added under an id drawn from the table's counter (ID-5), renamed or retyped under its
//! own (TYP-3), made optional, or dropped; the table renamed (TBL-1); and its partitioning evolved, as Iceberg evolves
//! it: a new default spec (TBL-3), whose fields keep the ids they had in any spec of the table and draw new ones from its
//! counter, while the files already written keep the spec they were written with. What the format does not allow is
//! refused here, with its rule, before the protocol would; the protocol checks it again at commit (CMT-7, CMT-9).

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

/// The field a partition field is computed from (TBL-3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionSource {
    /// A column of the table, by name.
    Column(String),
    /// A field of the table, by id, as an Iceberg client names one: a primitive field outside lists and maps.
    FieldId(i32),
}

/// A partition field as a change names it: its source, its transform (`identity`, `bucket[N]`, `truncate[W]`, `year`,
/// `month`, `day`, `hour` or `void`) and its name, Iceberg's default for the transform when none is given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionTerm {
    pub source: PartitionSource,
    pub transform: String,
    pub name: Option<String>,
}

impl PartitionTerm {
    /// The term of `transform` over the column `column`.
    pub fn new(column: impl Into<String>, transform: impl Into<String>) -> Self {
        Self {
            source: PartitionSource::Column(column.into()),
            transform: transform.into(),
            name: None,
        }
    }

    /// The term, with the name of its field.
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

/// One change of a table's definition. Columns are the table's top-level fields, by name.
#[derive(Debug, Clone, PartialEq)]
pub enum TableChange {
    /// A new column, last. A required one needs a default, which rows written before it read (TYP-5).
    AddColumn {
        name: String,
        ty: DataType,
        required: bool,
        /// Its value in Iceberg's single-value JSON: the rows written before have it, and so do writes that omit it.
        default: Option<Value>,
        doc: Option<String>,
    },
    DropColumn(String),
    RenameColumn {
        from: String,
        to: String,
    },
    /// A wider type, as Iceberg allows one (TYP-3): `int` to `long`, `float` to `double`, `date` to a timestamp, a
    /// decimal to a greater precision of the same scale.
    Widen {
        column: String,
        ty: DataType,
    },
    /// The column made optional: a required one may hold nulls from then on.
    DropNotNull(String),
    /// The table's new namespace and name.
    Rename {
        namespace: Vec<String>,
        name: String,
    },
    /// A field added to the default partition spec, last.
    AddPartitionField(PartitionTerm),
    /// A field of the default partition spec dropped: the one the term names, by its name when the term is a bare
    /// column, or else by its source and transform.
    DropPartitionField(PartitionTerm),
    /// A field of the default partition spec dropped, as `DropPartitionField`, and another added in its place, last.
    ReplacePartitionField {
        field: PartitionTerm,
        with: PartitionTerm,
    },
    /// The default partition spec, whole: no terms make the table unpartitioned.
    SetPartitioning(Vec<PartitionTerm>),
}

/// The protocol's definition change of `changes` to `table`, drawing a new column's or partition field's id from
/// `next_id`, which takes the kind of id (ID-5): `field` or `partition_field`.
pub(crate) async fn definition<F, Fut>(table: &Table, changes: &[TableChange], mut next_id: F) -> Result<Value>
where
    F: FnMut(&'static str) -> Fut,
    Fut: Future<Output = Result<i32>>,
{
    let mut fields: BTreeMap<i32, Field> = table.fields().iter().map(|f| (f.field_id, f.clone())).collect();
    let (mut added, mut changed, mut dropped) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    let mut definition = Map::new();
    // The default spec as the changes leave it, once one changes it.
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
                    return Err(Error::condition(ColumnAlreadyExists::new(
                        name,
                        table.name().to_string(),
                    )));
                }
                if *required && default.as_ref().is_none_or(Value::is_null) {
                    return Err(Error::condition(
                        MissingColumnDefault::new(table.name().to_string()).column(name),
                    ));
                }
                let ty = spec_type(ty).map_err(|e| {
                    Error::condition(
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
                // The files written with a spec over it read its type to read their partition (STA-4). Specs are the
                // table's, on every ref (ID-5): a merge brings another branch's files, and their spec, to this one.
                if let Some(spec_id) = spec_over(table, id) {
                    return Err(Error::condition(CannotDropPartitionSourceColumn::new(name, spec_id)));
                }
                fields.remove(&id);
                // A column added by these same changes is never written.
                if !added.remove(&id) {
                    changed.remove(&id);
                    dropped.push(id);
                }
            }
            TableChange::RenameColumn { from, to } => {
                let id = column(&fields, table.name(), from)?;
                if column(&fields, table.name(), to).is_ok() {
                    return Err(Error::condition(ColumnAlreadyExists::new(to, table.name())));
                }
                fields.get_mut(&id).expect("found").name = to.clone();
                changed.insert(id);
            }
            TableChange::Widen { column: name, ty } => {
                let id = column(&fields, table.name(), name)?;
                let to = spec_type(ty).map_err(|e| {
                    Error::condition(
                        UnsupportedArrowType::new(ty.to_string())
                            .column(name)
                            .cause(Cause::of(e)),
                    )
                })?;
                let field = fields.get_mut(&id).expect("found");
                if !widens(&field.ty, &to) {
                    return Err(Error::condition(CannotChangeColumnType::new(
                        name,
                        to,
                        field.ty.to_string(),
                    )));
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

/// The id of the column `name`.
fn column(fields: &BTreeMap<i32, Field>, table: &str, name: &str) -> Result<i32> {
    fields
        .values()
        .find(|f| f.parent_field_id.is_none() && f.name == name)
        .map(|f| f.field_id)
        .ok_or_else(|| Error::condition(ColumnNotFound::new(name, table)))
}

/// A field of a partition spec (TBL-3), with its id once it has one.
#[derive(Debug, Clone, PartialEq)]
struct SpecField {
    source_id: i32,
    transform: Transform,
    name: String,
    field_id: Option<i32>,
}

impl SpecField {
    fn of(value: &Value) -> Result<Self> {
        let malformed = || Error::condition(InternalErrorLake::malformed_partition_field());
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

    /// Whether it partitions by the same thing as `other`: the same source, under the same transform.
    fn same_term(&self, other: &SpecField) -> bool {
        self.source_id == other.source_id && self.transform == other.transform
    }
}

/// The fields of a spec of the table, by id.
fn spec_fields(table: &Table, spec_id: i32) -> Result<Vec<SpecField>> {
    let fields = table.specs().get(&spec_id).and_then(Value::as_array);
    fields.into_iter().flatten().map(SpecField::of).collect()
}

/// The table's default spec, as the read saw it.
fn default_spec(table: &Table) -> Result<Vec<SpecField>> {
    spec_fields(table, table.spec_id().unwrap_or(0))
}

/// The partition field a term asks for, over the fields as the changes leave them, with no id yet.
fn resolve(fields: &BTreeMap<i32, Field>, table: &str, term: &PartitionTerm) -> Result<SpecField> {
    let source_id = match &term.source {
        PartitionSource::Column(name) => column(fields, table, name)?,
        PartitionSource::FieldId(id) if fields.contains_key(id) => *id,
        PartitionSource::FieldId(id) => {
            return Err(Error::condition(ColumnNotFound::new(id.to_string(), table).field_id()));
        }
    };
    let source = &fields[&source_id];
    let transform =
        Transform::parse(&term.transform, term.name.as_deref().unwrap_or(&term.transform)).map_err(|e| {
            Error::condition(
                InvalidPartitionTransform::new((term.name.as_deref().unwrap_or(&term.transform)).to_string())
                    .value(&term.transform),
            )
        })?;
    if !usable_source(fields, source) {
        return Err(Error::condition(
            InvalidPartitionField::new((term.name.as_deref().unwrap_or(&term.transform)).to_string())
                .column(source.name.to_string())
                .source_not_primitive(),
        ));
    }
    if !transform.applies(&source.ty) {
        return Err(Error::condition(
            InvalidPartitionField::new(transform.to_string())
                .column(source.name.to_string())
                .r#type(source.ty.to_string())
                .transform_type_mismatch(),
        ));
    }
    // A partition value keeps the source's type under identity and truncate (PAR-2): the Iceberg projection serves
    // these types of them, and a table it cannot serve would be closed to Iceberg's clients.
    let served = ["boolean", "int", "long", "float", "double", "string", "date"];
    let keeps_type = matches!(transform, Transform::Identity | Transform::Truncate(_));
    if keeps_type && !served.contains(&source.ty.as_str()) {
        return Err(Error::condition(UnsupportedPartitionSourceType::new(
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

/// A spec of the table, on any ref, with a partition field over the field `id`, if one has one.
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

/// Whether a field may be a partition's source: a primitive outside lists and maps (TBL-3).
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

/// Adds a field to the spec, last, if Iceberg would: not one it has, by its term or its name; not a second time
/// transform of one source; and not under the name of a column, unless it is that column's identity.
fn add(spec: &mut Vec<SpecField>, new: SpecField, fields: &BTreeMap<i32, Field>, table: &str) -> Result<()> {
    let source = &fields[&new.source_id];
    if let Some(same) = spec.iter().find(|f| f.same_term(&new)) {
        return Err(Error::condition(DuplicatePartitionField::new(
            new.transform.to_string(),
            same.name.to_string(),
        )));
    }
    if let Some(other) = spec
        .iter()
        .find(|f| f.source_id == new.source_id && f.transform.is_time() && new.transform.is_time())
    {
        return Err(Error::condition(DuplicateTimeTransform::new(
            new.transform.to_string(),
            source.name.to_string(),
        )));
    }
    if spec.iter().any(|f| f.name == new.name) {
        return Err(Error::condition(
            PartitionFieldAlreadyExists::new(&new.name, table).partition_field(),
        ));
    }
    let own_identity = new.transform == Transform::Identity && source.name == new.name;
    if !own_identity
        && fields
            .values()
            .any(|f| f.parent_field_id.is_none() && f.name == new.name)
    {
        return Err(Error::condition(
            PartitionFieldAlreadyExists::new(&new.name, table).column_name(),
        ));
    }
    spec.push(new);
    Ok(())
}

/// The position in the spec of the field a term names: by its name when the term is a bare column (`identity`, no
/// name), as Iceberg's engines read one; else by its source and transform.
fn find(spec: &[SpecField], term: &PartitionTerm, fields: &BTreeMap<i32, Field>, table: &str) -> Result<usize> {
    if let (PartitionSource::Column(name), "identity", None) = (&term.source, term.transform.as_str(), &term.name)
        && let Some(at) = spec.iter().position(|f| &f.name == name)
    {
        return Ok(at);
    }
    let missing = || {
        let source = match &term.source {
            PartitionSource::Column(name) => name.clone(),
            PartitionSource::FieldId(id) => format!("field {id}"),
        };
        Error::condition(PartitionFieldNotFound::new(
            &term.transform,
            table,
            format!("{}({source})", term.transform),
        ))
    };
    let wanted = resolve(fields, table, term).map_err(|_| missing())?;
    spec.iter().position(|f| f.same_term(&wanted)).ok_or_else(missing)
}

/// The new default spec in the protocol's shape, or `None` if it is the one the table has. A field keeps the id it had
/// for its term in any spec of the table, as Iceberg recycles one; any other draws a new id from the table's counter
/// (ID-5).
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

/// A field as the protocol takes it: whole, a new one marked.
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

/// Whether a field of type `from` may take type `to` (TYP-3).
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
