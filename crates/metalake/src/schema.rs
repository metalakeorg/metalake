//! The types of the specification (TYP-1, the types of Iceberg) as Arrow. The format stores what a column is; Arrow is
//! how an engine holds it. This is the one place that translates, and every field carries its id in the metadata key
//! Parquet and DataFusion read, `PARQUET:field_id`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, make_array};
use arrow_schema::{ArrowError, DataType, Field as ArrowField, Fields, Schema, TimeUnit};
use metalake_errors::{
    Cause, InternalErrorLake, InvalidArrowMapType, InvalidTypeParameter, UnsupportedArrowType, UnsupportedType,
};

use crate::error::{Error, Result};
use crate::table::Field;

/// The metadata key of a field's id, as Parquet's Arrow reader and writer use it.
pub const FIELD_ID: &str = "PARQUET:field_id";

/// The zone of a `timestamptz`: instants, stored in UTC.
const UTC: &str = "+00:00";

/// The Arrow schema of a table's fields, which `describe` gives parents first and in position order.
pub fn arrow_schema(fields: &[Field]) -> Result<Schema> {
    Ok(Schema::new(children(fields, None)?))
}

fn children(fields: &[Field], parent: Option<i32>) -> Result<Vec<ArrowField>> {
    let mut found: Vec<&Field> = fields.iter().filter(|f| f.parent_field_id == parent).collect();
    found.sort_by_key(|f| f.position);
    found.into_iter().map(|f| arrow_field(fields, f, &f.name)).collect()
}

fn child<'a>(fields: &'a [Field], parent: &Field, name: &str) -> Result<&'a Field> {
    fields
        .iter()
        .find(|f| f.parent_field_id == Some(parent.field_id) && f.name == name)
        .ok_or_else(|| Error::new(InternalErrorLake::missing_nested_field(parent.ty.to_string())))
}

fn arrow_field(fields: &[Field], f: &Field, name: &str) -> Result<ArrowField> {
    let ty = match f.ty.as_str() {
        "struct" => DataType::Struct(Fields::from(children(fields, Some(f.field_id))?)),
        "list" => DataType::List(Arc::new(arrow_field(fields, child(fields, f, "element")?, "element")?)),
        "map" => {
            let key = arrow_field(fields, child(fields, f, "key")?, "key")?;
            let value = arrow_field(fields, child(fields, f, "value")?, "value")?;
            let entries = DataType::Struct(Fields::from(vec![key.with_nullable(false), value]));
            DataType::Map(Arc::new(ArrowField::new("key_value", entries, false)), false)
        }
        primitive => arrow_type(primitive)?,
    };
    let metadata = HashMap::from([(FIELD_ID.to_string(), f.field_id.to_string())]);
    Ok(ArrowField::new(name, ty, !f.required).with_metadata(metadata))
}

/// The Arrow type of a primitive type of the specification, in its canonical form.
pub fn arrow_type(ty: &str) -> Result<DataType> {
    Ok(match ty {
        "unknown" => DataType::Null,
        "boolean" => DataType::Boolean,
        "int" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
        "timestamp_ns" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "timestamptz_ns" => DataType::Timestamp(TimeUnit::Nanosecond, Some(UTC.into())),
        "string" => DataType::Utf8,
        "uuid" => DataType::FixedSizeBinary(16),
        "binary" => DataType::Binary,
        other => {
            if let Some((precision, scale)) = parameters(other, "decimal(", ")") {
                let (p, s) = (precision.parse::<u8>(), scale.parse::<i8>());
                match (p, s) {
                    (Ok(p), Ok(s)) if (1..=38).contains(&p) => DataType::Decimal128(p, s),
                    _ => {
                        return Err(Error::new(InvalidTypeParameter::new(ty, other).decimal_precision()));
                    }
                }
            } else if let Some(length) = other.strip_prefix("fixed[").and_then(|r| r.strip_suffix(']')) {
                match length.parse::<i32>() {
                    Ok(l) if l >= 1 => DataType::FixedSizeBinary(l),
                    _ => {
                        return Err(Error::new(InvalidTypeParameter::new(ty, other).fixed_length()));
                    }
                }
            } else {
                return Err(Error::new(UnsupportedType::new(ty, other)));
            }
        }
    })
}

/// The fields of a new table from an Arrow schema, the reverse of [`arrow_schema`]: ids drawn from 1 in the order
/// the fields appear, depth first (a struct's children, a list's element, a map's key and value after their
/// parent). Arrow types the specification has no type for are refused by name; cast them first.
pub fn spec_fields(schema: &Schema) -> Result<Vec<Field>> {
    fields_of(schema, false)
}

/// The fields of a new table whose files exist already: each field that carries a Parquet field id takes it, so that
/// the files read by their own ids (ENG-3, step 1); the others draw theirs as [`spec_fields`] does, past those taken.
/// The schema's ids are unique, as register finds them.
pub fn spec_fields_keeping_ids(schema: &Schema) -> Result<Vec<Field>> {
    fields_of(schema, true)
}

/// The ids of a new table's fields: their own, when kept, else the next not taken.
struct Ids {
    next: i32,
    taken: HashSet<i32>,
    keep: bool,
}

impl Ids {
    fn draw(&mut self, own: Option<i32>) -> i32 {
        if let Some(id) = own.filter(|_| self.keep) {
            return id;
        }
        while self.taken.contains(&self.next) {
            self.next += 1;
        }
        self.next += 1;
        self.next - 1
    }
}

/// A field's Parquet field id, if it carries one.
pub fn own_id(field: &ArrowField) -> Option<i32> {
    field.metadata().get(FIELD_ID).and_then(|id| id.parse().ok())
}

/// The children of a nested field as the specification names them: a struct's by name, a list's `element`, a map's
/// `key` and `value`; none for a primitive or a map that is not one.
pub fn children_of(ty: &DataType) -> Vec<(String, &ArrowField)> {
    match ty {
        DataType::Struct(fs) => fs.iter().map(|f| (f.name().clone(), f.as_ref())).collect(),
        DataType::List(e) | DataType::LargeList(e) => vec![("element".into(), e.as_ref())],
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => {
                vec![("key".into(), kv[0].as_ref()), ("value".into(), kv[1].as_ref())]
            }
            _ => vec![],
        },
        _ => vec![],
    }
}

fn fields_of(schema: &Schema, keep: bool) -> Result<Vec<Field>> {
    let mut taken = HashSet::new();
    if keep {
        let mut stack: Vec<&ArrowField> = schema.fields().iter().map(|f| f.as_ref()).collect();
        while let Some(f) = stack.pop() {
            taken.extend(own_id(f));
            stack.extend(children_of(f.data_type()).into_iter().map(|(_, c)| c));
        }
    }
    let mut ids = Ids { next: 1, taken, keep };
    let mut fields = Vec::new();
    for (i, f) in schema.fields().iter().enumerate() {
        add_field(&mut fields, &mut ids, None, i as i32 + 1, f.name(), f)?;
    }
    Ok(fields)
}

fn add_field(
    out: &mut Vec<Field>,
    ids: &mut Ids,
    parent: Option<i32>,
    position: i32,
    name: &str,
    field: &ArrowField,
) -> Result<()> {
    let (ty, nullable) = (field.data_type(), field.is_nullable());
    let id = ids.draw(own_id(field));
    let spec: String = match ty {
        DataType::Struct(_) => "struct".into(),
        DataType::List(_) | DataType::LargeList(_) => "list".into(),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => "map".into(),
            _ => {
                return Err(Error::new(InvalidArrowMapType::new(ty.to_string(), name)));
            }
        },
        primitive => spec_type(primitive).map_err(|e| {
            Error::new(
                UnsupportedArrowType::new(ty.to_string())
                    .column(name)
                    .cause(Cause::of(e)),
            )
        })?,
    };
    let map = spec == "map";
    out.push(Field {
        field_id: id,
        parent_field_id: parent,
        position,
        name: name.to_string(),
        ty: spec,
        required: !nullable,
        doc: None,
        initial_default: None,
        write_default: None,
    });
    for (i, (child, field)) in children_of(ty).into_iter().enumerate() {
        // A map's key is required, whatever the Arrow field says.
        let key = (map && i == 0).then(|| field.clone().with_nullable(false));
        add_field(out, ids, Some(id), i as i32 + 1, &child, key.as_ref().unwrap_or(field))?;
    }
    Ok(())
}

/// The type of the specification of a primitive Arrow type.
pub fn spec_type(ty: &DataType) -> Result<String> {
    Ok(match ty {
        DataType::Null => "unknown".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Int32 => "int".into(),
        DataType::Int64 => "long".into(),
        DataType::Float32 => "float".into(),
        DataType::Float64 => "double".into(),
        DataType::Date32 => "date".into(),
        DataType::Time64(TimeUnit::Microsecond) => "time".into(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp".into(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => "timestamptz".into(),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => "timestamp_ns".into(),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => "timestamptz_ns".into(),
        DataType::Utf8 | DataType::LargeUtf8 => "string".into(),
        DataType::Binary | DataType::LargeBinary => "binary".into(),
        DataType::FixedSizeBinary(n) => format!("fixed[{n}]"),
        DataType::Decimal128(p, s) if *s >= 0 => format!("decimal({p},{s})"),
        other => {
            return Err(Error::new(
                UnsupportedArrowType::new(ty.to_string()).value(other.to_string()),
            ));
        }
    })
}

/// The two parameters of `prefix<a>,<b>suffix`, trimmed.
fn parameters<'a>(ty: &'a str, prefix: &str, suffix: &str) -> Option<(&'a str, &'a str)> {
    let (a, b) = ty.strip_prefix(prefix)?.strip_suffix(suffix)?.split_once(',')?;
    Some((a.trim(), b.trim()))
}

/// The same array under `ty`, which must be the same physical type: only names, ids, nullability and a timestamp's
/// zone may differ, and nested fields are retyped in turn.
pub(crate) fn retype(array: &ArrayRef, ty: &DataType) -> std::result::Result<ArrayRef, ArrowError> {
    if !same_layout(array.data_type(), ty) {
        return Err(ArrowError::SchemaError(format!("{} is not {ty}", array.data_type())));
    }
    let data = array.to_data();
    let children = match ty {
        DataType::Struct(fields) => {
            let s = array.as_struct();
            fields
                .iter()
                .zip(s.columns())
                .map(|(f, c)| retype(c, f.data_type()).map(|a| a.to_data()))
                .collect::<std::result::Result<Vec<_>, _>>()?
        }
        DataType::List(element) => vec![retype(array.as_list::<i32>().values(), element.data_type())?.to_data()],
        DataType::Map(entries, _) => {
            let m = array.as_map();
            let entries_array: ArrayRef = Arc::new(m.entries().clone());
            vec![retype(&entries_array, entries.data_type())?.to_data()]
        }
        _ => data.child_data().to_vec(),
    };
    let data = data.into_builder().data_type(ty.clone()).child_data(children).build()?;
    Ok(make_array(data))
}

fn same_layout(a: &DataType, b: &DataType) -> bool {
    use DataType::*;
    match (a, b) {
        (Timestamp(u, x), Timestamp(v, y)) => u == v && x.is_some() == y.is_some(),
        (Struct(f), Struct(g)) => {
            f.len() == g.len() && f.iter().zip(g).all(|(f, g)| same_layout(f.data_type(), g.data_type()))
        }
        (List(e), List(f)) => same_layout(e.data_type(), f.data_type()),
        (Map(e, _), Map(f, _)) => same_layout(e.data_type(), f.data_type()),
        (a, b) => a == b,
    }
}

#[cfg(test)]
mod tests {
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

    fn id(f: &ArrowField) -> &str {
        f.metadata()[FIELD_ID].as_str()
    }

    #[test]
    fn arrow_primitive_types() {
        let cases = [
            ("unknown", DataType::Null),
            ("boolean", DataType::Boolean),
            ("int", DataType::Int32),
            ("long", DataType::Int64),
            ("float", DataType::Float32),
            ("double", DataType::Float64),
            ("date", DataType::Date32),
            ("time", DataType::Time64(TimeUnit::Microsecond)),
            ("timestamp", DataType::Timestamp(TimeUnit::Microsecond, None)),
            (
                "timestamptz",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            ),
            ("timestamp_ns", DataType::Timestamp(TimeUnit::Nanosecond, None)),
            (
                "timestamptz_ns",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            ),
            ("string", DataType::Utf8),
            ("uuid", DataType::FixedSizeBinary(16)),
            ("binary", DataType::Binary),
            ("decimal(38,10)", DataType::Decimal128(38, 10)),
            ("decimal(1,0)", DataType::Decimal128(1, 0)),
            ("fixed[3]", DataType::FixedSizeBinary(3)),
        ];
        for (ty, want) in cases {
            assert_eq!(arrow_type(ty).unwrap(), want, "{ty}");
        }
    }

    #[test]
    fn unsupported_types_refused() {
        for (ty, condition) in [
            ("variant", "UNSUPPORTED_TYPE"),
            ("geometry", "UNSUPPORTED_TYPE"),
            ("geography", "UNSUPPORTED_TYPE"),
            ("decimal(39,0)", "INVALID_TYPE_PARAMETER.DECIMAL_PRECISION"),
            ("decimal(0,0)", "INVALID_TYPE_PARAMETER.DECIMAL_PRECISION"),
            ("fixed[0]", "INVALID_TYPE_PARAMETER.FIXED_LENGTH"),
            ("nonsense", "UNSUPPORTED_TYPE"),
        ] {
            let refused = arrow_type(ty).unwrap_err();
            let report = &refused;
            assert_eq!(report.condition().name(), condition, "{ty}");
            assert_eq!(report.param("type").as_deref(), Some(ty));
        }
    }

    #[test]
    fn nested_field_metadata() {
        let fields = [
            field(1, None, 1, "k", "long", true),
            field(2, None, 2, "s", "struct", false),
            field(3, Some(2), 2, "y", "string", true),
            field(9, Some(2), 1, "x", "int", false),
            field(4, None, 3, "tags", "list", false),
            field(5, Some(4), 1, "element", "string", true),
            field(6, None, 4, "m", "map", false),
            field(7, Some(6), 1, "key", "string", true),
            field(8, Some(6), 2, "value", "double", false),
        ];
        let schema = arrow_schema(&fields).unwrap();
        let top: Vec<(&str, &str, bool)> = schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), id(f), f.is_nullable()))
            .collect();
        assert_eq!(
            top,
            [
                ("k", "1", false),
                ("s", "2", true),
                ("tags", "4", true),
                ("m", "6", true)
            ]
        );

        let DataType::Struct(inner) = schema.field(1).data_type() else {
            panic!("a struct")
        };
        let inner: Vec<(&str, &str, bool)> = inner
            .iter()
            .map(|f| (f.name().as_str(), id(f), f.is_nullable()))
            .collect();
        assert_eq!(inner, [("x", "9", true), ("y", "3", false)]);

        let DataType::List(element) = schema.field(2).data_type() else {
            panic!("a list")
        };
        assert_eq!(
            (element.name().as_str(), id(element), element.is_nullable()),
            ("element", "5", false)
        );

        let DataType::Map(entries, sorted) = schema.field(3).data_type() else {
            panic!("a map")
        };
        assert!(!sorted && !entries.is_nullable());
        let DataType::Struct(kv) = entries.data_type() else {
            panic!("map entries")
        };
        let kv: Vec<(&str, &str, bool, &DataType)> = kv
            .iter()
            .map(|f| (f.name().as_str(), id(f), f.is_nullable(), f.data_type()))
            .collect();
        assert_eq!(
            kv,
            [
                ("key", "7", false, &DataType::Utf8),
                ("value", "8", true, &DataType::Float64)
            ]
        );
    }

    #[test]
    fn arrow_schema_round_trip() {
        let fields = [
            field(1, None, 1, "k", "long", true),
            field(2, None, 2, "s", "struct", false),
            field(3, Some(2), 1, "x", "int", false),
            field(4, Some(2), 2, "y", "string", true),
            field(5, None, 3, "tags", "list", false),
            field(6, Some(5), 1, "element", "string", true),
            field(7, None, 4, "m", "map", false),
            field(8, Some(7), 1, "key", "string", true),
            field(9, Some(7), 2, "value", "decimal(10,2)", false),
            field(10, None, 5, "at", "timestamptz", false),
        ];
        let schema = arrow_schema(&fields).unwrap();
        assert_eq!(spec_fields(&schema).unwrap(), fields);
    }

    #[test]
    fn unsupported_arrow_types_refused() {
        for ty in [
            DataType::UInt64,
            DataType::Int16,
            DataType::Utf8View,
            DataType::Time32(TimeUnit::Millisecond),
        ] {
            let schema = Schema::new(vec![ArrowField::new("c", ty.clone(), true)]);
            let refused = spec_fields(&schema).unwrap_err();
            let report = &refused;
            assert_eq!(report.condition().name(), "UNSUPPORTED_ARROW_TYPE", "{ty}");
            assert_eq!(report.param("column").as_deref(), Some("c"), "{ty}");
        }
    }

    #[test]
    fn list_without_element_refused() {
        let fields = [field(4, None, 1, "tags", "list", false)];
        let refused = arrow_schema(&fields).unwrap_err();
        let report = &refused;
        assert_eq!(report.condition().name(), "INTERNAL_ERROR_LAKE.MISSING_NESTED_FIELD");
        assert_eq!(report.param("engine_type").as_deref(), Some("list"));
    }
}
