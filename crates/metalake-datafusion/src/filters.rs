//! What of a query's filters Postgres can use: a range on each top-level column they compare with a literal (STA-10).
//! Every filter stays with DataFusion, which applies it again; this only leaves files out of the plan, so a filter it
//! does not understand costs files and nothing else, and a range is given only if no row outside it can match.

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use metalake::partition::Scalar;
use metalake::{Result, Scan, Table};

/// The range the filters set on one column, its ends inclusive.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Range<'a> {
    column: &'a str,
    lo: Option<Scalar<'a>>,
    hi: Option<Scalar<'a>>,
}

/// `scan`, with the range `filters` set on each column of `table`.
pub(crate) fn pruned(scan: Scan, table: &Table, filters: &[Expr]) -> Result<Scan> {
    let column_type = |column: &str| Some(table.schema().field_with_name(column).ok()?.data_type().clone());
    ranges(filters, column_type)
        .into_iter()
        .try_fold(scan, |scan, Range { column, lo, hi }| scan.filter(column, lo, hi))
}

/// The range `filters` set on each column, in the order they name them. `column_type` is the type of a top-level column.
fn ranges(filters: &[Expr], column_type: impl Fn(&str) -> Option<DataType>) -> Vec<Range<'_>> {
    let mut ranges: Vec<(DataType, Range<'_>)> = Vec::new();
    for filter in filters {
        let Some((column, op, value)) = comparison(filter) else {
            continue;
        };
        let Some(ty) = column_type(column) else {
            continue;
        };
        let Some((lo, hi)) = ends(op, value, &ty) else {
            continue;
        };
        let at = ranges.iter().position(|(_, r)| r.column == column).unwrap_or_else(|| {
            let (lo, hi) = (None, None);
            ranges.push((ty, Range { column, lo, hi }));
            ranges.len() - 1
        });
        let range = &mut ranges[at].1;
        if op == Operator::Eq {
            (range.lo, range.hi) = (lo, hi);
        } else {
            (range.lo, range.hi) = (range.lo.or(lo), range.hi.or(hi));
        }
    }
    ranges
        .into_iter()
        // A NaN is never a bound (STA-6), and DataFusion orders it beyond every number: a file whose bounds are below
        // `x > 5` may hold one that matches. Only a range closed at both ends leaves every NaN out.
        .filter(|(ty, r)| !is_float(ty) || (r.lo.is_some() && r.hi.is_some()))
        .map(|(_, r)| r)
        .collect()
}

/// The comparison `filter` makes of a column with a literal, as `column <operator> value`.
fn comparison(filter: &Expr) -> Option<(&str, Operator, &ScalarValue)> {
    const TRUE: &ScalarValue = &ScalarValue::Boolean(Some(true));
    const FALSE: &ScalarValue = &ScalarValue::Boolean(Some(false));
    match filter {
        // DataFusion's simplifier has put the column on the left, and an equality with a boolean as the column itself.
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match (left.as_ref(), right.as_ref()) {
            (Expr::Column(column), Expr::Literal(value, _)) => Some((&column.name, *op, value)),
            _ => None,
        },
        Expr::Column(column) => Some((&column.name, Operator::Eq, TRUE)),
        Expr::Not(inner) => match inner.as_ref() {
            Expr::Column(column) => Some((&column.name, Operator::Eq, FALSE)),
            _ => None,
        },
        _ => None,
    }
}

type Ends<'a> = (Option<Scalar<'a>>, Option<Scalar<'a>>);

/// The ends that `<op> value` sets on a column of type `ty`.
fn ends<'a>(op: Operator, value: &'a ScalarValue, ty: &DataType) -> Option<Ends<'a>> {
    let value = scalar(value, ty)?;
    // DataFusion takes the two zeros as equal, and a bound orders them (STA-5): an end of zero takes both in.
    let (lo, hi) = match value {
        Scalar::Double(0.0) => (Scalar::Double(-0.0), Scalar::Double(0.0)),
        value => (value, value),
    };
    match op {
        Operator::Eq => Some((Some(lo), Some(hi))),
        Operator::Gt | Operator::GtEq => Some((Some(lo), None)),
        Operator::Lt | Operator::LtEq => Some((None, Some(hi))),
        _ => None,
    }
}

/// `value` in the unit of a column of type `ty`, which has it exactly: none for a literal of another type, unit or scale,
/// a null or a NaN.
fn scalar<'a>(value: &'a ScalarValue, ty: &DataType) -> Option<Scalar<'a>> {
    use ScalarValue as V;
    Some(match (ty, value) {
        (DataType::Boolean, V::Boolean(Some(v))) => Scalar::Boolean(*v),
        (DataType::Int32 | DataType::Int64, V::Int8(Some(v))) => Scalar::Long(i64::from(*v)),
        (DataType::Int32 | DataType::Int64, V::Int16(Some(v))) => Scalar::Long(i64::from(*v)),
        (DataType::Int32 | DataType::Int64, V::Int32(Some(v))) => Scalar::Long(i64::from(*v)),
        (DataType::Int32 | DataType::Int64, V::Int64(Some(v))) => Scalar::Long(*v),
        (DataType::Date32, V::Date32(Some(v))) => Scalar::Long(i64::from(*v)),
        (DataType::Time64(TimeUnit::Microsecond), V::Time64Microsecond(Some(v))) => Scalar::Long(*v),
        // With a zone both are instants in UTC, whichever zone each is shown in.
        (DataType::Timestamp(TimeUnit::Microsecond, zone), V::TimestampMicrosecond(Some(v), of))
        | (DataType::Timestamp(TimeUnit::Nanosecond, zone), V::TimestampNanosecond(Some(v), of))
            if zone.is_some() == of.is_some() =>
        {
            Scalar::Long(*v)
        }
        (DataType::Float32 | DataType::Float64, V::Float32(Some(v))) if !v.is_nan() => Scalar::Double(f64::from(*v)),
        (DataType::Float64, V::Float64(Some(v))) if !v.is_nan() => Scalar::Double(*v),
        (DataType::Decimal128(_, scale), V::Decimal128(Some(v), _, of)) if scale == of => Scalar::Decimal(*v),
        (DataType::Utf8, V::Utf8(Some(v)) | V::Utf8View(Some(v)) | V::LargeUtf8(Some(v))) => Scalar::String(v),
        (DataType::Binary, V::Binary(Some(v)) | V::BinaryView(Some(v)) | V::LargeBinary(Some(v))) => Scalar::Bytes(v),
        (DataType::FixedSizeBinary(size), V::FixedSizeBinary(of, Some(v))) if size == of => Scalar::Bytes(v),
        _ => return None,
    })
}

fn is_float(ty: &DataType) -> bool {
    matches!(ty, DataType::Float32 | DataType::Float64)
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::{col, lit, not};

    use super::*;

    fn types(column: &str) -> Option<DataType> {
        Some(match column {
            "k" | "n" => DataType::Int64,
            "x" => DataType::Float64,
            "flag" => DataType::Boolean,
            "day" => DataType::Date32,
            _ => return None,
        })
    }

    #[test]
    fn a_range_for_each_column() {
        let filters = [
            col("k").gt(lit(1i64)),
            not(col("flag")),
            col("other").eq(lit(1i64)),
            col("x").gt(lit(1.0)),
            col("k").lt_eq(lit(9i64)),
            col("n").eq(lit(5i64)),
        ];
        let range = |column, lo, hi| Range { column, lo, hi };
        let (no, five) = (Some(Scalar::Boolean(false)), Some(Scalar::Long(5)));
        assert_eq!(
            ranges(&filters, types),
            [
                range("k", Some(Scalar::Long(1)), Some(Scalar::Long(9))),
                range("flag", no, no),
                range("n", five, five),
            ]
        );
    }

    #[test]
    fn float_ranges_keep_nan_and_zeros() {
        assert_eq!(ranges(&[col("x").gt(lit(5.0))], types), []);
        assert_eq!(ranges(&[col("x").lt(lit(5.0))], types), []);
        assert_eq!(ranges(&[col("x").gt(lit(5.0)), col("x").lt(lit(f64::NAN))], types), []);
        let zero = [col("x").eq(lit(0.0))];
        let Some(Scalar::Double(lo)) = ranges(&zero, types)[0].lo else {
            panic!("a range")
        };
        let Some(Scalar::Double(hi)) = ranges(&zero, types)[0].hi else {
            panic!("a range")
        };
        assert!(lo.is_sign_negative() && hi.is_sign_positive());
    }

    #[test]
    fn literal_of_another_unit_or_scale_is_none() {
        let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
        let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let value = ScalarValue::TimestampMicrosecond(Some(7), None);
        assert_eq!(scalar(&value, &micros), Some(Scalar::Long(7)));
        assert_eq!(scalar(&value, &zoned), None);
        assert_eq!(scalar(&ScalarValue::TimestampNanosecond(Some(7), None), &micros), None);
        let decimal = ScalarValue::Decimal128(Some(150), 10, 2);
        assert_eq!(
            scalar(&decimal, &DataType::Decimal128(12, 2)),
            Some(Scalar::Decimal(150))
        );
        assert_eq!(scalar(&decimal, &DataType::Decimal128(12, 3)), None);
        assert_eq!(scalar(&ScalarValue::Int64(Some(1)), &DataType::Date32), None);
        assert_eq!(scalar(&ScalarValue::Int64(None), &DataType::Int64), None);
    }
}
