pub use metalake_pg::records::{FileAdd, FileRef, TableExpect, VectorSet};
use uuid::Uuid;

pub fn encode_long(v: i64) -> Vec<u8> {
    ((v as u64) ^ (1 << 63)).to_be_bytes().to_vec()
}

pub fn stored_file(table_id: Uuid, path: String, records: i64, field: i32, lo: i64, hi: i64) -> FileAdd {
    FileAdd {
        table_id,
        file_id: None,
        path: Some(path),
        spec_id: 0,
        partition: serde_json::json!([]),
        sort_order_id: None,
        record_count: records,
        file_size: 1_000_000,
        footer_size: 10_000,
        first_row_id: None,
        stat_field_ids: vec![field],
        lower: vec![Some(encode_long(lo))],
        upper: vec![Some(encode_long(hi))],
        null_count: vec![Some(0)],
        nan_count: vec![None],
        value_count: None,
        content: None,
        footer: None,
    }
}
