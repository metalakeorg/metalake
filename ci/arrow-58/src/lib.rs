//! Compiles only if the core uses Arrow 58 types.

use arrow_schema::SchemaRef;

pub fn schema(stream: &metalake::TableStream) -> SchemaRef {
    stream.schema().clone()
}
