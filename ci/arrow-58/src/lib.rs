use arrow_schema::SchemaRef;

pub fn schema(stream: &metalake::TableStream) -> SchemaRef {
    stream.schema().clone()
}
