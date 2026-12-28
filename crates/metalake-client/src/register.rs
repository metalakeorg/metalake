use metalake::register::{self, BATCH, Register, RegisterSchema, Report, SchemaReport};
use metalake_errors::InvalidRegisterPartitionField;

use crate::{Error, Lake, Result};

#[derive(Debug, Clone, Default)]
pub struct RegisterRequest {
    pub source: Option<String>,
    pub table: String,
    pub partition: Vec<(String, String)>,
    pub adopt: bool,
    pub location: Option<String>,
    pub check: bool,
    pub on: Option<String>,
}

impl RegisterRequest {
    pub fn partition_column(text: &str) -> Result<(String, String)> {
        let (column, ty) = text
            .split_once(':')
            .filter(|(c, t)| !c.is_empty() && !t.is_empty())
            .ok_or_else(|| Error::new(InvalidRegisterPartitionField::new(text).value(text).malformed()))?;
        Ok((column.to_string(), ty.to_lowercase()))
    }
}

#[derive(Debug, Clone, Default)]
pub struct RegisterSchemaRequest {
    pub source: String,
    pub schema: String,
    pub adopt: bool,
    pub check: bool,
    pub on: Option<String>,
}

impl Lake {
    pub async fn register_schema(&self, request: &RegisterSchemaRequest) -> Result<SchemaReport> {
        let on = self
            .catalog
            .branch(request.on.as_deref().unwrap_or(crate::MAIN))
            .await?;
        let path = crate::TablePath::parse_on(&format!("{}.t", request.schema), on.name())?;
        let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
        let register = RegisterSchema {
            source: &request.source,
            namespace: &namespace,
            adopt: request.adopt,
            check: request.check,
            batch: BATCH,
        };
        register::register_schema(&on, &self.storage()?, &register).await
    }

    pub async fn register(&self, request: &RegisterRequest) -> Result<Report> {
        let on = self
            .catalog
            .branch(request.on.as_deref().unwrap_or(crate::MAIN))
            .await?;
        let path = crate::TablePath::parse_on(&request.table, on.name())?;
        let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
        let partition: Vec<(&str, &str)> = request
            .partition
            .iter()
            .map(|(column, ty)| (column.as_str(), ty.as_str()))
            .collect();
        let register = Register {
            source: request.source.as_deref(),
            namespace: &namespace,
            name: &path.name,
            partition,
            adopt: request.adopt,
            location: request.location.clone(),
            check: request.check,
            batch: BATCH,
        };
        register::register(&on, &self.storage()?, &register).await
    }
}
