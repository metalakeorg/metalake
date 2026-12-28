use metalake_errors_transport::report::Report;
pub mod commit;
pub mod create;
pub mod ddl;
pub mod files;
pub mod schema;
pub mod update;

pub type Refused = Report;

pub fn writable(on: &metalake::Ref) -> Result<(), Refused> {
    match on.kind() {
        "tag" => Err(Refused::new(metalake_errors::IcebergRefReadOnly::new(on.name()))),
        _ => Ok(()),
    }
}

pub type ApplyError = Report;
