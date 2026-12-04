pub mod commit;
pub mod create;
pub mod ddl;
pub mod files;
pub mod schema;
pub mod update;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    Invalid(String),
    Conflict(String),
    ReadOnly(String),
}

pub fn writable(on: &metalake::Ref) -> Result<(), Refused> {
    match on.kind() {
        "tag" => Err(Refused::ReadOnly(format!(
            "{} is a tag, which no commit moves: connect to a branch to write",
            on.name()
        ))),
        _ => Ok(()),
    }
}

#[derive(Debug)]
pub enum ApplyError {
    Refused(Refused),
    Core(metalake::Error),
}

impl From<Refused> for ApplyError {
    fn from(refused: Refused) -> Self {
        Self::Refused(refused)
    }
}

impl From<metalake::Error> for ApplyError {
    fn from(error: metalake::Error) -> Self {
        Self::Core(error)
    }
}
