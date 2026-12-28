use metalake_errors_transport::report::Report;

pub type Error = Report;

pub type Result<T, E = Report> = std::result::Result<T, E>;
