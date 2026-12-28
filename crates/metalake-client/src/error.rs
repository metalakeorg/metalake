use metalake_errors_transport::report::Report;

pub type Result<T> = std::result::Result<T, Report>;

pub type Error = Report;
