use metalake_ballista::serve::{SchedulerSettings, run_scheduler};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let run = async { run_scheduler(SchedulerSettings::from_env()?).await };
    match run.await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            log::error!("metalake-scheduler: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
