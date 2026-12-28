use crate::error::Error;

pub(crate) fn lost(e: &Error) -> bool {
    e.is("POSTGRES_CONNECTION_LOST")
}

macro_rules! repeat {
    ($catalog:expr, $session:ident => $call:expr) => {{
        let catalog: &$crate::Catalog = &$catalog;
        let mut window = catalog.window();
        loop {
            let $session = match catalog.session_within(&window).await {
                Ok(session) => session,
                Err(e) => break Err(e),
            };
            let answer: $crate::Result<_> = async { $call }.await;
            match answer {
                Err(e) if $crate::recovery::lost(&e) && window.again().await => {}
                answer => break answer,
            }
        }
    }};
}
pub(crate) use repeat;
