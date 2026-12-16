//! Going on after the catalog's Postgres goes away, as while a managed one fails over. A call that was not sent waits
//! for a connection ([`Catalog::session`](crate::Catalog)). One that was sent and lost its connection may have taken
//! effect: it is repeated here if that changes nothing, as a read, and a commit by its key
//! ([`Transaction::commit`](crate::Transaction::commit)).

use crate::error::Error;

/// Whether the connection was lost before the answer.
pub(crate) fn lost(e: &Error) -> bool {
    e.is("POSTGRES_CONNECTION_LOST")
}

/// Runs `$call` on a session of `$catalog`, and again on another while its connection is lost and the catalog's window
/// for recovery lasts. `$call` is the body of an async block, which takes the session, and repeating it must change
/// nothing. A macro, since a function given an async closure answers a future that is not `Send`, which an engine's
/// operator needs.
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
