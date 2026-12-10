//! `metalake retain`: what a lake keeps, a policy declared once, which `maintain` then acts on. With none, a ref keeps
//! every snapshot (RET-1), and nothing is ever taken away.

use metalake_client::Retention;
use serde_json::json;

use crate::args::Retain;
use crate::out::Out;
use metalake_client::Error;
use metalake_client::Lake;
use metalake_errors::InvalidRetentionScope;

pub async fn run(args: &Retain, lake: &Lake, out: &Out) -> Result<(), Error> {
    let criteria = args.max_age.is_some() || args.min_snapshots.is_some() || args.min_seq.is_some();
    if args.on.is_some() && !criteria {
        let mut scope = InvalidRetentionScope::new().missing_criterion();
        scope.retention = args.grace;
        return Err(Error::condition(scope));
    }
    if args.on.is_none() && (criteria || args.grace.is_none()) {
        let mut scope = InvalidRetentionScope::new().missing_ref();
        scope.retention = args.max_age.or(args.grace);
        return Err(Error::condition(scope));
    }

    if let Some(grace) = args.grace {
        lake.set_grace(grace).await?;
    }
    if let Some(name) = &args.on {
        let retention = Retention {
            min_seq: args.min_seq,
            max_age: args.max_age,
            min_snapshots: args.min_snapshots,
        };
        lake.retain(name, &retention).await?;
    }

    let seconds = |d: Option<std::time::Duration>| d.map(|d| d.as_secs());
    let set = json!({
        "ref": args.on,
        "max_age_seconds": seconds(args.max_age),
        "min_snapshots": args.min_snapshots,
        "min_seq": args.min_seq,
        "grace_seconds": seconds(args.grace),
    });
    let columns = ["ref", "max_age_seconds", "min_snapshots", "min_seq", "grace_seconds"];
    out.records(&columns, &[set]).await
}
