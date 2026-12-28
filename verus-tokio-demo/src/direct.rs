//! Verus can also check `async fn`s directly. The Tokio call is wrapped, and its `ensures` is trusted.
use vstd::prelude::*;

verus! {

/// TRUSTED: Verus doesn't look inside.
#[verifier::external_body]
async fn read_len(limit: usize) -> (n: usize)
    ensures n <= limit,
{
    tokio::task::yield_now().await;
    limit / 2
}

pub async fn remaining(limit: usize) -> (left: usize)
    ensures left <= limit,
{
    let n = read_len(limit).await;
    limit - n // no underflow, by the wrapper's contract
}

} // verus!
