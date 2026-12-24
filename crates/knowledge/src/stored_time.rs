//! An instant that the database holds, in the one form that the contracts accept on a wire.

use ratatoskr_identifiers::WireTimestamp;

/// Renders the Unix time in microseconds, which is the precision of `timestamptz`. A query reads it
/// as `(extract(epoch from t) * 1000000)::bigint`.
///
/// The text that SQL can format has six digits always, and [`WireTimestamp`] refuses a fraction
/// that ends in zero.
pub(crate) fn wire_time(microseconds: i64) -> Option<WireTimestamp> {
    jiff::Timestamp::from_microsecond(microseconds)
        .ok()
        .map(WireTimestamp::from_jiff)
}
