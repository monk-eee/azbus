//! The `BrokerProperties` header, which holds the message properties of the HTTP data plane.
//!
//! Like Azure, reading ignores names it doesn't know and those only the server sets, such as
//! `SequenceNumber`, so a client can send a received header on. A value it can't use is an error.

use crate::atompub_xml::civil_from_days;
use crate::wire::{NewMessage, ServiceBusError};
use axum::http::HeaderMap;
use azuniverse_clock::{parse_instant, to_unix_millis};
use serde_json::{Map, Value as JsonValue};

const DAY_MS: i64 = 86_400_000;
/// 1 January 1970 was a Thursday.
const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// Applies the header to `msg`.
///
/// # Errors
///
/// Returns [`ServiceBusError::InvalidArgument`], which names the property.
pub(crate) fn read(headers: &HeaderMap, msg: &mut NewMessage) -> Result<(), ServiceBusError> {
    let mut values = headers.get_all("brokerproperties").iter();
    let Some(raw) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(invalid("send only one BrokerProperties header"));
    }
    let properties: Map<String, JsonValue> = serde_json::from_slice(raw.as_bytes())
        .map_err(|err| invalid(&format!("BrokerProperties must be a JSON object: {err}")))?;
    let given = |name: &str| properties.get(name).filter(|value| !value.is_null());

    for (name, target) in [
        ("MessageId", &mut msg.message_id),
        ("CorrelationId", &mut msg.correlation_id),
        ("SessionId", &mut msg.session_id),
        ("PartitionKey", &mut msg.partition_key),
        ("Label", &mut msg.subject),
        ("To", &mut msg.to),
        ("ReplyTo", &mut msg.reply_to),
        ("ReplyToSessionId", &mut msg.reply_to_session_id),
        ("ContentType", &mut msg.content_type),
    ] {
        if let Some(value) = given(name) {
            let text = value
                .as_str()
                .ok_or_else(|| invalid(&format!("{name} must be a string")))?;
            *target = Some(text.to_owned());
        }
    }
    if let Some(value) = given("TimeToLive") {
        let seconds = value
            .as_f64()
            .filter(|seconds| *seconds > 0.0)
            .ok_or_else(|| invalid("TimeToLive must be a number of seconds above 0"))?;
        // Saturates: a longer time than fits means "never".
        #[allow(clippy::cast_possible_truncation)]
        let ms = (seconds * 1_000.0) as i64;
        msg.ttl_ms = Some(ms.max(1).unsigned_abs());
    }
    if let Some(value) = given("ScheduledEnqueueTimeUtc") {
        let at = value.as_str().and_then(parse_time).ok_or_else(|| {
            invalid(
                "ScheduledEnqueueTimeUtc must be a valid UTC date such as \
                 \"Sun, 06 Nov 2033 08:49:37 GMT\" or \"2033-11-06T08:49:37Z\"",
            )
        })?;
        msg.scheduled_enqueue_ms = Some(at);
    }
    Ok(())
}

fn invalid(detail: &str) -> ServiceBusError {
    ServiceBusError::InvalidArgument(detail.to_owned())
}

/// Azure documents the HTTP date. The other times that Azbus returns are RFC 3339.
fn parse_time(text: &str) -> Option<i64> {
    parse_instant(text)
        .ok()
        .map(to_unix_millis)
        .or_else(|| parse_http_date(text))
}

fn parse_http_date(text: &str) -> Option<i64> {
    let (weekday, rest) = text.split_once(", ")?;
    let parts: Vec<&str> = rest.split(' ').collect();
    let [day, month, year, time, "GMT"] = parts[..] else {
        return None;
    };
    let month = MONTHS.iter().position(|name| *name == month)? + 1;
    let at = parse_instant(&format!("{year}-{month:02}-{day}T{time}Z")).ok()?;
    let at = to_unix_millis(at);
    (weekday == weekday_of(at)).then_some(at)
}

pub(crate) fn format_http_date(ms: i64) -> String {
    let (year, month, day) = civil_from_days(ms.div_euclid(DAY_MS));
    let month = month
        .checked_sub(1)
        .and_then(|index| MONTHS.get(index as usize))
        .unwrap_or(&MONTHS[0]);
    let second = ms.rem_euclid(DAY_MS) / 1_000;
    format!(
        "{}, {day:02} {month} {year:04} {:02}:{:02}:{:02} GMT",
        weekday_of(ms),
        second / 3_600,
        second % 3_600 / 60,
        second % 60
    )
}

fn weekday_of(ms: i64) -> &'static str {
    let index = ms.div_euclid(DAY_MS).rem_euclid(7);
    WEEKDAYS[usize::try_from(index).unwrap_or(0)]
}
