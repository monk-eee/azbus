//! Pure-Rust Azure Service Bus AtomPub XML parser and serializer (`api-version=2021-05` / `2017-04`).

use crate::store_admin::{
    MessageCountDetails, QueueRecord, RuleRecord, SubscriptionRecord, TopicRecord,
};
use crate::wire::{
    CorrelationFilterSpec, EntityName, PropertyValue, QueueConfig, RuleConfig, RuleFilterSpec,
    ServiceBusError, SubscriptionConfig, TopicConfig,
};
use std::collections::BTreeMap;
use std::fmt::Write as _;

const ATOM_NS: &str = "http://www.w3.org/2005/Atom";
const SB_NS: &str = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
const SB_COUNTS_NS: &str = "http://schemas.microsoft.com/netservices/2011/06/servicebus";
const XSI_NS: &str = "http://www.w3.org/2001/XMLSchema-instance";

/// Formats Unix milliseconds as an RFC 3339 / ISO-8601 UTC timestamp (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
pub fn format_iso8601_utc(ms: i64) -> String {
    let secs = ms.div_euclid(1_000);
    let millis = ms.rem_euclid(1_000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Howard Hinnant's civil-from-days conversion from Unix epoch days (`1970-01-01` = 0).
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = u64::try_from(z - era * 146_097).unwrap_or(0);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = i64::try_from(yoe).unwrap_or(0) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (
        year,
        u32::try_from(m).unwrap_or(1),
        u32::try_from(d).unwrap_or(1),
    )
}

/// Formats milliseconds as an ISO-8601 duration (`P...D` / `PT...H...M...S`).
pub fn format_iso8601_duration(ms: u64) -> String {
    if ms == 0 {
        return "PT0S".to_owned();
    }
    let total_secs = ms / 1_000;
    let rem_ms = ms % 1_000;
    let days = total_secs / 86_400;
    let rem = total_secs % 86_400;
    let hours = rem / 3_600;
    let minutes = (rem % 3_600) / 60;
    let seconds = rem % 60;

    let mut out = String::from("P");
    if days > 0 {
        let _ = write!(out, "{days}D");
    }
    if hours > 0 || minutes > 0 || seconds > 0 || rem_ms > 0 {
        out.push('T');
        if hours > 0 {
            let _ = write!(out, "{hours}H");
        }
        if minutes > 0 {
            let _ = write!(out, "{minutes}M");
        }
        if rem_ms > 0 {
            let _ = write!(out, "{seconds}.{rem_ms:03}S");
        } else if seconds > 0 {
            let _ = write!(out, "{seconds}S");
        }
    }
    out
}

/// Parses an ISO-8601 duration (`P[nD][T[nH][nM][n[.f]S]]`) into milliseconds.
///
/// Large durations such as .NET `TimeSpan.MaxValue` (`P10675199DT2H48M5.4775807S`)
/// saturate safely to `i64::MAX as u64 / 2`.
pub fn parse_iso8601_duration(raw: &str) -> Option<u64> {
    const MAX_SAFE_MS: u64 = (i64::MAX as u64) / 2;
    let s = raw.trim();
    let rest = s.strip_prefix('P')?;
    let mut in_time = false;
    let mut total_ms: u128 = 0;
    let mut num_buf = String::new();

    for ch in rest.chars() {
        if ch == 'T' {
            if !num_buf.is_empty() {
                return None;
            }
            in_time = true;
            continue;
        }
        if ch.is_ascii_digit() || ch == '.' {
            num_buf.push(ch);
            continue;
        }
        if num_buf.is_empty() {
            return None;
        }
        let add_ms: u128 = match (in_time, ch) {
            (false, 'D') => parse_whole_u128(&num_buf)?.saturating_mul(86_400_000),
            (true, 'H') => parse_whole_u128(&num_buf)?.saturating_mul(3_600_000),
            (true, 'M') => parse_whole_u128(&num_buf)?.saturating_mul(60_000),
            (true, 'S') => parse_seconds_to_ms(&num_buf)?,
            _ => return None,
        };
        total_ms = total_ms.saturating_add(add_ms);
        num_buf.clear();
    }
    if !num_buf.is_empty() {
        return None;
    }
    let clamped = total_ms.min(u128::from(MAX_SAFE_MS));
    u64::try_from(clamped).ok()
}

fn parse_whole_u128(s: &str) -> Option<u128> {
    if s.contains('.') {
        return None;
    }
    s.parse::<u128>().ok()
}

fn parse_seconds_to_ms(s: &str) -> Option<u128> {
    if let Some((whole, frac)) = s.split_once('.') {
        let secs = whole.parse::<u128>().ok()?;
        let mut frac_ms: u128 = 0;
        let mut scale: u128 = 100;
        for ch in frac.chars().take(3) {
            let digit = ch.to_digit(10)?;
            frac_ms += u128::from(digit) * scale;
            scale /= 10;
        }
        Some(secs.saturating_mul(1_000).saturating_add(frac_ms))
    } else {
        Some(s.parse::<u128>().ok()?.saturating_mul(1_000))
    }
}

/// Escapes special XML characters for safe element text and attribute output.
pub fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

/// Unescapes standard XML character entities.
pub fn xml_unescape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        rest = &rest[amp + 1..];
        let Some(semi) = rest.find(';') else {
            out.push('&');
            break;
        };
        let entity = &rest[..semi];
        match entity {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                if let Ok(cp) = u32::from_str_radix(&entity[2..], 16)
                    && let Some(c) = char::from_u32(cp)
                {
                    out.push(c);
                }
            }
            _ if entity.starts_with('#') => {
                if let Ok(cp) = entity[1..].parse::<u32>()
                    && let Some(c) = char::from_u32(cp)
                {
                    out.push(c);
                }
            }
            _ => {
                out.push('&');
                out.push_str(entity);
                out.push(';');
            }
        }
        rest = &rest[semi + 1..];
    }
    out.push_str(rest);
    out
}

/// Finds the first matching XML element `<[prefix:]tag ...>inner</[prefix:]tag>`, returning
/// `(attributes, inner_raw)`. Self-closing tags return `(attributes, "")`.
fn find_element<'a>(xml: &'a str, tag: &str) -> Option<(&'a str, &'a str)> {
    let mut offset = 0usize;
    while offset < xml.len() {
        let rel = xml[offset..].find('<')?;
        let start = offset + rel;
        let after_lt = &xml[start + 1..];
        if after_lt.starts_with('/') || after_lt.starts_with('!') || after_lt.starts_with('?') {
            offset = start + 1;
            continue;
        }
        let close_gt = after_lt.find('>')?;
        let open_inner = &after_lt[..close_gt];
        let self_closing = open_inner.ends_with('/');
        let header = open_inner.trim_end_matches('/').trim();
        let (raw_name, attrs) = match header.find(char::is_whitespace) {
            Some(i) => (&header[..i], header[i..].trim()),
            None => (header, ""),
        };
        let local_name = raw_name.rsplit_once(':').map_or(raw_name, |(_, l)| l);
        let content_start = start + 1 + close_gt + 1;
        if local_name == tag {
            if self_closing {
                return Some((attrs, ""));
            }
            let close_start = find_matching_close(xml, content_start, local_name)?;
            return Some((attrs, &xml[content_start..close_start]));
        }
        offset = content_start;
    }
    None
}

fn find_matching_close(xml: &str, mut offset: usize, tag: &str) -> Option<usize> {
    let mut depth: usize = 1;
    while offset < xml.len() {
        let rel = xml[offset..].find('<')?;
        let start = offset + rel;
        let after_lt = &xml[start + 1..];
        if after_lt.starts_with("!--") {
            let end = after_lt.find("-->")?;
            offset = start + 1 + end + 3;
            continue;
        }
        let close_gt = after_lt.find('>')?;
        let inner = after_lt[..close_gt].trim();
        if let Some(closing) = inner.strip_prefix('/') {
            let closing_name = closing.trim();
            let local = closing_name
                .rsplit_once(':')
                .map_or(closing_name, |(_, l)| l);
            if local == tag {
                depth -= 1;
                if depth == 0 {
                    return Some(start);
                }
            }
        } else if !inner.ends_with('/') && !inner.starts_with('?') && !inner.starts_with('!') {
            let raw_name = inner.split_whitespace().next().unwrap_or("");
            let local = raw_name.rsplit_once(':').map_or(raw_name, |(_, l)| l);
            if local == tag {
                depth += 1;
            }
        }
        offset = start + 1 + close_gt + 1;
    }
    None
}

fn find_all_elements<'a>(xml: &'a str, tag: &str) -> Vec<(&'a str, &'a str)> {
    let mut out = Vec::new();
    let mut slice = xml;
    while let Some((attrs, inner)) = find_element(slice, tag) {
        out.push((attrs, inner));
        // Advance past this match in `slice`.
        let inner_end = inner.as_ptr() as usize + inner.len();
        let base = slice.as_ptr() as usize;
        let next = inner_end.saturating_sub(base);
        if next >= slice.len() {
            break;
        }
        let tail = &slice[next..];
        let Some(gt) = tail.find('>') else {
            break;
        };
        slice = &tail[gt + 1..];
    }
    out
}

fn extract_text(xml: &str, tag: &str) -> Option<String> {
    let (_, inner) = find_element(xml, tag)?;
    Some(xml_unescape(inner.trim()))
}

fn extract_bool(xml: &str, tag: &str) -> Option<bool> {
    let text = extract_text(xml, tag)?;
    match text.to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

fn extract_u32(xml: &str, tag: &str) -> Option<u32> {
    extract_text(xml, tag)?.parse::<u32>().ok()
}

fn extract_u64(xml: &str, tag: &str) -> Option<u64> {
    extract_text(xml, tag)?.parse::<u64>().ok()
}

/// Parses `<AutoDeleteOnIdle>`, treating .NET `TimeSpan.MaxValue` (>= 100 years) as disabled (`None`).
fn parse_optional_idle_duration(raw: &str) -> Result<Option<u64>, ServiceBusError> {
    const HUNDRED_YEARS_MS: u64 = 100 * 365 * 86_400_000;
    let ms = parse_iso8601_duration(raw).ok_or_else(|| {
        ServiceBusError::InvalidArgument(format!("invalid AutoDeleteOnIdle: {raw}"))
    })?;
    if ms >= HUNDRED_YEARS_MS {
        Ok(None)
    } else {
        Ok(Some(ms))
    }
}

fn format_idle_duration(auto_delete_ms: Option<u64>) -> String {
    match auto_delete_ms {
        Some(ms) => format_iso8601_duration(ms),
        None => "P10675199DT2H48M5.4775807S".to_owned(),
    }
}

fn extract_attr(attrs: &str, attr_local_name: &str) -> Option<String> {
    let mut rest = attrs;
    while let Some(eq) = rest.find('=') {
        let key_part = rest[..eq].trim();
        let key_token = key_part.split_whitespace().last().unwrap_or("");
        let local = key_token.rsplit_once(':').map_or(key_token, |(_, l)| l);
        let after_eq = rest[eq + 1..].trim_start();
        let quote = after_eq.chars().next()?;
        if quote != '"' && quote != '\'' {
            return None;
        }
        let val_rest = &after_eq[1..];
        let end = val_rest.find(quote)?;
        let val = &val_rest[..end];
        if local == attr_local_name {
            return Some(xml_unescape(val));
        }
        rest = &val_rest[end + 1..];
    }
    None
}

/// Parses an AtomPub `<QueueDescription>` (standalone or wrapped in `<entry><content>`).
///
/// # Errors
///
/// Returns [`ServiceBusError::InvalidArgument`] if referenced entity names or durations are invalid.
pub fn parse_queue_description(
    name: EntityName,
    xml: &str,
) -> Result<QueueConfig, ServiceBusError> {
    let scope = find_element(xml, "QueueDescription").map_or(xml, |(_, inner)| inner);
    let mut cfg = QueueConfig::new(name);
    if let Some(raw) = extract_text(scope, "LockDuration")
        && !raw.is_empty()
    {
        cfg.lock_duration_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!("invalid LockDuration: {raw}"))
        })?;
    }
    if let Some(v) = extract_u32(scope, "MaxDeliveryCount") {
        cfg.max_delivery_count = v.max(1);
    }
    if let Some(raw) = extract_text(scope, "DefaultMessageTimeToLive")
        && !raw.is_empty()
    {
        cfg.default_ttl_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!("invalid DefaultMessageTimeToLive: {raw}"))
        })?;
    }
    if let Some(v) = extract_bool(scope, "DeadLetteringOnMessageExpiration") {
        cfg.dead_letter_on_expiration = v;
    }
    if let Some(v) = extract_bool(scope, "RequiresSession") {
        cfg.requires_session = v;
    }
    if let Some(v) = extract_bool(scope, "RequiresDuplicateDetection") {
        cfg.requires_duplicate_detection = v;
    }
    if let Some(raw) = extract_text(scope, "DuplicateDetectionHistoryTimeWindow")
        && !raw.is_empty()
    {
        cfg.dedup_window_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!(
                "invalid DuplicateDetectionHistoryTimeWindow: {raw}"
            ))
        })?;
    }
    if let Some(raw) = extract_text(scope, "ForwardTo")
        && !raw.is_empty()
    {
        cfg.forward_to = Some(parse_forward_target(&raw)?);
    }
    if let Some(raw) = extract_text(scope, "ForwardDeadLetteredMessagesTo")
        && !raw.is_empty()
    {
        cfg.forward_dead_lettered_messages_to = Some(parse_forward_target(&raw)?);
    }
    if let Some(v) = extract_u64(scope, "MaxSizeInMegabytes") {
        cfg.max_size_mb = v.max(1);
    }
    if let Some(raw) = extract_text(scope, "AutoDeleteOnIdle")
        && !raw.is_empty()
    {
        cfg.auto_delete_on_idle_ms = parse_optional_idle_duration(&raw)?;
    }
    Ok(cfg)
}

/// Parses an AtomPub `<TopicDescription>`.
///
/// # Errors
///
/// Returns [`ServiceBusError::InvalidArgument`] if durations are invalid.
pub fn parse_topic_description(
    name: EntityName,
    xml: &str,
) -> Result<TopicConfig, ServiceBusError> {
    let scope = find_element(xml, "TopicDescription").map_or(xml, |(_, inner)| inner);
    let mut cfg = TopicConfig::new(name);
    if let Some(raw) = extract_text(scope, "DefaultMessageTimeToLive")
        && !raw.is_empty()
    {
        cfg.default_ttl_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!("invalid DefaultMessageTimeToLive: {raw}"))
        })?;
    }
    if let Some(v) = extract_bool(scope, "RequiresDuplicateDetection") {
        cfg.requires_duplicate_detection = v;
    }
    if let Some(raw) = extract_text(scope, "DuplicateDetectionHistoryTimeWindow")
        && !raw.is_empty()
    {
        cfg.dedup_window_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!(
                "invalid DuplicateDetectionHistoryTimeWindow: {raw}"
            ))
        })?;
    }
    if let Some(v) = extract_u64(scope, "MaxSizeInMegabytes") {
        cfg.max_size_mb = v.max(1);
    }
    if let Some(raw) = extract_text(scope, "AutoDeleteOnIdle")
        && !raw.is_empty()
    {
        cfg.auto_delete_on_idle_ms = parse_optional_idle_duration(&raw)?;
    }
    Ok(cfg)
}

/// Parses an AtomPub `<SubscriptionDescription>` and optional embedded `<DefaultRuleDescription>`.
///
/// # Errors
///
/// Returns [`ServiceBusError::InvalidArgument`] if durations or targets are invalid.
pub fn parse_subscription_description(
    topic: EntityName,
    name: EntityName,
    xml: &str,
) -> Result<(SubscriptionConfig, Option<RuleConfig>), ServiceBusError> {
    let scope = find_element(xml, "SubscriptionDescription").map_or(xml, |(_, inner)| inner);
    let mut cfg = SubscriptionConfig::new(topic, name);
    if let Some(raw) = extract_text(scope, "LockDuration")
        && !raw.is_empty()
    {
        cfg.lock_duration_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!("invalid LockDuration: {raw}"))
        })?;
    }
    if let Some(v) = extract_u32(scope, "MaxDeliveryCount") {
        cfg.max_delivery_count = v.max(1);
    }
    if let Some(raw) = extract_text(scope, "DefaultMessageTimeToLive")
        && !raw.is_empty()
    {
        cfg.default_ttl_ms = parse_iso8601_duration(&raw).ok_or_else(|| {
            ServiceBusError::InvalidArgument(format!("invalid DefaultMessageTimeToLive: {raw}"))
        })?;
    }
    if let Some(v) = extract_bool(scope, "DeadLetteringOnMessageExpiration") {
        cfg.dead_letter_on_expiration = v;
    }
    if let Some(v) = extract_bool(scope, "DeadLetteringOnFilterEvaluationExceptions") {
        cfg.dead_letter_on_filter_exception = v;
    }
    if let Some(v) = extract_bool(scope, "RequiresSession") {
        cfg.requires_session = v;
    }
    if let Some(raw) = extract_text(scope, "ForwardTo")
        && !raw.is_empty()
    {
        cfg.forward_to = Some(parse_forward_target(&raw)?);
    }
    if let Some(raw) = extract_text(scope, "ForwardDeadLetteredMessagesTo")
        && !raw.is_empty()
    {
        cfg.forward_dead_lettered_messages_to = Some(parse_forward_target(&raw)?);
    }
    if let Some(raw) = extract_text(scope, "AutoDeleteOnIdle")
        && !raw.is_empty()
    {
        cfg.auto_delete_on_idle_ms = parse_optional_idle_duration(&raw)?;
    }
    let default_rule = if let Some((_, rule_xml)) = find_element(scope, "DefaultRuleDescription") {
        let rule_name = extract_text(rule_xml, "Name")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "$Default".to_owned());
        Some(parse_rule_description(&rule_name, rule_xml)?)
    } else {
        None
    };
    Ok((cfg, default_rule))
}

/// Parses an AtomPub `<RuleDescription>` (SQL, True, False, or Correlation filter + optional SQL action).
///
/// # Errors
///
/// Returns [`ServiceBusError::InvalidArgument`] if the rule filter or action XML is malformed.
pub fn parse_rule_description(name: &str, xml: &str) -> Result<RuleConfig, ServiceBusError> {
    let scope = find_element(xml, "RuleDescription").map_or(xml, |(_, inner)| inner);
    let filter = if let Some((attrs, inner)) = find_element(scope, "Filter") {
        let xsi_type = extract_attr(attrs, "type").unwrap_or_default();
        let type_name = xsi_type
            .rsplit_once(':')
            .map_or(xsi_type.as_str(), |(_, t)| t);
        match type_name {
            "TrueFilter" => RuleFilterSpec::True,
            "FalseFilter" => RuleFilterSpec::False,
            "CorrelationFilter" => RuleFilterSpec::Correlation(parse_correlation_filter(inner)),
            "SqlFilter" | "" => {
                let expr = extract_text(inner, "SqlExpression").unwrap_or_else(|| "1=1".to_owned());
                if expr.trim() == "1=1" {
                    RuleFilterSpec::True
                } else {
                    RuleFilterSpec::Sql { expression: expr }
                }
            }
            other => {
                return Err(ServiceBusError::InvalidArgument(format!(
                    "unsupported rule filter type `{other}`"
                )));
            }
        }
    } else {
        RuleFilterSpec::True
    };

    let action_sql = if let Some((attrs, inner)) = find_element(scope, "Action") {
        let xsi_type = extract_attr(attrs, "type").unwrap_or_default();
        let type_name = xsi_type
            .rsplit_once(':')
            .map_or(xsi_type.as_str(), |(_, t)| t);
        match type_name {
            "SqlRuleAction" => extract_text(inner, "SqlExpression").filter(|s| !s.is_empty()),
            _ => None,
        }
    } else {
        None
    };

    Ok(RuleConfig {
        name: name.to_owned(),
        filter,
        action_sql,
    })
}

fn parse_correlation_filter(xml: &str) -> CorrelationFilterSpec {
    let mut properties = BTreeMap::new();
    if let Some((_, props_xml)) = find_element(xml, "Properties") {
        for (_, kv_xml) in find_all_elements(props_xml, "KeyValueOfstringanyType") {
            if let (Some(k), Some(v)) = (extract_text(kv_xml, "Key"), extract_text(kv_xml, "Value"))
            {
                properties.insert(k, PropertyValue::String(v));
            }
        }
    }
    CorrelationFilterSpec {
        content_type: extract_text(xml, "ContentType").filter(|s| !s.is_empty()),
        correlation_id: extract_text(xml, "CorrelationId").filter(|s| !s.is_empty()),
        message_id: extract_text(xml, "MessageId").filter(|s| !s.is_empty()),
        reply_to: extract_text(xml, "ReplyTo").filter(|s| !s.is_empty()),
        reply_to_session_id: extract_text(xml, "ReplyToSessionId").filter(|s| !s.is_empty()),
        session_id: extract_text(xml, "SessionId").filter(|s| !s.is_empty()),
        subject: extract_text(xml, "Label").filter(|s| !s.is_empty()),
        to: extract_text(xml, "To").filter(|s| !s.is_empty()),
        properties,
    }
}

fn parse_forward_target(raw: &str) -> Result<EntityName, ServiceBusError> {
    let trimmed = raw.trim();
    for scheme in ["https://", "http://", "sb://", "amqps://", "amqp://"] {
        if let Some(rest) = trimmed.strip_prefix(scheme)
            && let Some((_, path)) = rest.split_once('/')
        {
            return EntityName::parse(path.trim_start_matches('/'));
        }
    }
    EntityName::parse(trimmed.trim_start_matches('/'))
}

/// Renders `GET /$namespaceinfo` AtomPub XML entry.
pub fn render_namespace_info(base_url: &str, namespace_name: &str, now_ms: i64) -> String {
    let ts = format_iso8601_utc(now_ms);
    let id = xml_escape(&format!("{base_url}/$namespaceinfo"));
    let name = xml_escape(namespace_name);
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?><entry xmlns="{ATOM_NS}"><id>{id}</id><title type="text">{name}</title><updated>{ts}</updated><author><name>{name}</name></author><link rel="self" href="{id}"/><content type="application/xml"><NamespaceInfo xmlns="{SB_NS}" xmlns:i="{XSI_NS}"><CreatedTime>{ts}</CreatedTime><MessagingSKU>Standard</MessagingSKU><MessagingUnits>1</MessagingUnits><ModifiedTime>{ts}</ModifiedTime><Name>{name}</Name><NamespaceType>Messaging</NamespaceType></NamespaceInfo></content></entry>"#
    )
}

/// Renders a single queue as an AtomPub `<entry>`.
pub fn render_queue_entry(base_url: &str, rec: &QueueRecord, now_ms: i64) -> String {
    let path = rec.config.name.as_str();
    let id = xml_escape(&format!("{base_url}/{path}"));
    let title = xml_escape(path);
    let created = format_iso8601_utc(rec.created_at_ms);
    let updated = format_iso8601_utc(now_ms);
    let lock_dur = format_iso8601_duration(rec.config.lock_duration_ms);
    let ttl = format_iso8601_duration(rec.config.default_ttl_ms);
    let dedup_win = format_iso8601_duration(rec.config.dedup_window_ms);
    let counts_xml = render_count_details(rec.counts);
    let forward_to = rec
        .config
        .forward_to
        .as_ref()
        .map(|f| format!("<ForwardTo>{}</ForwardTo>", xml_escape(f.as_str())))
        .unwrap_or_default();
    let forward_dlq = rec
        .config
        .forward_dead_lettered_messages_to
        .as_ref()
        .map(|f| {
            format!(
                "<ForwardDeadLetteredMessagesTo>{}</ForwardDeadLetteredMessagesTo>",
                xml_escape(f.as_str())
            )
        })
        .unwrap_or_default();

    let auto_delete = format_idle_duration(rec.config.auto_delete_on_idle_ms);
    format!(
        r#"<entry xmlns="{ATOM_NS}"><id>{id}</id><title type="text">{title}</title><published>{created}</published><updated>{updated}</updated><author><name>azbus</name></author><link rel="self" href="{id}"/><content type="application/xml"><QueueDescription xmlns="{SB_NS}" xmlns:i="{XSI_NS}"><LockDuration>{lock_dur}</LockDuration><MaxSizeInMegabytes>{max_mb}</MaxSizeInMegabytes><RequiresDuplicateDetection>{req_dedup}</RequiresDuplicateDetection><RequiresSession>{req_session}</RequiresSession><DefaultMessageTimeToLive>{ttl}</DefaultMessageTimeToLive><DeadLetteringOnMessageExpiration>{dlq_exp}</DeadLetteringOnMessageExpiration><DuplicateDetectionHistoryTimeWindow>{dedup_win}</DuplicateDetectionHistoryTimeWindow><MaxDeliveryCount>{max_del}</MaxDeliveryCount><EnableBatchedOperations>true</EnableBatchedOperations><SizeInBytes>{size}</SizeInBytes><MessageCount>{msg_count}</MessageCount><IsAnonymousAccessible>false</IsAnonymousAccessible><Status>Active</Status><CreatedAt>{created}</CreatedAt><UpdatedAt>{updated}</UpdatedAt><AccessedAt>{updated}</AccessedAt><SupportOrdering>true</SupportOrdering>{counts_xml}<AutoDeleteOnIdle>{auto_delete}</AutoDeleteOnIdle><EnablePartitioning>false</EnablePartitioning>{forward_to}{forward_dlq}<EnableExpress>false</EnableExpress></QueueDescription></content></entry>"#,
        max_mb = rec.config.max_size_mb,
        req_dedup = rec.config.requires_duplicate_detection,
        req_session = rec.config.requires_session,
        dlq_exp = rec.config.dead_letter_on_expiration,
        max_del = rec.config.max_delivery_count,
        size = rec.size_bytes,
        msg_count = rec.counts.total(),
    )
}

/// Renders a list of queues as an AtomPub `<feed>`.
pub fn render_queue_feed(base_url: &str, records: &[QueueRecord], now_ms: i64) -> String {
    let entries: String = records
        .iter()
        .map(|r| render_queue_entry(base_url, r, now_ms))
        .collect();
    render_feed(base_url, "$Resources/Queues", "Queues", &entries, now_ms)
}

/// Renders a single topic as an AtomPub `<entry>`.
pub fn render_topic_entry(base_url: &str, rec: &TopicRecord, now_ms: i64) -> String {
    let path = rec.config.name.as_str();
    let id = xml_escape(&format!("{base_url}/{path}"));
    let title = xml_escape(path);
    let created = format_iso8601_utc(rec.created_at_ms);
    let updated = format_iso8601_utc(now_ms);
    let ttl = format_iso8601_duration(rec.config.default_ttl_ms);
    let dedup_win = format_iso8601_duration(rec.config.dedup_window_ms);
    let counts_xml = render_count_details(MessageCountDetails::default());

    let auto_delete = format_idle_duration(rec.config.auto_delete_on_idle_ms);
    format!(
        r#"<entry xmlns="{ATOM_NS}"><id>{id}</id><title type="text">{title}</title><published>{created}</published><updated>{updated}</updated><author><name>azbus</name></author><link rel="self" href="{id}"/><content type="application/xml"><TopicDescription xmlns="{SB_NS}" xmlns:i="{XSI_NS}"><DefaultMessageTimeToLive>{ttl}</DefaultMessageTimeToLive><MaxSizeInMegabytes>{max_mb}</MaxSizeInMegabytes><RequiresDuplicateDetection>{req_dedup}</RequiresDuplicateDetection><DuplicateDetectionHistoryTimeWindow>{dedup_win}</DuplicateDetectionHistoryTimeWindow><EnableBatchedOperations>true</EnableBatchedOperations><SizeInBytes>{size}</SizeInBytes><FilteringMessagesBeforePublishing>false</FilteringMessagesBeforePublishing><IsAnonymousAccessible>false</IsAnonymousAccessible><Status>Active</Status><CreatedAt>{created}</CreatedAt><UpdatedAt>{updated}</UpdatedAt><AccessedAt>{updated}</AccessedAt><SupportOrdering>true</SupportOrdering>{counts_xml}<SubscriptionCount>{sub_count}</SubscriptionCount><AutoDeleteOnIdle>{auto_delete}</AutoDeleteOnIdle><EnablePartitioning>false</EnablePartitioning><EnableExpress>false</EnableExpress></TopicDescription></content></entry>"#,
        max_mb = rec.config.max_size_mb,
        req_dedup = rec.config.requires_duplicate_detection,
        size = rec.size_bytes,
        sub_count = rec.subscription_count,
    )
}

/// Renders a list of topics as an AtomPub `<feed>`.
pub fn render_topic_feed(base_url: &str, records: &[TopicRecord], now_ms: i64) -> String {
    let entries: String = records
        .iter()
        .map(|r| render_topic_entry(base_url, r, now_ms))
        .collect();
    render_feed(base_url, "$Resources/Topics", "Topics", &entries, now_ms)
}

/// Renders a single subscription as an AtomPub `<entry>`.
pub fn render_subscription_entry(base_url: &str, rec: &SubscriptionRecord, now_ms: i64) -> String {
    let topic = rec.config.topic.as_str();
    let sub = rec.config.name.as_str();
    let id = xml_escape(&format!("{base_url}/{topic}/subscriptions/{sub}"));
    let title = xml_escape(sub);
    let created = format_iso8601_utc(rec.created_at_ms);
    let updated = format_iso8601_utc(now_ms);
    let lock_dur = format_iso8601_duration(rec.config.lock_duration_ms);
    let ttl = format_iso8601_duration(rec.config.default_ttl_ms);
    let counts_xml = render_count_details(rec.counts);
    let forward_to = rec
        .config
        .forward_to
        .as_ref()
        .map(|f| format!("<ForwardTo>{}</ForwardTo>", xml_escape(f.as_str())))
        .unwrap_or_default();
    let forward_dlq = rec
        .config
        .forward_dead_lettered_messages_to
        .as_ref()
        .map(|f| {
            format!(
                "<ForwardDeadLetteredMessagesTo>{}</ForwardDeadLetteredMessagesTo>",
                xml_escape(f.as_str())
            )
        })
        .unwrap_or_default();

    let auto_delete = format_idle_duration(rec.config.auto_delete_on_idle_ms);
    format!(
        r#"<entry xmlns="{ATOM_NS}"><id>{id}</id><title type="text">{title}</title><published>{created}</published><updated>{updated}</updated><link rel="self" href="{id}"/><content type="application/xml"><SubscriptionDescription xmlns="{SB_NS}" xmlns:i="{XSI_NS}"><LockDuration>{lock_dur}</LockDuration><RequiresSession>{req_session}</RequiresSession><DefaultMessageTimeToLive>{ttl}</DefaultMessageTimeToLive><DeadLetteringOnMessageExpiration>{dlq_exp}</DeadLetteringOnMessageExpiration><DeadLetteringOnFilterEvaluationExceptions>{dlq_filter}</DeadLetteringOnFilterEvaluationExceptions><MessageCount>{msg_count}</MessageCount><MaxDeliveryCount>{max_del}</MaxDeliveryCount><EnableBatchedOperations>true</EnableBatchedOperations><Status>Active</Status>{forward_to}{forward_dlq}<CreatedAt>{created}</CreatedAt><UpdatedAt>{updated}</UpdatedAt><AccessedAt>{updated}</AccessedAt>{counts_xml}<AutoDeleteOnIdle>{auto_delete}</AutoDeleteOnIdle></SubscriptionDescription></content></entry>"#,
        req_session = rec.config.requires_session,
        dlq_exp = rec.config.dead_letter_on_expiration,
        dlq_filter = rec.config.dead_letter_on_filter_exception,
        msg_count = rec.counts.total(),
        max_del = rec.config.max_delivery_count,
    )
}

/// Renders a list of subscriptions as an AtomPub `<feed>`.
pub fn render_subscription_feed(
    base_url: &str,
    topic: &str,
    records: &[SubscriptionRecord],
    now_ms: i64,
) -> String {
    let entries: String = records
        .iter()
        .map(|r| render_subscription_entry(base_url, r, now_ms))
        .collect();
    render_feed(
        base_url,
        &format!("{topic}/Subscriptions"),
        "Subscriptions",
        &entries,
        now_ms,
    )
}

/// Renders a single subscription rule as an AtomPub `<entry>`.
pub fn render_rule_entry(
    base_url: &str,
    topic: &str,
    subscription: &str,
    rec: &RuleRecord,
    now_ms: i64,
) -> String {
    let name = &rec.config.name;
    let id = xml_escape(&format!(
        "{base_url}/{topic}/subscriptions/{subscription}/rules/{name}"
    ));
    let title = xml_escape(name);
    let created = format_iso8601_utc(rec.created_at_ms);
    let updated = format_iso8601_utc(now_ms);
    let filter_xml = render_filter(&rec.config.filter);
    let action_xml = match &rec.config.action_sql {
        Some(sql) => format!(
            r#"<Action i:type="SqlRuleAction"><SqlExpression>{}</SqlExpression><CompatibilityLevel>20</CompatibilityLevel></Action>"#,
            xml_escape(sql)
        ),
        None => r#"<Action i:type="EmptyRuleAction"/>"#.to_owned(),
    };

    format!(
        r#"<entry xmlns="{ATOM_NS}"><id>{id}</id><title type="text">{title}</title><published>{created}</published><updated>{updated}</updated><link rel="self" href="{id}"/><content type="application/xml"><RuleDescription xmlns="{SB_NS}" xmlns:i="{XSI_NS}">{filter_xml}{action_xml}<CreatedAt>{created}</CreatedAt><Name>{title}</Name></RuleDescription></content></entry>"#
    )
}

/// Renders a list of rules as an AtomPub `<feed>`.
pub fn render_rule_feed(
    base_url: &str,
    topic: &str,
    subscription: &str,
    records: &[RuleRecord],
    now_ms: i64,
) -> String {
    let entries: String = records
        .iter()
        .map(|r| render_rule_entry(base_url, topic, subscription, r, now_ms))
        .collect();
    render_feed(
        base_url,
        &format!("{topic}/Subscriptions/{subscription}/Rules"),
        "Rules",
        &entries,
        now_ms,
    )
}

/// Renders an Azure Service Bus XML error body.
pub fn render_error_xml(status_code: u16, detail: &str) -> String {
    format!(
        "<Error><Code>{status_code}</Code><Detail>{}</Detail></Error>",
        xml_escape(detail)
    )
}

fn render_feed(base_url: &str, path: &str, title: &str, entries: &str, now_ms: i64) -> String {
    let id = xml_escape(&format!("{base_url}/{path}"));
    let updated = format_iso8601_utc(now_ms);
    let title = xml_escape(title);
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?><feed xmlns="{ATOM_NS}"><title type="text">{title}</title><id>{id}</id><updated>{updated}</updated><link rel="self" href="{id}"/>{entries}</feed>"#
    )
}

fn render_count_details(counts: MessageCountDetails) -> String {
    format!(
        r#"<CountDetails xmlns:d2p1="{SB_COUNTS_NS}"><d2p1:ActiveMessageCount>{}</d2p1:ActiveMessageCount><d2p1:DeadLetterMessageCount>{}</d2p1:DeadLetterMessageCount><d2p1:ScheduledMessageCount>{}</d2p1:ScheduledMessageCount><d2p1:TransferMessageCount>{}</d2p1:TransferMessageCount><d2p1:TransferDeadLetterMessageCount>{}</d2p1:TransferDeadLetterMessageCount></CountDetails>"#,
        counts.active,
        counts.dead_letter,
        counts.scheduled,
        counts.transfer,
        counts.transfer_dead_letter,
    )
}

fn render_filter(filter: &RuleFilterSpec) -> String {
    match filter {
        RuleFilterSpec::True => {
            r#"<Filter i:type="TrueFilter"><SqlExpression>1=1</SqlExpression><CompatibilityLevel>20</CompatibilityLevel></Filter>"#.to_owned()
        }
        RuleFilterSpec::False => {
            r#"<Filter i:type="FalseFilter"><SqlExpression>1=0</SqlExpression><CompatibilityLevel>20</CompatibilityLevel></Filter>"#.to_owned()
        }
        RuleFilterSpec::Sql { expression } => format!(
            r#"<Filter i:type="SqlFilter"><SqlExpression>{}</SqlExpression><CompatibilityLevel>20</CompatibilityLevel></Filter>"#,
            xml_escape(expression)
        ),
        RuleFilterSpec::Correlation(corr) => {
            let mut body = String::new();
            let fields = [
                ("CorrelationId", &corr.correlation_id),
                ("MessageId", &corr.message_id),
                ("To", &corr.to),
                ("ReplyTo", &corr.reply_to),
                ("Label", &corr.subject),
                ("SessionId", &corr.session_id),
                ("ReplyToSessionId", &corr.reply_to_session_id),
                ("ContentType", &corr.content_type),
            ];
            for (tag, val) in fields {
                if let Some(text) = val {
                    let _ = write!(body, "<{tag}>{}</{tag}>", xml_escape(text));
                }
            }
            if !corr.properties.is_empty() {
                body.push_str("<Properties>");
                for (k, v) in &corr.properties {
                    let val_str = match v {
                        PropertyValue::String(s) => s.clone(),
                        PropertyValue::Int(i) => i.to_string(),
                        PropertyValue::Float(f) => f.to_string(),
                        PropertyValue::Bool(b) => b.to_string(),
                        PropertyValue::Null => String::new(),
                        PropertyValue::TimestampMs(ms) => format_iso8601_utc(*ms),
                        PropertyValue::Uuid(u) => crate::wire::LockToken(*u).to_uuid_string(),
                        PropertyValue::Binary(b) => format!("{b:02x?}"),
                    };
                    let _ = write!(
                        body,
                        r#"<KeyValueOfstringanyType><Key>{}</Key><Value i:type="d5p1:string" xmlns:d5p1="http://www.w3.org/2001/XMLSchema">{}</Value></KeyValueOfstringanyType>"#,
                        xml_escape(k),
                        xml_escape(&val_str)
                    );
                }
                body.push_str("</Properties>");
            }
            format!(r#"<Filter i:type="CorrelationFilter">{body}</Filter>"#)
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_formats_iso8601_durations_and_timestamps() {
        assert_eq!(parse_iso8601_duration("PT1M"), Some(60_000));
        assert_eq!(parse_iso8601_duration("PT30S"), Some(30_000));
        assert_eq!(parse_iso8601_duration("P14D"), Some(14 * 86_400_000));
        assert_eq!(
            parse_iso8601_duration("PT1H2M3.5S"),
            Some(3_600_000 + 120_000 + 3_500)
        );
        // .NET TimeSpan.MaxValue must clamp safely instead of failing.
        assert!(parse_iso8601_duration("P10675199DT2H48M5.4775807S").is_some());
        assert_eq!(format_iso8601_duration(60_000), "PT1M");
        assert_eq!(format_iso8601_duration(14 * 86_400_000), "P14D");
        assert_eq!(format_iso8601_utc(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            format_iso8601_utc(1_700_000_000_123),
            "2023-11-14T22:13:20.123Z"
        );
    }

    #[test]
    fn parses_queue_and_rule_atompub_xml() {
        let q_xml = r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">
            <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                <LockDuration>PT45S</LockDuration>
                <RequiresDuplicateDetection>true</RequiresDuplicateDetection>
                <RequiresSession>true</RequiresSession>
                <MaxDeliveryCount>5</MaxDeliveryCount>
                <DuplicateDetectionHistoryTimeWindow>PT5M</DuplicateDetectionHistoryTimeWindow>
                <ForwardTo>sb://127.0.0.1:10040/archive</ForwardTo>
            </QueueDescription></content></entry>"#;
        let q = parse_queue_description(EntityName::parse("orders").expect("q"), q_xml)
            .expect("parse queue");
        assert_eq!(q.lock_duration_ms, 45_000);
        assert_eq!(q.max_delivery_count, 5);
        assert!(q.requires_session);
        assert!(q.requires_duplicate_detection);
        assert_eq!(q.dedup_window_ms, 300_000);
        assert_eq!(
            q.forward_to.as_ref().map(EntityName::as_str),
            Some("archive")
        );

        let r_xml = r#"<RuleDescription xmlns:i="http://www.w3.org/2001/XMLSchema-instance">
            <Filter i:type="SqlFilter"><SqlExpression>tier = &apos;gold&apos; AND amount &gt; 10</SqlExpression></Filter>
            <Action i:type="SqlRuleAction"><SqlExpression>SET routed = &apos;vip&apos;</SqlExpression></Action>
        </RuleDescription>"#;
        let rule = parse_rule_description("vip-only", r_xml).expect("parse rule");
        assert_eq!(
            rule.filter,
            RuleFilterSpec::Sql {
                expression: "tier = 'gold' AND amount > 10".to_owned()
            }
        );
        assert_eq!(rule.action_sql.as_deref(), Some("SET routed = 'vip'"));
    }
}
