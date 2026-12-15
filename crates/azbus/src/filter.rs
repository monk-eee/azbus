//! Azure Service Bus subscription rule filters and rule actions.
//!
//! Supports `True`, `False`, and `Correlation` filters now; the full SQL-92
//! `SqlFilter` and `SqlRuleAction` AST parser/evaluator lands in `v0.2.0`
//! ([ADR-0008](../../docs/adr.d/0008-atompub-filters-and-conformance.md)).

use crate::wire::{BrokerMessage, PropertyValue};
use std::collections::BTreeMap;
use std::fmt;

/// Subscription rule filter definition.
#[derive(Debug, Clone, PartialEq)]
pub enum RuleFilter {
    /// Matches every message (`1=1`).
    True,
    /// Matches no messages (`1=0`).
    False,
    /// Matches exact system and/or custom application properties.
    Correlation(CorrelationFilter),
    /// Azure Service Bus SQL-92 filter expression (evaluated in `v0.2.0`).
    Sql(String),
}

/// Exact-match correlation filter over message system and user properties.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct CorrelationFilter {
    pub content_type: Option<String>,
    pub correlation_id: Option<String>,
    pub message_id: Option<String>,
    pub reply_to: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub session_id: Option<String>,
    pub subject: Option<String>,
    pub to: Option<String>,
    pub properties: BTreeMap<String, PropertyValue>,
}

impl CorrelationFilter {
    /// Returns `true` when every configured field equals the corresponding property on `message`.
    pub fn matches(&self, message: &BrokerMessage) -> bool {
        matches_opt(&self.content_type, &message.content_type)
            && matches_opt(&self.correlation_id, &message.correlation_id)
            && matches_opt(&self.message_id, &message.message_id)
            && matches_opt(&self.reply_to, &message.reply_to)
            && matches_opt(&self.reply_to_session_id, &message.reply_to_session_id)
            && matches_opt(&self.session_id, &message.session_id)
            && matches_opt(&self.subject, &message.subject)
            && matches_opt(&self.to, &message.to)
            && self
                .properties
                .iter()
                .all(|(key, expected)| message.application_properties.get(key) == Some(expected))
    }
}

fn matches_opt(expected: &Option<String>, actual: &Option<String>) -> bool {
    match expected {
        None => true,
        Some(want) => actual.as_deref() == Some(want.as_str()),
    }
}

/// Filter evaluation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterError {
    /// SQL-92 evaluation is not yet implemented for this expression.
    UnsupportedSql(String),
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedSql(expr) => {
                write!(
                    f,
                    "SQL-92 filter expression `{expr}` is not yet supported in v0.1.0"
                )
            }
        }
    }
}

impl std::error::Error for FilterError {}

/// Evaluates `filter` against `message`.
///
/// # Errors
///
/// Returns [`FilterError`] if the expression cannot be evaluated.
pub fn evaluate_filter(filter: &RuleFilter, message: &BrokerMessage) -> Result<bool, FilterError> {
    match filter {
        RuleFilter::True => Ok(true),
        RuleFilter::False => Ok(false),
        RuleFilter::Correlation(corr) => Ok(corr.matches(message)),
        RuleFilter::Sql(expr) => match expr.trim() {
            "1=1" | "1 = 1" => Ok(true),
            "1=0" | "1 = 0" => Ok(false),
            other => Err(FilterError::UnsupportedSql(other.to_owned())),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{SequenceNumber, SubQueue};

    fn sample_message() -> BrokerMessage {
        let mut props = BTreeMap::new();
        props.insert(
            "region".to_owned(),
            PropertyValue::String("apac".to_owned()),
        );
        props.insert("priority".to_owned(), PropertyValue::Int(3));
        BrokerMessage {
            sequence_number: SequenceNumber(1),
            sub_queue: SubQueue::Main,
            lock_token: None,
            locked_until_ms: None,
            delivery_count: 0,
            enqueued_at_ms: 0,
            expires_at_ms: 1000,
            scheduled_enqueue_ms: None,
            message_id: Some("m-1".to_owned()),
            correlation_id: Some("corr-1".to_owned()),
            session_id: None,
            partition_key: None,
            content_type: Some("application/json".to_owned()),
            subject: Some("order.created".to_owned()),
            to: None,
            reply_to: None,
            reply_to_session_id: None,
            application_properties: props,
            body: b"{}".to_vec(),
            dead_letter_reason: None,
            dead_letter_description: None,
        }
    }

    #[test]
    fn evaluates_true_false_and_correlation_filters() {
        let msg = sample_message();
        assert_eq!(evaluate_filter(&RuleFilter::True, &msg), Ok(true));
        assert_eq!(evaluate_filter(&RuleFilter::False, &msg), Ok(false));
        assert_eq!(
            evaluate_filter(&RuleFilter::Sql("1=1".to_owned()), &msg),
            Ok(true)
        );

        let mut corr = CorrelationFilter {
            subject: Some("order.created".to_owned()),
            correlation_id: Some("corr-1".to_owned()),
            ..CorrelationFilter::default()
        };
        corr.properties.insert(
            "region".to_owned(),
            PropertyValue::String("apac".to_owned()),
        );
        assert_eq!(
            evaluate_filter(&RuleFilter::Correlation(corr.clone()), &msg),
            Ok(true)
        );

        corr.properties.insert(
            "region".to_owned(),
            PropertyValue::String("emea".to_owned()),
        );
        assert_eq!(
            evaluate_filter(&RuleFilter::Correlation(corr), &msg),
            Ok(false)
        );
    }
}
