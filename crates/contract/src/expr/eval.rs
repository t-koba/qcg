use serde_json::Value;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};

const EXPRESSION_ARRAY_SLOT_BYTES: usize = 32;
const EXPRESSION_OBJECT_ENTRY_BYTES: usize = 64;
const EXPRESSION_HASH_ENTRY_BYTES: usize = 32;

/// Per-expression logical allocation budget. Charges generated string bytes,
/// collection slots, object entries and keys, and temporary hash entries
/// before allocating or cloning. This is a stable logical unit, not an RSS
/// estimate.
pub(crate) struct EvaluationBudget {
    limit_bytes: usize,
    used_bytes: usize,
}

impl EvaluationBudget {
    pub(crate) fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            used_bytes: 0,
        }
    }

    fn exceeded(&self) -> String {
        format!(
            "expression materialization exceeds max_expression_expansion_bytes ({})",
            self.limit_bytes
        )
    }

    fn charge(&mut self, bytes: usize) -> Result<(), String> {
        let used = self
            .used_bytes
            .checked_add(bytes)
            .ok_or_else(|| self.exceeded())?;
        if used > self.limit_bytes {
            return Err(self.exceeded());
        }
        self.used_bytes = used;
        Ok(())
    }

    fn charge_string(&mut self, bytes: usize) -> Result<(), String> {
        self.charge(bytes)
    }

    pub(super) fn charge_array_slots(&mut self, count: usize) -> Result<(), String> {
        let bytes = count
            .checked_mul(EXPRESSION_ARRAY_SLOT_BYTES)
            .ok_or_else(|| self.exceeded())?;
        self.charge(bytes)
    }

    fn charge_hash_entry(&mut self) -> Result<(), String> {
        self.charge(EXPRESSION_HASH_ENTRY_BYTES)
    }

    fn charge_value(&mut self, value: &Value) -> Result<(), String> {
        let bytes = value_heap_bytes(value).ok_or_else(|| self.exceeded())?;
        self.charge(bytes)
    }

    pub(super) fn clone_value(&mut self, value: &Value) -> Result<Value, String> {
        self.charge_value(value)?;
        Ok(value.clone())
    }
}

/// Logical dynamic storage used by one value, excluding its inline `Value`.
/// Array slots and object entries use fixed charges so the budget has the
/// same meaning on native and WASM targets.
fn value_heap_bytes(value: &Value) -> Option<usize> {
    match value {
        Value::String(text) => Some(text.len()),
        Value::Array(items) => {
            let mut bytes = items.len().checked_mul(EXPRESSION_ARRAY_SLOT_BYTES)?;
            for item in items {
                bytes = bytes.checked_add(value_heap_bytes(item)?)?;
            }
            Some(bytes)
        }
        Value::Object(object) => {
            let mut bytes = object.len().checked_mul(EXPRESSION_OBJECT_ENTRY_BYTES)?;
            for (key, value) in object {
                bytes = bytes
                    .checked_add(key.len())?
                    .checked_add(value_heap_bytes(value)?)?;
            }
            Some(bytes)
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => Some(0),
    }
}

fn charge_array_values<'a>(
    budget: &mut EvaluationBudget,
    values: impl IntoIterator<Item = &'a Value>,
    count: usize,
) -> Result<(), String> {
    budget.charge_array_slots(count)?;
    for value in values {
        budget.charge_value(value)?;
    }
    Ok(())
}

pub(crate) fn evaluate_binary(
    operator: &str,
    left: &Value,
    right: &Value,
) -> Result<Value, String> {
    match operator {
        "||" => Ok(Value::Bool(truthy(left) || truthy(right))),
        "&&" => Ok(Value::Bool(truthy(left) && truthy(right))),
        "==" => Ok(Value::Bool(values_equal(left, right))),
        "!=" => Ok(Value::Bool(!values_equal(left, right))),
        ">" | "<" | ">=" | "<=" => compare_order(left, operator, right).map(Value::Bool),
        "+" | "-" | "*" | "/" | "%" => {
            let left = as_number(left, operator)?;
            let right = as_number(right, operator)?;
            let value = match operator {
                "+" => left + right,
                "-" => left - right,
                "*" => left * right,
                "/" if right == 0.0 => return Err("division by zero".into()),
                "/" => left / right,
                "%" if right == 0.0 => return Err("remainder by zero".into()),
                "%" => left % right,
                _ => return Err(format!("unknown arithmetic operator `{operator}`")),
            };
            number_value(value)
        }
        _ => Err(format!("unknown operator `{operator}`")),
    }
}

/// Orders two JSON numbers by their exact numeric value.
///
/// Two integers compare as integers, so two distinct large integers never
/// collapse into equality through f64 rounding, and an integer and a float
/// compare by the float's exact integer value when it has one, which keeps
/// `3 == 3.0` true. A float without a fractional part is an exact integer
/// when it fits, so the comparison never loses a distinction the values
/// carry. The exactness holds while the value fits the JSON number type: an
/// integer up to 2^64-1, and a float that denotes one exactly.
fn compare_numbers(
    left: &serde_json::Number,
    right: &serde_json::Number,
) -> Option<std::cmp::Ordering> {
    match (exact_integer(left), exact_integer(right)) {
        (Some(left), Some(right)) => Some(left.cmp(&right)),
        _ => left.as_f64()?.partial_cmp(&right.as_f64()?),
    }
}

/// The exact integer value of a JSON number, when it has one.
pub(crate) fn exact_integer(number: &serde_json::Number) -> Option<i128> {
    if let Some(value) = number.as_i64() {
        return Some(i128::from(value));
    }
    if let Some(value) = number.as_u64() {
        return Some(i128::from(value));
    }
    let value = number.as_f64()?;
    // 2^127 is the first magnitude an i128 cannot hold.
    const I128_LIMIT: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
    if !value.is_finite() || value.fract() != 0.0 || value < -I128_LIMIT || value >= I128_LIMIT {
        return None;
    }
    Some(value as i128)
}

/// The one expression equality relation, shared by `==`/`!=`, array
/// `contains`, and `unique` so they can never disagree: numbers compare by
/// their exact value, while arrays and objects compare recursively element
/// by element. Values of distinct types never compare equal.
fn values_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => {
            compare_numbers(left, right) == Some(std::cmp::Ordering::Equal)
        }
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|(left, right)| values_equal(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| values_equal(value, other))
                })
        }
        _ => left == right,
    }
}

#[derive(Clone, Copy)]
struct ExpressionValueRef<'a>(&'a Value);

impl PartialEq for ExpressionValueRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        values_equal(self.0, other.0)
    }
}

impl Eq for ExpressionValueRef<'_> {}

impl Hash for ExpressionValueRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_expression_value(self.0, state);
    }
}

fn hash_expression_value<H: Hasher>(value: &Value, state: &mut H) {
    match value {
        Value::Null => 0_u8.hash(state),
        Value::Bool(value) => {
            1_u8.hash(state);
            value.hash(state);
        }
        Value::Number(number) => {
            if let Some(integer) = exact_integer(number) {
                2_u8.hash(state);
                integer.hash(state);
            } else {
                3_u8.hash(state);
                number.as_f64().unwrap_or_default().to_bits().hash(state);
            }
        }
        Value::String(value) => {
            4_u8.hash(state);
            value.hash(state);
        }
        Value::Array(items) => {
            5_u8.hash(state);
            items.len().hash(state);
            for item in items {
                hash_expression_value(item, state);
            }
        }
        Value::Object(object) => {
            6_u8.hash(state);
            object.len().hash(state);
            // serde_json::Map is key-ordered in this workspace, so objects
            // that are equal independent of insertion order hash identically.
            for (key, value) in object {
                key.hash(state);
                hash_expression_value(value, state);
            }
        }
    }
}

fn compare_order(left: &Value, operator: &str, right: &Value) -> Result<bool, String> {
    match (left, right) {
        (Value::String(left), Value::String(right)) => compare_ordered(left, operator, right),
        (Value::Number(left), Value::Number(right)) => {
            let ordering = compare_numbers(left, right).ok_or_else(|| {
                if left.as_f64().is_none() {
                    "invalid left number".to_string()
                } else {
                    "invalid right number".to_string()
                }
            })?;
            compare_ordered_by(ordering, operator)
        }
        (Value::Bool(_), Value::Bool(_)) => {
            Err(format!("operator `{operator}` is not valid for booleans"))
        }
        (Value::Null, Value::Null) => Err(format!("operator `{operator}` is not valid for null")),
        _ => Err(format!(
            "type mismatch in expression with operator `{operator}`"
        )),
    }
}

fn compare_ordered_by(ordering: std::cmp::Ordering, operator: &str) -> Result<bool, String> {
    use std::cmp::Ordering;
    Ok(match operator {
        ">" => ordering == Ordering::Greater,
        "<" => ordering == Ordering::Less,
        ">=" => ordering != Ordering::Less,
        "<=" => ordering != Ordering::Greater,
        _ => return Err(format!("unknown ordering operator `{operator}`")),
    })
}

fn compare_ordered<T: PartialOrd>(left: T, operator: &str, right: T) -> Result<bool, String> {
    Ok(match operator {
        ">" => left > right,
        "<" => left < right,
        ">=" => left >= right,
        "<=" => left <= right,
        _ => return Err(format!("unknown ordering operator `{operator}`")),
    })
}

pub(crate) fn evaluate_call(
    name: &str,
    arguments: &[Value],
    budget: &mut EvaluationBudget,
) -> Result<Value, String> {
    match (name, arguments) {
        ("len", [value]) => {
            let length = match value {
                Value::String(value) => value.chars().count(),
                Value::Array(value) => value.len(),
                Value::Object(value) => value.len(),
                _ => return Err("len() requires a string, array, or object".into()),
            };
            Ok(Value::Number((length as u64).into()))
        }
        ("contains", [container, needle]) => Ok(Value::Bool(match (container, needle) {
            (Value::String(container), Value::String(needle)) => container.contains(needle),
            (Value::Array(container), needle) => {
                container.iter().any(|item| values_equal(item, needle))
            }
            (Value::Object(container), Value::String(needle)) => container.contains_key(needle),
            _ => return Err("contains() received incompatible arguments".into()),
        })),
        ("empty", [value]) => Ok(Value::Bool(!truthy(value))),
        ("default", [value, fallback]) => budget.clone_value(if matches!(value, Value::Null) {
            fallback
        } else {
            value
        }),
        ("upper", [Value::String(value)]) => {
            let bytes = case_output_bytes(value, true).ok_or_else(|| budget.exceeded())?;
            budget.charge_string(bytes)?;
            Ok(Value::String(value.to_uppercase()))
        }
        ("upper", [_]) => Err("upper() requires a string".into()),
        ("lower", [Value::String(value)]) => {
            let bytes = case_output_bytes(value, false).ok_or_else(|| budget.exceeded())?;
            budget.charge_string(bytes)?;
            Ok(Value::String(value.to_lowercase()))
        }
        ("lower", [_]) => Err("lower() requires a string".into()),
        ("trim", [Value::String(value)]) => {
            let trimmed = value.trim();
            budget.charge_string(trimmed.len())?;
            Ok(Value::String(trimmed.to_owned()))
        }
        ("trim", [_]) => Err("trim() requires a string".into()),
        ("starts_with", [Value::String(value), Value::String(prefix)]) => {
            Ok(Value::Bool(value.starts_with(prefix.as_str())))
        }
        ("starts_with", [_, _]) => Err("starts_with() requires two strings".into()),
        ("ends_with", [Value::String(value), Value::String(suffix)]) => {
            Ok(Value::Bool(value.ends_with(suffix.as_str())))
        }
        ("ends_with", [_, _]) => Err("ends_with() requires two strings".into()),
        ("replace", [Value::String(value), Value::String(from), Value::String(to)]) => {
            let output_bytes =
                replacement_output_bytes(value, from, to).ok_or_else(|| budget.exceeded())?;
            budget.charge_string(output_bytes)?;
            Ok(Value::String(value.replace(from.as_str(), to.as_str())))
        }
        ("replace", [_, _, _]) => Err("replace() requires three strings".into()),
        ("split", [Value::String(value), Value::String(separator)]) => {
            let mut parts = value.split(separator.as_str());
            let count = parts.clone().count();
            let bytes = parts
                .try_fold(0usize, |total, part| total.checked_add(part.len()))
                .ok_or_else(|| budget.exceeded())?;
            budget.charge_array_slots(count)?;
            budget.charge_string(bytes)?;
            Ok(Value::Array(
                value
                    .split(separator.as_str())
                    .map(|part| Value::String(part.to_owned()))
                    .collect(),
            ))
        }
        ("split", [_, _]) => Err("split() requires two strings".into()),
        ("join", [value]) => join_values(value, "", budget),
        ("join", [value, Value::String(separator)]) => join_values(value, separator, budget),
        ("join", [_, _]) => Err("join() separator must be a string".into()),
        ("first", [Value::Array(items)]) => items
            .first()
            .map_or(Ok(Value::Null), |item| budget.clone_value(item)),
        ("first", [_]) => Err("first() requires an array".into()),
        ("last", [Value::Array(items)]) => items
            .last()
            .map_or(Ok(Value::Null), |item| budget.clone_value(item)),
        ("last", [_]) => Err("last() requires an array".into()),
        ("keys", [Value::Object(map)]) => {
            let bytes = map
                .keys()
                .try_fold(0usize, |total, key| total.checked_add(key.len()))
                .ok_or_else(|| budget.exceeded())?;
            budget.charge_array_slots(map.len())?;
            budget.charge_string(bytes)?;
            Ok(Value::Array(
                map.keys().map(|key| Value::String(key.clone())).collect(),
            ))
        }
        ("keys", [_]) => Err("keys() requires an object".into()),
        ("values", [Value::Object(map)]) => {
            charge_array_values(budget, map.values(), map.len())?;
            Ok(Value::Array(map.values().cloned().collect()))
        }
        ("values", [_]) => Err("values() requires an object".into()),
        ("reverse", [Value::Array(items)]) => {
            charge_array_values(budget, items, items.len())?;
            Ok(Value::Array(items.iter().rev().cloned().collect()))
        }
        ("reverse", [_]) => Err("reverse() requires an array".into()),
        ("flatten", [Value::Array(items)]) => {
            let count = items
                .iter()
                .try_fold(0usize, |total, item| {
                    total.checked_add(match item {
                        Value::Array(nested) => nested.len(),
                        _ => 1,
                    })
                })
                .ok_or_else(|| budget.exceeded())?;
            budget.charge_array_slots(count)?;
            for item in items {
                match item {
                    Value::Array(nested) => {
                        for value in nested {
                            budget.charge_value(value)?;
                        }
                    }
                    value => budget.charge_value(value)?,
                }
            }
            let mut flat = Vec::with_capacity(count);
            for item in items {
                match item {
                    Value::Array(nested) => flat.extend(nested.iter().cloned()),
                    _ => flat.push(item.clone()),
                }
            }
            Ok(Value::Array(flat))
        }
        ("flatten", [_]) => Err("flatten() requires an array".into()),
        ("unique", [Value::Array(items)]) => {
            let mut seen = HashSet::new();
            let mut unique = Vec::new();
            for item in items {
                let key = ExpressionValueRef(item);
                if seen.contains(&key) {
                    continue;
                }
                budget.charge_hash_entry()?;
                budget.charge_array_slots(1)?;
                budget.charge_value(item)?;
                seen.insert(key);
                unique.push(item.clone());
            }
            Ok(Value::Array(unique))
        }
        ("unique", [_]) => Err("unique() requires an array".into()),
        ("sort", [Value::Array(items)]) => {
            for index in 0..items.len() {
                if !is_orderable_scalar(&items[index])
                    || (index > 0
                        && compare_json_scalar(&items[index - 1], &items[index]).is_none())
                {
                    return Err(unordered_array_error("sort"));
                }
            }
            charge_array_values(budget, items, items.len())?;
            // Stable sort preserves the order of numerically equal values,
            // including distinct integer/float representations. Charge a
            // full slot per item for the sorting workspace before allocating.
            budget.charge_array_slots(items.len())?;
            let mut sorted = items.clone();
            sorted.sort_by(|left, right| {
                compare_json_scalar(left, right).unwrap_or(std::cmp::Ordering::Equal)
            });
            Ok(Value::Array(sorted))
        }
        ("sort", [_]) => Err("sort() requires an array".into()),
        ("sum", [Value::Array(items)]) => {
            let mut total = 0.0;
            for item in items {
                total += as_number(item, "sum()")?;
            }
            number_value(total)
        }
        ("sum", [_]) => Err("sum() requires an array".into()),
        ("min", [Value::Array(items)]) => extreme(items, "min", std::cmp::Ordering::Less, budget),
        ("min", [_]) => Err("min() requires an array".into()),
        ("max", [Value::Array(items)]) => {
            extreme(items, "max", std::cmp::Ordering::Greater, budget)
        }
        ("max", [_]) => Err("max() requires an array".into()),
        ("len", _) => Err("len() requires exactly one argument".into()),
        ("contains", _) => Err("contains() requires exactly two arguments".into()),
        ("empty", _) => Err("empty() requires exactly one argument".into()),
        ("default", _) => Err("default() requires exactly two arguments".into()),
        ("upper", _) => Err("upper() requires exactly one string".into()),
        ("lower", _) => Err("lower() requires exactly one string".into()),
        ("trim", _) => Err("trim() requires exactly one string".into()),
        ("starts_with", _) => Err("starts_with() requires exactly two strings".into()),
        ("ends_with", _) => Err("ends_with() requires exactly two strings".into()),
        ("replace", _) => Err("replace() requires exactly three strings".into()),
        ("split", _) => Err("split() requires exactly two strings".into()),
        ("join", _) => Err("join() requires an array and an optional separator".into()),
        ("first", _) => Err("first() requires exactly one array".into()),
        ("last", _) => Err("last() requires exactly one array".into()),
        ("keys", _) => Err("keys() requires exactly one object".into()),
        ("values", _) => Err("values() requires exactly one object".into()),
        ("reverse", _) => Err("reverse() requires exactly one array".into()),
        ("flatten", _) => Err("flatten() requires exactly one array".into()),
        ("unique", _) => Err("unique() requires exactly one array".into()),
        ("sort", _) => Err("sort() requires exactly one array".into()),
        ("sum", _) => Err("sum() requires exactly one array".into()),
        ("min", _) => Err("min() requires exactly one array".into()),
        ("max", _) => Err("max() requires exactly one array".into()),
        _ => Err(format!("unknown expression function `{name}`")),
    }
}

fn case_output_bytes(value: &str, upper: bool) -> Option<usize> {
    let mut bytes = 0usize;
    for character in value.chars() {
        if upper {
            for mapped in character.to_uppercase() {
                bytes = bytes.checked_add(mapped.len_utf8())?;
            }
        } else {
            for mapped in character.to_lowercase() {
                bytes = bytes.checked_add(mapped.len_utf8())?;
            }
        }
    }
    Some(bytes)
}

fn replacement_output_bytes(value: &str, from: &str, to: &str) -> Option<usize> {
    let matches = value.matches(from).count();
    let removed = matches.checked_mul(from.len())?;
    let inserted = matches.checked_mul(to.len())?;
    value.len().checked_sub(removed)?.checked_add(inserted)
}

fn extreme(
    items: &[Value],
    name: &str,
    wanted: std::cmp::Ordering,
    budget: &mut EvaluationBudget,
) -> Result<Value, String> {
    let mut selected: Option<&Value> = None;
    for item in items {
        if !is_orderable_scalar(item) {
            return Err(unordered_array_error(name));
        }
        let Some(current) = selected else {
            selected = Some(item);
            continue;
        };
        let Some(ordering) = compare_json_scalar(item, current) else {
            return Err(unordered_array_error(name));
        };
        if ordering == wanted {
            selected = Some(item);
        }
    }
    selected.map_or(Ok(Value::Null), |value| budget.clone_value(value))
}

fn is_orderable_scalar(value: &Value) -> bool {
    compare_json_scalar(value, value).is_some()
}

fn unordered_array_error(name: &str) -> String {
    format!("{name}() requires an array of numbers, strings, or booleans")
}

fn join_values(
    value: &Value,
    separator: &str,
    budget: &mut EvaluationBudget,
) -> Result<Value, String> {
    let Value::Array(items) = value else {
        return Err("join() requires an array".into());
    };
    let mut bytes = 0usize;
    for (index, item) in items.iter().enumerate() {
        let Value::String(part) = item else {
            return Err("join() requires an array of strings".into());
        };
        if index > 0 {
            bytes = bytes
                .checked_add(separator.len())
                .ok_or_else(|| budget.exceeded())?;
        }
        bytes = bytes
            .checked_add(part.len())
            .ok_or_else(|| budget.exceeded())?;
    }
    budget.charge_string(bytes)?;
    let mut joined = String::with_capacity(bytes);
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            joined.push_str(separator);
        }
        if let Value::String(part) = item {
            joined.push_str(part);
        }
    }
    Ok(Value::String(joined))
}

fn compare_json_scalar(left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => compare_numbers(left, right),
        (Value::String(left), Value::String(right)) => Some(left.cmp(right)),
        (Value::Bool(left), Value::Bool(right)) => Some(left.cmp(right)),
        _ => None,
    }
}

pub(crate) fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|value| value != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

pub(crate) fn as_number(value: &Value, operator: &str) -> Result<f64, String> {
    value
        .as_f64()
        .ok_or_else(|| format!("operator `{operator}` requires numbers"))
}

pub(crate) fn number_value(value: f64) -> Result<Value, String> {
    serde_json::Number::from_f64(value)
        .map(Value::Number)
        .ok_or_else(|| "numeric expression result is not finite".to_string())
}
