mod bag;
mod error;
mod eval;
mod lexer;
mod parser;
mod read;

use serde_json::{Value, json};

pub use bag::*;
pub use error::*;
pub use read::*;

/// The shared expression corpus, parsed with the same TOML reader the native
/// evaluator's own test uses, so the frontend corpus test and the Rust corpus
/// test can never disagree about what the fixture says.
///
/// Returns the evaluation context and the cases as JSON-ready values.
pub fn corpus_fixture() -> Result<(Value, Vec<(String, bool)>), String> {
    let fixture = include_str!("../../../fixtures/expr-corpus.toml");
    let parsed = toml::from_str::<toml::Value>(fixture).map_err(|error| error.to_string())?;
    let context = parsed
        .get("context")
        .ok_or_else(|| "expression corpus fixture must contain `context`".to_string())?;
    let cases = parsed
        .get("cases")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| "expression corpus fixture must contain `cases`".to_string())?;
    let cases = cases
        .iter()
        .map(|case| {
            let expr = case
                .get("expr")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "each corpus case must carry `expr`".to_string())?;
            let expected = case
                .get("expected")
                .and_then(toml::Value::as_bool)
                .ok_or_else(|| "each corpus case must carry `expected`".to_string())?;
            Ok((expr.to_string(), expected))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok((toml_to_json(context), cases))
}

/// TOML to JSON with the one fixture-specific rule: the string `null` is the
/// corpus' null value, matching how the native fixture test reads it.
fn toml_to_json(value: &toml::Value) -> Value {
    match value {
        toml::Value::String(value) if value == "null" => Value::Null,
        toml::Value::String(value) => Value::String(value.clone()),
        toml::Value::Integer(value) => json!(value),
        toml::Value::Float(value) => json!(value),
        toml::Value::Boolean(value) => Value::Bool(*value),
        toml::Value::Datetime(value) => Value::String(value.to_string()),
        toml::Value::Array(values) => Value::Array(values.iter().map(toml_to_json).collect()),
        toml::Value::Table(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), toml_to_json(value)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    fn value_bag() -> ValueBag {
        let mut inputs = BTreeMap::new();
        inputs.insert("name".into(), Value::String("  Mixed Case  ".into()));
        inputs.insert(
            "tags".into(),
            Value::Array(vec![
                Value::String("b".into()),
                Value::String("a".into()),
                Value::String("b".into()),
            ]),
        );
        inputs.insert(
            "scores".into(),
            Value::Array(vec![json!(3), json!(1), json!(2)]),
        );
        inputs.insert("nested".into(), json!({"rows": [{"v": 1}, {"v": 2}]}));
        ValueBag::with_inputs(inputs)
    }

    fn eval_value(case: &str) -> Value {
        value_bag()
            .eval_value(case)
            .unwrap_or_else(|error| panic!("expression `{case}` should evaluate: {error}"))
    }

    #[test]
    fn expression_paths_support_array_indices() {
        assert_eq!(eval_value("inputs.tags.0"), json!("b"));
        assert_eq!(eval_value("inputs.tags.2"), json!("b"));
        assert_eq!(eval_value("inputs.nested.rows.1.v"), json!(2));
        assert_eq!(eval_value("inputs.tags.9"), Value::Null);
        assert_eq!(eval_value("inputs.name.0"), Value::Null);
    }

    #[test]
    fn expression_string_functions_evaluate() {
        assert_eq!(eval_value("upper(inputs.name)"), json!("  MIXED CASE  "));
        assert_eq!(eval_value("lower(inputs.name)"), json!("  mixed case  "));
        assert_eq!(eval_value("trim(inputs.name)"), json!("Mixed Case"));
        assert_eq!(
            eval_value("starts_with(inputs.name, '  Mix')"),
            Value::Bool(true)
        );
        assert_eq!(
            eval_value("ends_with(inputs.name, 'Case  ')"),
            Value::Bool(true)
        );
        assert_eq!(
            eval_value("replace(inputs.name, 'Mixed', 'Plain')"),
            json!("  Plain Case  ")
        );
        assert_eq!(eval_value("split('a,b,c', ',')"), json!(["a", "b", "c"]));
        assert_eq!(eval_value("join(split('a,b', ','), '-')"), json!("a-b"));
        assert_eq!(eval_value("join(inputs.tags, ',')"), json!("b,a,b"));
    }

    #[test]
    fn expression_collection_functions_evaluate() {
        assert_eq!(eval_value("first(inputs.tags)"), json!("b"));
        assert_eq!(eval_value("last(inputs.tags)"), json!("b"));
        assert_eq!(eval_value("first(split('', ','))"), json!(""));
        assert_eq!(eval_value("keys(inputs.nested)"), json!(["rows"]));
        assert_eq!(eval_value("reverse(inputs.tags)"), json!(["b", "a", "b"]));
        assert_eq!(eval_value("unique(inputs.tags)"), json!(["b", "a"]));
        assert_eq!(eval_value("sort(inputs.tags)"), json!(["a", "b", "b"]));
        assert_eq!(eval_value("sort(inputs.scores)"), json!([1, 2, 3]));
        assert_eq!(
            eval_value("flatten([inputs.tags, ['c']])"),
            json!(["b", "a", "b", "c"])
        );
        assert_eq!(
            eval_value("values(inputs.nested)"),
            json!([[{"v": 1}, {"v": 2}]])
        );
    }

    #[test]
    fn expression_scalar_helpers_evaluate() {
        assert_eq!(eval_value("empty('')"), Value::Bool(true));
        assert_eq!(eval_value("empty(inputs.tags)"), Value::Bool(false));
        assert_eq!(eval_value("empty(inputs.missing)"), Value::Bool(true));
        assert_eq!(
            eval_value("default(inputs.missing, 'fallback')"),
            json!("fallback")
        );
        assert_eq!(
            eval_value("default(inputs.name, 'fallback')"),
            json!("  Mixed Case  ")
        );
        assert_eq!(eval_value("sum(inputs.scores)"), json!(6.0));
        // `min` and `max` return an element of the array, so an integer
        // array yields an integer; the value compares equal to the float
        // it would have been before.
        assert_eq!(eval_value("min(inputs.scores)"), json!(1));
        assert_eq!(eval_value("max(inputs.scores)"), json!(3));
        assert_eq!(eval_value("min([])"), Value::Null);
    }

    #[test]
    fn expression_function_arity_and_type_errors_are_explicit() {
        for case in [
            "upper(1)",
            "first(inputs.name)",
            "keys(inputs.tags)",
            "sort([1, 'a'])",
            "sum(['a'])",
            "join([1, 2], ',')",
            "unknown_fn(1)",
            "len()",
        ] {
            assert!(
                value_bag().eval_value(case).is_err(),
                "expression `{case}` should fail"
            );
        }
    }

    #[test]
    fn expression_input_byte_limit_is_typed_and_explicit() {
        let expression = Expr("x".repeat(MAX_EXPRESSION_BYTES + 1));
        let error = ValueBag::default()
            .eval_bool_typed(Some(&expression))
            .expect_err("oversized expression should fail");
        assert_eq!(
            error,
            ExprError::InputTooLarge {
                bytes: MAX_EXPRESSION_BYTES + 1,
                limit: MAX_EXPRESSION_BYTES,
            }
        );
    }

    #[test]
    fn expression_token_limit_is_typed_and_explicit() {
        let expression = (0..MAX_EXPRESSION_TOKENS)
            .map(|_| "true")
            .collect::<Vec<_>>()
            .join(" ");
        let error = ValueBag::default()
            .eval_bool_typed(Some(&Expr(expression)))
            .expect_err("oversized token stream should fail");
        assert!(matches!(error, ExprError::TooManyTokens { .. }));
    }

    #[test]
    fn expression_parenthesis_and_unary_depth_limits_are_typed() {
        let nested = format!(
            "{}true{}",
            "(".repeat(MAX_EXPRESSION_DEPTH + 1),
            ")".repeat(MAX_EXPRESSION_DEPTH + 1)
        );
        let error = ValueBag::default()
            .eval_bool_typed(Some(&Expr(nested)))
            .expect_err("deep parenthesized expression should fail");
        assert!(matches!(error, ExprError::TooDeep { .. }));

        let unary = format!("{}true", "!".repeat(MAX_EXPRESSION_DEPTH + 1));
        let error = ValueBag::default()
            .eval_bool_typed(Some(&Expr(unary)))
            .expect_err("deep unary expression should fail");
        assert!(matches!(error, ExprError::TooDeep { .. }));
    }

    #[test]
    fn expression_node_limit_is_typed_and_explicit() {
        let terms = MAX_EXPRESSION_NODES / 4 + 2;
        let expression = (0..terms)
            .map(|_| "true == true")
            .collect::<Vec<_>>()
            .join(" && ");
        let error = ValueBag::default()
            .eval_bool_typed(Some(&Expr(expression)))
            .expect_err("oversized AST should fail");
        assert!(matches!(error, ExprError::TooManyNodes { .. }));
    }

    fn corpus_bag() -> ValueBag {
        let mut inputs = BTreeMap::new();
        inputs.insert("enabled".into(), json!(true));
        inputs.insert("disabled".into(), json!(false));
        inputs.insert("name".into(), json!("alpha"));
        inputs.insert("other".into(), json!("beta"));
        inputs.insert("count".into(), json!(3));
        inputs.insert("limit".into(), json!(5));
        inputs.insert("zero".into(), json!(0));
        inputs.insert("nullish".into(), Value::Null);
        inputs.insert("object".into(), json!({ "ready": true, "rank": 7 }));
        let mut bag = ValueBag::with_inputs(inputs);
        bag.set_step_output(
            "render",
            json!({
                "ready": true,
                "status": "ok",
                "count": 2,
                "nested": { "flag": false }
            }),
        );
        bag.set_step_output("empty", Value::Null);
        bag.set_step_status("render", "succeeded");
        bag.set_item(Some(json!({
            "name": "site-a",
            "enabled": true,
            "priority": 10,
            "meta": { "tier": "gold" }
        })));
        bag
    }

    #[test]
    fn numeric_equality_agrees_across_scalar_contains_and_unique() {
        // One equality relation: a TOML/JSON integer input must compare
        // like the same numeric literal under `==`, array `contains`,
        // nested array equality, and `unique` deduplication.
        let bag = corpus_bag();
        for (expr, expected) in [
            ("inputs.count == 3", true),
            ("inputs.count == 3.0", true),
            ("inputs.count != 3.0", false),
            ("contains([inputs.count], 3)", true),
            ("contains([inputs.count], 3.0)", true),
            ("contains([3.0], inputs.count)", true),
            ("[inputs.count] == [3]", true),
            ("[inputs.count] == [3.0]", true),
            ("[[inputs.count]] == [[3.0]]", true),
            ("len(unique([inputs.count, 3])) == 1", true),
            ("len(unique([inputs.count, 3.0])) == 1", true),
            ("len(unique([inputs.count, 4])) == 2", true),
            ("inputs.count == '3'", false),
            ("[inputs.count] == [4]", false),
        ] {
            assert_eq!(
                bag.eval_bool(Some(&Expr(expr.into())))
                    .expect("equality probe should evaluate"),
                expected,
                "numeric equality must agree for `{expr}`"
            );
        }
        // Objects compare recursively too: same shape with mixed integer
        // and float representations compares equal.
        let mut inputs = BTreeMap::new();
        inputs.insert("left".into(), json!({ "rank": 7, "tags": [1, 2] }));
        inputs.insert("right".into(), json!({ "rank": 7.0, "tags": [1.0, 2.0] }));
        let bag = ValueBag::with_inputs(inputs);
        assert!(
            bag.eval_bool(Some(&Expr("inputs.left == inputs.right".into())))
                .expect("object probe should evaluate"),
            "structurally equal objects must compare equal across numeric representations"
        );
        let mut inputs = BTreeMap::new();
        inputs.insert(
            "rows".into(),
            json!([
                { "rank": 7, "tags": [1, 2] },
                { "tags": [1.0, 2.0], "rank": 7.0 },
                { "rank": 8, "tags": [1, 2] }
            ]),
        );
        let bag = ValueBag::with_inputs(inputs);
        assert_eq!(
            bag.eval_value("unique(inputs.rows)")
                .expect("nested unique should evaluate"),
            json!([
                { "rank": 7, "tags": [1, 2] },
                { "rank": 8, "tags": [1, 2] }
            ]),
            "unique must preserve first occurrence and recursive numeric equality"
        );
    }

    #[test]
    fn numeric_comparison_keeps_distinct_large_integers_distinct() {
        // Two exact integers above 2^53 are distinct values, so no
        // comparison may round them into equality, and the one relation
        // must hold for `==`/`!=`, `contains`, `unique` and ordering alike.
        let mut inputs = BTreeMap::new();
        inputs.insert("big".into(), json!(9007199254740993i64));
        inputs.insert("smaller".into(), json!(9007199254740992i64));
        let bag = ValueBag::with_inputs(inputs);
        for (expr, expected) in [
            ("inputs.big == inputs.smaller", false),
            ("inputs.big != inputs.smaller", true),
            ("contains([inputs.smaller], inputs.big)", false),
            ("len(unique([inputs.big, inputs.smaller])) == 2", true),
            ("inputs.big > inputs.smaller", true),
            ("inputs.big < inputs.smaller", false),
            ("inputs.big == 9007199254740993", true),
            ("9007199254740993 == 9007199254740992", false),
            // A leading zero must not degrade an exact integer to f64.
            ("09007199254740993 == 9007199254740992", false),
            ("09007199254740993 == 9007199254740993", true),
            ("-9007199254740993 == -9007199254740992", false),
            ("-9007199254740993 != -9007199254740992", true),
        ] {
            assert_eq!(
                bag.eval_bool(Some(&Expr(expr.into())))
                    .expect("numeric comparison probe should evaluate"),
                expected,
                "exact numeric comparison must hold for `{expr}`"
            );
        }
    }

    #[test]
    fn sort_validates_every_element_type_whatever_the_array_length() {
        // An element's type must not depend on the array's length: the
        // pairwise scan only sees elements that have a neighbour, so a
        // singleton of an unsupported type has to be refused on its own.
        for case in ["sort([null])", "sort([[1]])", "sort([1, null])"] {
            assert!(
                value_bag().eval_value(case).is_err(),
                "expression `{case}` should fail"
            );
        }
        assert_eq!(eval_value("sort([1])"), json!([1]));
        assert_eq!(eval_value("sort([true])"), json!([true]));
    }

    #[test]
    fn ordering_functions_share_array_validation_and_empty_behavior() {
        for name in ["sort", "min", "max"] {
            assert_eq!(
                eval_value(&format!("{name}([])")),
                if name == "sort" {
                    json!([])
                } else {
                    Value::Null
                }
            );
            for items in [
                "[null]",
                "[[]]",
                "[inputs.nested]",
                "[1, 'a']",
                "[true, 1]",
                "['a', false]",
            ] {
                let case = format!("{name}({items})");
                assert!(value_bag().eval_value(&case).is_err(), "{case}");
            }
        }
        assert_eq!(
            eval_value("sort([true, false, true])"),
            json!([false, true, true])
        );
    }

    #[test]
    fn ordering_accepts_numeric_singletons_at_representation_boundaries() {
        // Without arbitrary_precision, Number holds i64/u64 or finite f64.
        // Self-comparison must accept every representation, including floats
        // outside exact_integer's range, subnormals and signed zero.
        let mut values = vec![json!(i64::MIN), json!(u64::MAX)];
        for number in [
            -f64::MAX,
            f64::MAX,
            -2.0_f64.powi(127),
            2.0_f64.powi(127),
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            -f64::from_bits(1),
            -0.0,
            0.0,
            0.5,
        ] {
            values.push(serde_json::Number::from_f64(number).unwrap().into());
        }
        for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(serde_json::Number::from_f64(number).is_none());
        }
        for value in values {
            let bag = ValueBag::with_inputs(BTreeMap::from([("number".into(), value.clone())]));
            for name in ["sort", "min", "max"] {
                let case = format!("{name}([inputs.number])");
                let expected = if name == "sort" {
                    json!([value])
                } else {
                    value.clone()
                };
                assert_eq!(bag.eval_value(&case).unwrap(), expected, "{case}: {value}");
            }
        }
    }

    #[test]
    fn min_and_max_choose_an_element_exactly() {
        // The reduction compares the values as they are, so two distinct
        // large integers are not rounded into one, and the result is an
        // element the array holds.
        assert_eq!(
            eval_value("max([9007199254740992, 9007199254740993])"),
            json!(9007199254740993u64)
        );
        assert_eq!(
            eval_value("min([9007199254740993, 9007199254740994])"),
            json!(9007199254740993u64)
        );
        assert_eq!(
            eval_value("last(sort([9007199254740992, 9007199254740993]))"),
            json!(9007199254740993u64)
        );
    }

    #[test]
    fn min_and_max_refuse_an_element_they_cannot_order() {
        // Every element's type is checked on its own, so a singleton of an
        // unsupported type is refused like the same element in a longer
        // array. Only an empty array yields null.
        for case in [
            "min([null])",
            "max([null])",
            "min([[1]])",
            "max([[1, 2]])",
            "min([1, null])",
            "max([1, 'a'])",
        ] {
            assert!(
                value_bag().eval_value(case).is_err(),
                "expression `{case}` should fail"
            );
        }
        // The types the ordering functions accept are ordered among
        // themselves.
        assert_eq!(eval_value("min(['b', 'a'])"), json!("a"));
        assert_eq!(eval_value("max(['b', 'a'])"), json!("b"));
        assert_eq!(eval_value("min([true, false])"), json!(false));
        assert_eq!(eval_value("max([true, false])"), json!(true));
    }

    #[test]
    fn the_unary_minus_preserves_number_representation() {
        for (expression, expected, is_float) in [
            ("-3", -3.0, false),
            ("-3.0", -3.0, true),
            ("-3.5", -3.5, true),
            ("-0.0", -0.0, true),
        ] {
            let value = eval_value(expression);
            let number = value.as_number().expect("negation returns a number");
            assert_eq!(number.is_f64(), is_float, "{expression}");
            assert_eq!(number.is_i64(), !is_float, "{expression}");
            assert!(!number.is_u64(), "{expression}");
            let actual = number.as_f64().expect("number fits a double");
            assert_eq!(actual, expected, "{expression}");
            assert!(actual.is_sign_negative(), "{expression}");
            if !is_float {
                assert_eq!(number.as_i64(), Some(-3));
            }
        }
    }

    #[test]
    fn the_unary_minus_does_not_overflow_on_the_largest_negative_number() {
        // A float at -2^127 must stay on the float path: its positive
        // counterpart cannot fit in i128, but is a finite double.
        let mut inputs = BTreeMap::new();
        inputs.insert(
            "huge".into(),
            serde_json::Number::from_f64(-1.7014118346046923e38)
                .expect("the magnitude is a finite double")
                .into(),
        );
        let bag = ValueBag::with_inputs(inputs);
        assert_eq!(
            bag.eval_value("-inputs.huge")
                .expect("negating the largest negative double must not fail"),
            json!(1.7014118346046923e38)
        );
    }

    #[test]
    fn the_unary_minus_keeps_an_integer_exact_or_refuses_it() {
        // The negation of an integer keeps its exact value while the JSON
        // number type can hold it: the smallest signed integer negates
        // into the unsigned range, and the largest unsigned integer has
        // no exact negation, which is refused rather than rounded.
        let mut inputs = BTreeMap::new();
        inputs.insert(
            "smallest_signed".into(),
            serde_json::Number::from(i64::MIN).into(),
        );
        inputs.insert(
            "two_to_the_63".into(),
            serde_json::Number::from(1u64 << 63).into(),
        );
        inputs.insert(
            "largest_unsigned".into(),
            serde_json::Number::from(u64::MAX).into(),
        );
        let bag = ValueBag::with_inputs(inputs);
        assert_eq!(
            bag.eval_value("-inputs.smallest_signed")
                .expect("negating the smallest signed integer must not fail"),
            json!(9223372036854775808u64)
        );
        assert_eq!(
            bag.eval_value("-inputs.two_to_the_63")
                .expect("negating 2^63 must not fail"),
            json!(-9223372036854775808i64)
        );
        assert!(
            bag.eval_value("-inputs.largest_unsigned").is_err(),
            "an integer whose negation has no exact form should fail"
        );
    }

    #[test]
    fn an_integer_literal_the_json_number_cannot_hold_is_refused() {
        // A literal above the JSON number type's integer range would
        // arrive as a rounded double, so it is refused rather than stated
        // approximately.
        for expression in [
            "18446744073709551617 == 18446744073709551616",
            // A leading zero must not reopen the lossy f64 fallback for a
            // magnitude the exact integer path refuses.
            "018446744073709551617 == 18446744073709551616",
        ] {
            assert!(
                value_bag().eval_value(expression).is_err(),
                "an out-of-range integer literal should fail for `{expression}`"
            );
        }
    }

    #[test]
    fn shared_expr_corpus_fixture_matches_expected_results() {
        let fixture = include_str!("../../../fixtures/expr-corpus.toml");
        let parsed =
            toml::from_str::<toml::Value>(fixture).expect("expression corpus fixture should parse");
        let context = parsed
            .get("context")
            .expect("fixture should contain context");
        let inputs = json_from_toml(
            context
                .get("inputs")
                .expect("fixture should contain context.inputs"),
        );
        let mut bag = ValueBag::with_inputs(
            inputs
                .as_object()
                .expect("context.inputs should be an object")
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        );
        let steps = context
            .get("steps")
            .expect("fixture should contain context.steps")
            .as_table()
            .expect("context.steps should be a table");
        for (id, value) in steps {
            if let Some(output) = value.get("output") {
                bag.set_step_output(id, json_from_toml(output));
            }
        }
        bag.set_item(Some(json_from_toml(
            context
                .get("item")
                .expect("fixture should contain context.item"),
        )));
        let cases = parsed
            .get("cases")
            .and_then(toml::Value::as_array)
            .expect("fixture should contain cases");
        assert!(cases.len() >= 50, "expression corpus must have 50+ cases");
        // Every case runs: mismatches collect and report together, so one
        // failure never masks another.
        let mut diverged = Vec::new();
        for case in cases {
            let expr = case
                .get("expr")
                .and_then(toml::Value::as_str)
                .expect("case should contain expr");
            let expected = case
                .get("expected")
                .and_then(toml::Value::as_bool)
                .expect("case should contain expected");
            if bag.eval_bool(Some(&Expr(expr.into()))).unwrap() != expected {
                diverged.push(expr.to_string());
            }
        }
        assert!(
            diverged.is_empty(),
            "expression corpus diverged: {}",
            diverged.join(", ")
        );
    }

    fn json_from_toml(value: &toml::Value) -> Value {
        toml_to_json(value)
    }

    #[test]
    fn expression_corpus_bool_cases() {
        let bag = corpus_bag();
        let cases: &[(&str, &str, bool)] = &[
            ("expr_corpus_absent_expression_is_true", "", false),
            (
                "expr_corpus_or_false_true",
                "inputs.disabled || inputs.enabled",
                true,
            ),
            (
                "expr_corpus_and_precedence_left_split",
                "inputs.enabled && inputs.count == 3",
                true,
            ),
            (
                "expr_corpus_or_precedence_left_split",
                "inputs.disabled || inputs.count == 3",
                true,
            ),
            (
                "expr_corpus_string_order_ge_equal",
                "inputs.name >= 'alpha'",
                true,
            ),
            (
                "expr_corpus_number_decimal_equal",
                "inputs.count == 3.0",
                true,
            ),
            (
                "expr_corpus_bool_not_equal_false",
                "inputs.enabled != false",
                true,
            ),
            (
                "expr_corpus_path_to_path_number_equal",
                "inputs.count != inputs.limit",
                true,
            ),
            (
                "expr_corpus_right_literal_whitespace_trimmed",
                "inputs.name ==   'alpha'  ",
                true,
            ),
            (
                "expr_corpus_left_path_whitespace_trimmed",
                "  inputs.count   >= 3",
                true,
            ),
            (
                "expr_corpus_neq_with_type_mismatch",
                "inputs.name != inputs.count",
                true,
            ),
            (
                "expr_corpus_non_empty_string_is_truthy",
                "inputs.name",
                true,
            ),
            (
                "expr_corpus_non_zero_number_is_truthy",
                "inputs.count",
                true,
            ),
            (
                "expr_corpus_unknown_left_path_is_null",
                "inputs.missing == true",
                false,
            ),
            (
                "expr_parentheses_override_precedence",
                "inputs.disabled && (inputs.count == 3 || inputs.enabled)",
                false,
            ),
            (
                "expr_nested_parentheses",
                "(inputs.disabled || inputs.enabled) && (3 < inputs.limit)",
                true,
            ),
            (
                "expr_prefix_not_binds_tighter_than_equality",
                "!inputs.disabled == true",
                true,
            ),
            (
                "expr_literal_can_be_comparison_left_operand",
                "3 < inputs.limit",
                true,
            ),
            (
                "expr_arithmetic_obeys_precedence",
                "inputs.count + 2 * 2 == 7",
                true,
            ),
            (
                "expr_contains_and_len_functions",
                "contains(inputs.name, 'ph') && len(inputs.name) == 5",
                true,
            ),
            (
                "expr_escaped_quote_in_string",
                "contains(\"it\\\'s alpha\", inputs.name)",
                true,
            ),
            (
                "expr_step_status_is_available",
                "steps.render.status == 'succeeded'",
                true,
            ),
        ];
        let mut diverged = Vec::new();
        for (name, expr, expected) in cases {
            if bag.eval_bool(Some(&Expr((*expr).into()))).unwrap() != *expected {
                diverged.push(*name);
            }
        }
        assert!(
            diverged.is_empty(),
            "bool cases diverged: {}",
            diverged.join(", ")
        );
    }

    #[test]
    fn expression_corpus_error_cases() {
        let bag = corpus_bag();
        let cases: &[(&str, &str, &str)] = &[
            (
                "expr_corpus_unsupported_literal_errors",
                "inputs.name == alpha",
                "unsupported literal",
            ),
            (
                "expr_corpus_ordering_boolean_errors",
                "inputs.enabled > false",
                "not valid for booleans",
            ),
            (
                "expr_corpus_ordering_null_errors",
                "inputs.nullish > null",
                "not valid for null",
            ),
            (
                "expr_corpus_ordering_type_mismatch_errors",
                "inputs.name > 3",
                "type mismatch",
            ),
            (
                "expr_corpus_unexpected_character_errors",
                "inputs.name == {1}",
                "unexpected character",
            ),
        ];
        let mut diverged = Vec::new();
        for (name, expr, needle) in cases {
            match bag.eval_bool(Some(&Expr((*expr).into()))) {
                Err(error) if error.contains(*needle) => {}
                Err(error) => diverged.push(format!("{name}: {error}")),
                Ok(value) => diverged.push(format!("{name}: unexpectedly ok ({value:?})")),
            }
        }
        assert!(
            diverged.is_empty(),
            "error cases diverged: {}",
            diverged.join(", ")
        );
    }
}
