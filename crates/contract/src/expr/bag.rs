use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use super::error::ExprError;
use super::eval::EvaluationBudget;
use super::lexer::{ensure_expression_bytes, eval_expression, tokenize};
use super::parser::{ExpressionNode, Parser};
use super::read::{ReadDependency, ReadIdentity, ReadKind, ReadOwner, ReadRecorder, ReadTrace};
use schemars::JsonSchema;

#[derive(Serialize)]
struct StepReadView<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<&'a Value>,
}

/// Borrowed canonical view used only to hash the whole `steps` collection.
/// It preserves the template snapshot's sorted object shape without cloning
/// every output merely to record a missing-path dependency.
struct StepsReadView<'a>(&'a ValueBag);

impl Serialize for StepsReadView<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        let bag = self.0;
        let mut ids = std::collections::BTreeSet::new();
        ids.extend(bag.steps.keys());
        ids.extend(bag.reasons.keys());
        ids.extend(bag.statuses.keys());
        let mut map = serializer.serialize_map(Some(ids.len()))?;
        for id in ids {
            let step = StepReadView {
                output: bag.steps.get(id),
                reason: bag.reasons.get(id),
                status: bag.statuses.get(id),
            };
            map.serialize_entry(id, &step)?;
        }
        map.end()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(transparent)]
pub struct Expr(pub String);

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct ValueBag {
    #[serde(default)]
    inputs: BTreeMap<String, Value>,
    #[serde(default)]
    steps: BTreeMap<String, Value>,
    #[serde(default)]
    statuses: BTreeMap<String, Value>,
    #[serde(default)]
    reasons: BTreeMap<String, Value>,
    #[serde(default)]
    item: Option<Value>,
    #[serde(skip)]
    reads: ReadRecorder,
    /// Bound is deployment policy and is rebound on run admission/resume.
    #[serde(skip)]
    expression_expansion_limit_bytes: Option<usize>,
}

// Parallel/nested bags inherit the budget, never their parent's read history.
impl Clone for ValueBag {
    fn clone(&self) -> Self {
        Self {
            inputs: self.inputs.clone(),
            steps: self.steps.clone(),
            statuses: self.statuses.clone(),
            reasons: self.reasons.clone(),
            item: self.item.clone(),
            reads: self.reads.fork(),
            expression_expansion_limit_bytes: self.expression_expansion_limit_bytes,
        }
    }
}

/// Borrowed attribution scope. Drop restores the previous owner, not history.
pub struct ValueBagReadScope<'a> {
    bag: &'a mut ValueBag,
    previous: ReadRecorder,
}
impl std::ops::Deref for ValueBagReadScope<'_> {
    type Target = ValueBag;
    fn deref(&self) -> &ValueBag {
        self.bag
    }
}
impl std::ops::DerefMut for ValueBagReadScope<'_> {
    fn deref_mut(&mut self) -> &mut ValueBag {
        self.bag
    }
}
impl Drop for ValueBagReadScope<'_> {
    fn drop(&mut self) {
        self.bag.reads = self.previous.clone();
    }
}

impl ValueBag {
    /// Compare captured value evidence without recording reads or interpreting
    /// dots in stored segments. Workspace-file evidence belongs to the engine.
    /// None means the evidence has no supported value identity.
    pub fn matches_dependency(&self, dependency: &ReadDependency) -> Option<bool> {
        if !matches!(dependency.kind, ReadKind::Lookup | ReadKind::Collection)
            || dependency.identity == ReadIdentity::Unsupported
            || (dependency.identity == ReadIdentity::Present && dependency.kind != ReadKind::Lookup)
        {
            return None;
        }
        use std::borrow::Cow;
        let parts = dependency
            .path
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        // These partial paths have two historical read views: expressions
        // require a child field, while templates expose a collection. Missing
        // evidence cannot distinguish those views once a collection exists.
        // Refuse that ambiguity rather than silently preserving a changed read.
        if dependency.kind == ReadKind::Lookup
            && dependency.identity == ReadIdentity::Missing
            && (matches!(parts.as_slice(), ["inputs"] | ["steps"])
                || matches!(parts.as_slice(), ["steps", id] if self.steps.contains_key(*id)
                    || self.statuses.contains_key(*id) || self.reasons.contains_key(*id)))
        {
            return None;
        }
        let current = match parts.as_slice() {
            [] => Some(Cow::Owned(self.template_snapshot())),
            ["inputs"] => Some(Cow::Owned(serde_json::json!(self.inputs))),
            ["inputs", key, rest @ ..] => self
                .inputs
                .get(*key)
                .and_then(|value| Self::descend(value, rest))
                .map(Cow::Borrowed),
            ["steps"] => Some(Cow::Owned(self.steps_snapshot())),
            ["steps", id] => self.step_snapshot(id).map(Cow::Owned),
            ["steps", id, field, rest @ ..] => {
                let value = match *field {
                    "output" => self.steps.get(*id),
                    "status" => self.statuses.get(*id),
                    "reason" => self.reasons.get(*id),
                    _ => None,
                };
                value
                    .and_then(|value| Self::descend(value, rest))
                    .map(Cow::Borrowed)
            }
            ["item", rest @ ..] => {
                // Expressions see an absent item as missing; templates expose
                // its null placeholder. The stored identity distinguishes the
                // two existing read views without inventing a path spelling.
                let item = self.item.as_ref().or_else(|| {
                    (dependency.identity != ReadIdentity::Missing).then_some(&Value::Null)
                });
                item.and_then(|value| Self::descend(value, rest))
                    .map(Cow::Borrowed)
            }
            _ => return None,
        };
        Some(match &dependency.identity {
            ReadIdentity::Present => {
                matches!(current.as_deref(), Some(Value::Array(_) | Value::Object(_)))
            }
            identity => ReadIdentity::of(current.as_deref()) == *identity,
        })
    }

    pub fn read_scope(&mut self, owner: ReadOwner) -> ValueBagReadScope<'_> {
        let previous = self.reads.clone();
        self.reads = self.reads.for_owner(owner);
        ValueBagReadScope {
            bag: self,
            previous,
        }
    }

    pub fn eval_bool_scoped(
        &mut self,
        owner: ReadOwner,
        expr: Option<&Expr>,
    ) -> Result<bool, String> {
        self.read_scope(owner).eval_bool(expr)
    }

    pub fn eval_value_scoped(&mut self, owner: ReadOwner, source: &str) -> Result<Value, String> {
        self.read_scope(owner).eval_value(source)
    }

    pub fn read_recorder(&self) -> ReadRecorder {
        self.reads.clone()
    }

    pub fn read_trace(&self) -> ReadTrace {
        self.reads.snapshot()
    }

    pub fn with_inputs(inputs: BTreeMap<String, Value>) -> Self {
        Self {
            inputs,
            steps: BTreeMap::new(),
            statuses: BTreeMap::new(),
            reasons: BTreeMap::new(),
            item: None,
            reads: ReadRecorder::default(),
            expression_expansion_limit_bytes: None,
        }
    }

    pub fn set_step_output(&mut self, id: impl Into<String>, value: Value) {
        self.steps.insert(id.into(), value);
    }

    /// Publishes a step output under the node's output alias (or the node
    /// id when unset), optionally also under a second id for namespaced
    /// replays. One shared rule for the sequential, wave, and repair
    /// success paths so they cannot drift apart (E10).
    pub fn publish_step_output(
        &mut self,
        node_id: &str,
        output_alias: Option<&str>,
        output: &Option<Value>,
        extra_alias: Option<&str>,
    ) {
        let Some(value) = output.clone() else {
            return;
        };
        let name = output_alias.unwrap_or(node_id);
        self.set_step_output(name, value.clone());
        if let Some(extra) = extra_alias {
            self.set_step_output(extra, value);
        }
    }

    pub fn set_inputs(&mut self, inputs: BTreeMap<String, Value>) {
        self.inputs = inputs;
    }

    /// Binds the deployment's per-expression materialization budget. Zero is
    /// refused so a malformed policy cannot silently disable expression use.
    pub fn set_expression_expansion_limit_bytes(&mut self, bytes: usize) -> Result<(), String> {
        if bytes == 0 {
            return Err("max_expression_expansion_bytes must be at least 1".into());
        }
        self.expression_expansion_limit_bytes = Some(bytes);
        Ok(())
    }

    fn expression_expansion_limit_bytes(&self) -> usize {
        self.expression_expansion_limit_bytes
            .unwrap_or(policy::DEFAULT_MAX_EXPRESSION_EXPANSION_BYTES)
    }

    pub fn set_step_status(&mut self, id: impl Into<String>, status: impl Into<String>) {
        let id = id.into();
        self.statuses
            .insert(id.clone(), Value::String(status.into()));
        self.reasons.remove(&id);
    }

    /// Sets one folded outcome. Outcome metadata is keyed by canonical node
    /// path; output aliases belong only to `steps` output values.
    pub fn set_step_outcome(
        &mut self,
        id: impl Into<String>,
        status: impl Into<String>,
        reason: Option<Value>,
    ) {
        let id = id.into();
        self.statuses
            .insert(id.clone(), Value::String(status.into()));
        if let Some(reason) = reason {
            self.reasons.insert(id, reason);
        } else {
            self.reasons.remove(&id);
        }
    }

    /// Remove exactly one current node projection, not descendants or history.
    #[doc(hidden)]
    pub fn clear_step_projection(&mut self, owner: &str, output_alias: &str) {
        self.statuses.remove(owner);
        self.reasons.remove(owner);
        self.steps.remove(owner);
        self.steps.remove(output_alias);
    }

    /// Replaces only outcome metadata with the journal-fold projection.
    /// Outputs, inputs, and the foreach item remain live-scope data.
    pub fn sync_outcome_metadata(&mut self, folded: &ValueBag) {
        self.statuses.clone_from(&folded.statuses);
        self.reasons.clone_from(&folded.reasons);
    }

    /// Removes outcome metadata for a node path and its descendants. Path
    /// boundaries are the delimiters used by foreach and repair node paths.
    pub fn clear_step_outcome_subtree(&mut self, prefix: &str) {
        self.statuses
            .retain(|path, _| !Self::path_is_within(path, prefix));
        self.reasons
            .retain(|path, _| !Self::path_is_within(path, prefix));
    }

    /// Refreshes one node-path subtree from folded state without importing
    /// statuses from concurrent foreach siblings.
    pub fn sync_step_outcome_subtree(&mut self, folded: &ValueBag, prefix: &str) {
        self.clear_step_outcome_subtree(prefix);
        self.statuses.extend(
            folded
                .statuses
                .iter()
                .filter(|(path, _)| Self::path_is_within(path, prefix))
                .map(|(path, status)| (path.clone(), status.clone())),
        );
        self.reasons.extend(
            folded
                .reasons
                .iter()
                .filter(|(path, _)| Self::path_is_within(path, prefix))
                .map(|(path, reason)| (path.clone(), reason.clone())),
        );
    }

    fn path_is_within(path: &str, prefix: &str) -> bool {
        path == prefix
            || ["/", "[", "@repair."]
                .iter()
                .any(|separator| path.starts_with(&format!("{prefix}{separator}")))
    }

    pub fn set_item(&mut self, value: Option<Value>) {
        self.item = value;
    }

    pub fn patch_inputs(&mut self, values: BTreeMap<String, Value>) {
        self.inputs.extend(values);
    }

    pub fn patch_step_outputs(&mut self, values: BTreeMap<String, Value>) {
        self.steps.extend(values);
    }

    pub fn patch_step_statuses(&mut self, values: BTreeMap<String, String>) {
        for (key, value) in values {
            self.set_step_status(key, value);
        }
    }

    /// Merges step outputs and statuses produced by a parallel iteration.
    /// Inputs and the loop item are per-iteration context and stay local;
    /// children address their own node ids, so keys are disjoint.
    pub fn absorb(&mut self, other: &ValueBag) {
        self.reads.merge(&other.reads);
        self.steps
            .extend(other.steps.iter().map(|(k, v)| (k.clone(), v.clone())));
        self.statuses
            .extend(other.statuses.iter().map(|(k, v)| (k.clone(), v.clone())));
        self.reasons
            .extend(other.reasons.iter().map(|(k, v)| (k.clone(), v.clone())));
    }

    /// Merges only outputs from an isolated iteration into its parent.
    /// Outcome metadata is projected from the journal after the join instead
    /// of copying potentially stale cloned status maps.
    pub fn absorb_outputs(&mut self, other: &ValueBag) {
        self.reads.merge(&other.reads);
        self.steps
            .extend(other.steps.iter().map(|(k, v)| (k.clone(), v.clone())));
    }

    pub fn item(&self) -> Option<&Value> {
        self.reads.record(
            &["item".into()],
            ReadKind::Collection,
            ReadIdentity::of(self.item.as_ref()),
        );
        self.item.as_ref()
    }

    pub fn inputs(&self) -> &BTreeMap<String, Value> {
        self.reads.record(
            &["inputs".into()],
            ReadKind::Collection,
            ReadIdentity::of(Some(&serde_json::json!(self.inputs))),
        );
        &self.inputs
    }

    pub fn to_json(&self) -> Value {
        let value = self.template_snapshot();
        self.reads
            .record(&[], ReadKind::Collection, ReadIdentity::of(Some(&value)));
        value
    }

    /// Internal bridge for the tracked template adapter only. Any other caller
    /// must use `to_json` so detached reads retain a conservative dependency.
    #[doc(hidden)]
    pub fn template_snapshot(&self) -> Value {
        serde_json::json!({
            "inputs": self.inputs,
            "steps": self.steps_snapshot(),
            "item": self.item,
        })
    }

    fn steps_snapshot(&self) -> Value {
        let mut ids = self
            .steps
            .keys()
            .chain(self.statuses.keys())
            .chain(self.reasons.keys())
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        let steps = ids
            .into_iter()
            .filter_map(|key| self.step_snapshot(key).map(|value| (key.clone(), value)))
            .collect::<BTreeMap<_, _>>();
        serde_json::json!(steps)
    }

    fn step_snapshot(&self, id: &str) -> Option<Value> {
        let mut value = serde_json::Map::new();
        for (field, map) in [
            ("output", &self.steps),
            ("status", &self.statuses),
            ("reason", &self.reasons),
        ] {
            if let Some(entry) = map.get(id) {
                value.insert(field.into(), entry.clone());
            }
        }
        (!value.is_empty()).then_some(Value::Object(value))
    }

    pub fn get_path(&self, path: &str) -> Option<&Value> {
        let step_id = path.strip_prefix("steps.").and_then(|p| self.step_id(p));
        let value = self.resolve_path(path, step_id);
        let segments = match step_id {
            Some(id) => std::iter::once("steps")
                .chain(std::iter::once(id))
                .chain(path["steps.".len() + id.len() + 1..].split('.'))
                .map(str::to_owned)
                .collect::<Vec<_>>(),
            None => path.split('.').map(str::to_owned).collect::<Vec<_>>(),
        };
        if path.starts_with("steps.") && step_id.is_none() {
            // With no known canonical id, dots may belong to the id rather
            // than to fields. Keep the attempted spelling and cover all
            // future additions instead of claiming precise normalization.
            self.reads.record(
                &["steps".into()],
                ReadKind::Collection,
                ReadIdentity::of_serializable(&StepsReadView(self)),
            );
        }
        self.reads
            .record(&segments, ReadKind::Lookup, ReadIdentity::of(value));
        if matches!(value, Some(Value::Array(_) | Value::Object(_))) {
            self.reads
                .record(&segments, ReadKind::Collection, ReadIdentity::of(value));
        }
        value
    }

    fn resolve_path(&self, path: &str, step_id: Option<&str>) -> Option<&Value> {
        let parts: Vec<&str> = path.split('.').collect();
        match parts.first().copied()? {
            "inputs" => Self::descend(self.inputs.get(parts.get(1).copied()?)?, &parts[2..]),
            "steps" => self.get_step_path(path.strip_prefix("steps.")?, step_id?),
            "item" => {
                let item = self.item.as_ref()?;
                Self::descend(item, &parts[1..])
            }
            _ => None,
        }
    }

    /// Resolves the longest known canonical node path before the outcome
    /// field. Repair paths contain dots (`@repair.N`), so splitting the full
    /// expression path on dots would confuse part of the node id with a
    /// field name.
    fn get_step_path(&self, path: &str, id: &str) -> Option<&Value> {
        let fields = path.strip_prefix(id)?.strip_prefix('.')?;
        let mut parts = fields.split('.');
        let value = match parts.next()? {
            "output" => self.steps.get(id)?,
            "status" => self.statuses.get(id)?,
            "reason" => self.reasons.get(id)?,
            _ => return None,
        };
        Self::descend(value, &parts.collect::<Vec<_>>())
    }

    fn step_id<'a>(&'a self, path: &str) -> Option<&'a str> {
        self.steps
            .keys()
            .chain(self.statuses.keys())
            .chain(self.reasons.keys())
            .filter(|id| {
                path.strip_prefix(id.as_str())
                    .is_some_and(|suffix| suffix.starts_with('.'))
            })
            .max_by_key(|id| id.len())
            .map(String::as_str)
    }

    fn descend<'a>(mut value: &'a Value, parts: &[&str]) -> Option<&'a Value> {
        for part in parts {
            match value {
                Value::Array(items) => {
                    let index: usize = part.parse().ok()?;
                    value = items.get(index)?;
                }
                _ => {
                    value = value.get(part)?;
                }
            }
        }
        Some(value)
    }

    pub fn eval_bool(&self, expr: Option<&Expr>) -> Result<bool, String> {
        self.eval_bool_typed(expr)
            .map_err(|error| error.to_string())
    }

    /// Evaluate a value-producing expression (paths, literals, and calls).
    /// Used for `foreach.items`, which also accepts plain dotted paths.
    pub fn eval_value(&self, src: &str) -> Result<Value, String> {
        ensure_expression_bytes(src).map_err(|error| error.to_string())?;
        let mut parser = Parser::new(tokenize(src).map_err(|error| error.to_string())?);
        let expression: ExpressionNode = parser
            .parse_expression(0)
            .map_err(|error| error.to_string())?;
        parser.expect_end().map_err(|error| error.to_string())?;
        let mut budget = EvaluationBudget::new(self.expression_expansion_limit_bytes());
        expression
            .evaluate(self, &mut budget)
            .map_err(|error| error.to_string())
    }

    /// Resolve an exact dotted path before parsing a value-producing
    /// expression. Plain path segments may contain characters the expression
    /// lexer intentionally does not accept; exact-path clones still use the
    /// same per-evaluation materialization budget.
    pub fn eval_value_or_path(&self, source: &str) -> Result<Value, String> {
        if let Some(value) = self.get_path(source) {
            let mut budget = EvaluationBudget::new(self.expression_expansion_limit_bytes());
            return budget.clone_value(value).map_err(|error| error.to_string());
        }
        self.eval_value(source)
    }

    pub fn eval_bool_typed(&self, expr: Option<&Expr>) -> Result<bool, ExprError> {
        let Some(expr) = expr else {
            return Ok(true);
        };
        eval_expression(&expr.0, self, self.expression_expansion_limit_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expression_materialization_is_cumulative_and_checked_before_expansion() {
        let mut bag = ValueBag::with_inputs(BTreeMap::from([
            ("text".into(), Value::String("x".repeat(1024))),
            ("label".into(), Value::String("y".repeat(1024))),
        ]));
        bag.set_expression_expansion_limit_bytes(4096).unwrap();

        let error = bag
            .eval_value("replace(inputs.text, 'x', inputs.label)")
            .expect_err("replace expansion must stop at the configured budget");
        assert!(error.contains("max_expression_expansion_bytes"), "{error}");

        let error = bag
            .eval_bool_typed(Some(&Expr(
                "len(replace(inputs.text, 'x', inputs.label)) > 0".into(),
            )))
            .expect_err("boolean flow conditions must share the materialization budget");
        assert!(error.to_string().contains("max_expression_expansion_bytes"));

        let error = bag
            .eval_value("split(inputs.text, 'x')")
            .expect_err("collection slots must be budgeted before split allocates");
        assert!(error.contains("max_expression_expansion_bytes"), "{error}");

        let mut joined = ValueBag::with_inputs(BTreeMap::from([(
            "parts".into(),
            Value::Array((0..4).map(|_| Value::String("z".repeat(1000))).collect()),
        )]));
        joined.set_expression_expansion_limit_bytes(6144).unwrap();
        let error = joined
            .eval_value("join(inputs.parts, '-')")
            .expect_err("joined string bytes must be budgeted before allocation");
        assert!(error.contains("max_expression_expansion_bytes"), "{error}");

        let mut collection = ValueBag::with_inputs(BTreeMap::from([(
            "rows".into(),
            Value::Array((0..130).map(|_| Value::String("v".into())).collect()),
        )]));
        collection
            .set_expression_expansion_limit_bytes(8192)
            .unwrap();
        let error = collection
            .eval_value("reverse(inputs.rows)")
            .expect_err("collection clones must share the cumulative budget");
        assert!(error.contains("max_expression_expansion_bytes"), "{error}");

        let mut unique = ValueBag::with_inputs(BTreeMap::from([(
            "rows".into(),
            Value::Array(
                (0..21)
                    .map(|index| Value::String(format!("item-{index}")))
                    .collect(),
            ),
        )]));
        unique.set_expression_expansion_limit_bytes(2048).unwrap();
        let error = unique.eval_value("unique(inputs.rows)").expect_err(
            "unique's temporary index and output must share the materialization budget",
        );
        assert!(error.contains("max_expression_expansion_bytes"), "{error}");

        let mut small = ValueBag::with_inputs(BTreeMap::from([(
            "text".into(),
            Value::String("a--b".into()),
        )]));
        small.set_expression_expansion_limit_bytes(4096).unwrap();
        assert_eq!(
            small
                .eval_value("join(split(inputs.text, '--'), '--')")
                .unwrap(),
            Value::String("a--b".into())
        );
    }

    #[test]
    fn exact_paths_with_non_expression_segments_are_budgeted_before_fallback() {
        let mut bag = ValueBag::with_inputs(BTreeMap::from([
            ("customer orders".into(), serde_json::json!(["one", "two"])),
            ("tags".into(), serde_json::json!(["b", "a"])),
        ]));
        bag.set_step_output("集計", serde_json::json!(["done"]));
        bag.set_expression_expansion_limit_bytes(1024).unwrap();

        assert_eq!(
            bag.eval_value_or_path("inputs.customer orders").unwrap(),
            serde_json::json!(["one", "two"])
        );
        assert_eq!(
            bag.eval_value_or_path("steps.集計.output").unwrap(),
            serde_json::json!(["done"])
        );
        assert_eq!(
            bag.eval_value_or_path("sort(inputs.tags)").unwrap(),
            serde_json::json!(["a", "b"])
        );

        bag.set_expression_expansion_limit_bytes(64).unwrap();
        let error = bag
            .eval_value_or_path("inputs.customer orders")
            .expect_err("an exact path clone must respect the expression budget");
        assert!(error.contains("max_expression_expansion_bytes"), "{error}");
    }

    #[test]
    fn missing_step_collection_identity_matches_the_borrowed_snapshot() {
        let mut bag = ValueBag::default();
        bag.set_step_output("large", serde_json::json!({ "payload": "value" }));
        bag.set_step_outcome(
            "finished",
            "failed",
            Some(serde_json::json!({ "code": "failed" })),
        );
        assert_eq!(bag.get_path("steps.missing.output"), None);

        let read = bag
            .read_trace()
            .reads
            .into_iter()
            .find(|read| read.path == ["steps"] && read.kind == ReadKind::Collection)
            .expect("unknown step access records collection identity");
        assert_eq!(
            read.identity,
            ReadIdentity::of(bag.template_snapshot().get("steps"))
        );
    }

    #[test]
    fn captured_dependencies_compare_exact_segments_without_recording() {
        let mut bag = ValueBag::with_inputs(BTreeMap::from([
            ("rows".into(), serde_json::json!([{ "a.b": 1 }])),
            ("unread".into(), serde_json::json!("private")),
        ]));
        bag.set_step_output("node.with.dots", serde_json::json!({ "nested": [7] }));
        let mut dependency = ReadDependency {
            owner: ReadOwner::Node("consumer".into()),
            path: vec![
                "steps".into(),
                "node.with.dots".into(),
                "output".into(),
                "nested".into(),
                "0".into(),
            ],
            kind: ReadKind::Lookup,
            identity: ReadIdentity::of(Some(&serde_json::json!(7))),
        };
        let before = bag.read_trace();
        assert_eq!(bag.matches_dependency(&dependency), Some(true));
        dependency.path = ["inputs", "rows", "0", "a.b"].map(str::to_owned).to_vec();
        dependency.identity = ReadIdentity::of(Some(&serde_json::json!(1)));
        assert_eq!(bag.matches_dependency(&dependency), Some(true));
        bag.patch_inputs(BTreeMap::from([(
            "rows".into(),
            serde_json::json!([{ "a.b": 2 }]),
        )]));
        assert_eq!(bag.matches_dependency(&dependency), Some(false));
        dependency.path.push("missing".into());
        dependency.identity = ReadIdentity::Missing;
        assert_eq!(bag.matches_dependency(&dependency), Some(true));
        dependency.path = ["inputs", "rows"].map(str::to_owned).to_vec();
        dependency.identity = ReadIdentity::Present;
        assert_eq!(bag.matches_dependency(&dependency), Some(true));
        dependency.kind = ReadKind::Collection;
        dependency.identity = ReadIdentity::of(Some(&serde_json::json!([{ "a.b": 2 }])));
        assert_eq!(bag.matches_dependency(&dependency), Some(true));
        bag.patch_inputs(BTreeMap::from([("rows".into(), serde_json::json!([]))]));
        assert_eq!(bag.matches_dependency(&dependency), Some(false));
        dependency.identity = ReadIdentity::Present;
        assert_eq!(bag.matches_dependency(&dependency), None);
        dependency.kind = ReadKind::Lookup;
        assert_eq!(bag.matches_dependency(&dependency), Some(true));
        bag.patch_inputs(BTreeMap::from([("rows".into(), serde_json::json!(0))]));
        assert_eq!(bag.matches_dependency(&dependency), Some(false));
        dependency.identity = ReadIdentity::Unsupported;
        assert_eq!(bag.matches_dependency(&dependency), None);
        dependency.kind = ReadKind::WorkspaceFile;
        assert_eq!(bag.matches_dependency(&dependency), None);
        let after = bag.read_trace();
        assert_eq!(before.reads, after.reads);
        assert_eq!(before.owners, after.owners);
        assert_eq!(before.retained_bytes, after.retained_bytes);
    }

    #[test]
    fn captured_collection_roots_missing_and_item_views_match() {
        let mut bag = ValueBag::default();
        bag.set_step_outcome(
            "node.with.dots",
            "failed",
            Some(serde_json::json!({"code":"failed"})),
        );
        for path in [
            vec![],
            vec!["inputs"],
            vec!["steps"],
            vec!["steps", "node.with.dots"],
        ] {
            let snapshot = bag.template_snapshot();
            let value = ValueBag::descend(&snapshot, &path);
            let read = ReadDependency {
                owner: ReadOwner::Node("consumer".into()),
                path: path.into_iter().map(str::to_owned).collect(),
                kind: ReadKind::Collection,
                identity: ReadIdentity::of(value),
            };
            assert_eq!(bag.matches_dependency(&read), Some(true));
        }
        let mut read = ReadDependency {
            owner: ReadOwner::Node("consumer".into()),
            path: vec!["item".into()],
            kind: ReadKind::Lookup,
            identity: ReadIdentity::Missing,
        };
        assert_eq!(bag.matches_dependency(&read), Some(true));
        read.identity = ReadIdentity::of(Some(&Value::Null));
        assert_eq!(bag.matches_dependency(&read), Some(true));
        bag.set_item(Some(serde_json::json!({"nested":[3]})));
        assert_eq!(bag.matches_dependency(&read), Some(false));
        read.path.extend(["nested".into(), "0".into()]);
        read.identity = ReadIdentity::of(Some(&serde_json::json!(3)));
        assert_eq!(bag.matches_dependency(&read), Some(true));
        read.path = vec!["steps".into(), "node.with.dots".into()];
        read.identity = ReadIdentity::Missing;
        assert_eq!(bag.matches_dependency(&read), None);
        read.path = vec!["unknown_namespace".into()];
        read.identity = ReadIdentity::Missing;
        assert_eq!(bag.matches_dependency(&read), None);
    }

    fn has_read(bag: &ValueBag, path: &[&str], kind: ReadKind, missing: bool) -> bool {
        bag.read_trace().reads.iter().any(|r| {
            r.path == path && r.kind == kind && (r.identity == ReadIdentity::Missing) == missing
        })
    }

    #[test]
    fn expression_reads_are_evaluated_paths_including_missing_and_collections() {
        let mut bag = ValueBag::with_inputs(BTreeMap::from([(
            "rows".into(),
            serde_json::json!([{"name":"a"}]),
        )]));
        let mut scope = bag.read_scope(ReadOwner::Node("node".into()));
        let bag = &mut *scope;
        assert_eq!(bag.eval_value("inputs.rows.0.name").unwrap(), "a");
        assert_eq!(
            bag.eval_value("steps.future.output.name").unwrap(),
            Value::Null
        );
        assert!(
            bag.eval_bool(Some(&Expr("true || inputs.unread".into())))
                .unwrap()
        );
        assert_eq!(
            bag.eval_value("inputs.rows").unwrap(),
            serde_json::json!([{"name":"a"}])
        );
        assert!(has_read(
            bag,
            &["inputs", "rows", "0", "name"],
            ReadKind::Lookup,
            false
        ));
        assert!(has_read(
            bag,
            &["steps", "future", "output", "name"],
            ReadKind::Lookup,
            true
        ));
        assert!(has_read(
            bag,
            &["inputs", "rows"],
            ReadKind::Collection,
            false
        ));
        assert!(
            !bag.read_trace()
                .reads
                .iter()
                .any(|read| read.path.iter().any(|p| p == "unread"))
        );
        bag.set_step_output("future", serde_json::json!({"name":"ready"}));
        assert_eq!(bag.eval_value("steps.future.output.name").unwrap(), "ready");
        bag.set_step_outcome("a@repair.1/child", "failed", None);
        assert_eq!(
            bag.get_path("steps.a@repair.1/child.status"),
            Some(&Value::from("failed"))
        );
        assert!(has_read(
            bag,
            &["steps", "a@repair.1/child", "status"],
            ReadKind::Lookup,
            false
        ));
        assert!(!bag.read_trace().incomplete);
    }

    #[test]
    fn owners_values_parallel_joins_and_direct_reads_are_isolated() {
        let mut parent = ValueBag::with_inputs(BTreeMap::from([("x".into(), Value::from(1))]));
        let public = parent.template_snapshot();
        let serialized = serde_json::to_value(&parent).unwrap();
        let a = ReadOwner::Node("each[0]/child".into());
        let b = ReadOwner::Node("each[1]/child".into());
        parent.eval_value_scoped(a.clone(), "inputs.x").unwrap();
        let mut child = parent.clone();
        assert!(child.read_trace().reads.is_empty());
        assert!(!child.read_trace().complete_for(&a));
        child.patch_inputs(BTreeMap::from([("x".into(), Value::from(2))]));
        let child = std::thread::spawn(move || {
            child.eval_value_scoped(b, "inputs.x").unwrap();
            child
        })
        .join()
        .unwrap();
        assert_eq!(parent.read_trace().reads.len(), 1);
        parent.absorb(&child);
        parent.absorb_outputs(&child); // repeated joins deduplicate
        let trace = parent.read_trace();
        assert_eq!(trace.reads.len(), 2);
        let identities = trace
            .reads
            .iter()
            .map(|r| &r.identity)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(identities.len(), 2);
        assert!(trace.reads.iter().any(|r| r.owner == a));
        assert!(
            trace
                .reads
                .iter()
                .any(|r| r.owner == ReadOwner::Node("each[1]/child".into()))
        );
        assert_eq!(child.read_trace().reads.len(), 1);
        // Same owner and path at two moments retain both value identities.
        parent.patch_inputs(BTreeMap::from([("x".into(), Value::from(3))]));
        parent.eval_value_scoped(a.clone(), "inputs.x").unwrap();
        assert_eq!(parent.read_trace().reads.len(), 3);
        parent.patch_inputs(BTreeMap::from([("x".into(), Value::from(1))]));
        {
            let scope = parent.read_scope(ReadOwner::Node("direct".into()));
            assert_eq!(scope.inputs()["x"], 1);
            assert!(scope.item().is_none());
            assert_eq!(scope.to_json(), public);
        }
        let trace = parent.read_trace();
        for path in [vec!["inputs"], vec!["item"], vec![]] {
            assert!(
                trace
                    .reads
                    .iter()
                    .any(|r| r.owner == ReadOwner::Node("direct".into())
                        && r.path == path
                        && r.kind == ReadKind::Collection)
            );
        }
        assert!(!trace.incomplete);
        // Scope restoration, including panic unwinding, must not attribute to a stale node.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _scope = parent.read_scope(ReadOwner::Node("panicked".into()));
            panic!("unwind scope");
        }));
        parent.get_path("inputs.x");
        assert!(
            parent
                .read_trace()
                .incomplete_owners
                .contains(&ReadOwner::Unscoped)
        );
        assert!(!parent.read_trace().complete_for(&a));
        assert_eq!(parent.to_json(), public);
        assert_eq!(serde_json::to_value(&parent).unwrap(), serialized);
        let restored: ValueBag = serde_json::from_value(serialized).unwrap();
        assert!(restored.read_trace().reads.is_empty());
        parent.read_recorder().set_byte_limit(0);
        assert_eq!(parent.eval_value("inputs.x").unwrap(), Value::from(1));
        assert!(parent.read_trace().incomplete && parent.read_trace().overflow);
        assert!(!parent.read_trace().complete_for(&a));
    }

    #[test]
    fn canonical_outcomes_resolve_repair_paths_and_patch_clears_reason() {
        let mut bag = ValueBag::default();
        let reason = serde_json::json!({ "code": "check_failed", "message": "failed" });
        bag.set_step_outcome("build@repair.1/repair", "failed", Some(reason.clone()));
        assert_eq!(
            bag.get_path("steps.build@repair.1/repair.status"),
            Some(&Value::String("failed".into()))
        );
        assert_eq!(
            bag.get_path("steps.build@repair.1/repair.reason.code"),
            Some(&Value::String("check_failed".into()))
        );
        assert!(
            bag.eval_bool_typed(Some(&Expr(
                "steps.build@repair.1/repair.status == \"failed\"".into()
            )))
            .expect("repair status expression should resolve")
        );
        assert!(
            bag.eval_bool_typed(Some(&Expr(
                "steps.build@repair.1/repair.reason.code == \"check_failed\"".into()
            )))
            .expect("repair reason expression should resolve")
        );

        bag.patch_step_statuses(BTreeMap::from([(
            "build@repair.1/repair".into(),
            "success".into(),
        )]));
        assert_eq!(
            bag.get_path("steps.build@repair.1/repair.status"),
            Some(&Value::String("success".into()))
        );
        assert_eq!(bag.get_path("steps.build@repair.1/repair.reason"), None);
    }

    #[test]
    fn scoped_outcome_sync_preserves_live_values_and_hides_sibling_outcomes() {
        let mut live =
            ValueBag::with_inputs(BTreeMap::from([("name".into(), Value::String("a".into()))]));
        live.set_step_output("live", serde_json::json!({ "value": 1 }));
        live.set_item(Some(Value::String("current".into())));

        live.set_step_outcome(
            "each[0]/stale",
            "failed",
            Some(serde_json::json!({ "code": "execution_failed", "message": "stale" })),
        );
        live.set_step_outcome(
            "each[1]/first",
            "failed",
            Some(serde_json::json!({ "code": "execution_failed", "message": "sibling" })),
        );

        let mut folded = ValueBag::default();
        folded.set_step_outcome("each[0]/first", "success", None);
        folded.set_step_outcome(
            "each[1]/first",
            "failed",
            Some(serde_json::json!({ "code": "execution_failed", "message": "other" })),
        );
        live.clear_step_outcome_subtree("each");
        live.sync_step_outcome_subtree(&folded, "each[0]");

        assert_eq!(
            live.get_path("steps.each[0]/first.status"),
            Some(&Value::String("success".into()))
        );
        assert_eq!(
            live.eval_value("[steps.each[0]/first.status] == ['success']")
                .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(live.get_path("steps.each[1]/first.status"), None);
        assert_eq!(live.get_path("steps.each[0]/stale.status"), None);
        assert_eq!(
            live.get_path("steps.live.output.value"),
            Some(&Value::from(1))
        );
        assert_eq!(live.inputs().get("name").and_then(Value::as_str), Some("a"));
        assert_eq!(live.item().and_then(Value::as_str), Some("current"));
    }
}
