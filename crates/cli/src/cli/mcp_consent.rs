//! Private terminal presentation; never route a URL prompt through tracing or stdout.
use anyhow::Context as _;
use api::{AnswerPayload, ApiError, FormSpec, McpUrlAction};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, IsTerminal, Read, Write};

pub(crate) fn has_terminal() -> bool {
    std::io::stdin().is_terminal() && std::io::stderr().is_terminal()
}

pub(crate) async fn prompt(
    question: FormSpec,
    form_limit: usize,
) -> Result<AnswerPayload, ApiError> {
    // A terminal read cannot portably be interrupted. Don't put it on Tokio's
    // blocking pool, whose shutdown would wait for Enter even after Ctrl+C.
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .spawn(move || {
            let _ = send.send(read_answer(question, form_limit));
        })
        .map_err(|_| not_recorded())?;
    receive
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(not_recorded)
}

fn not_recorded() -> ApiError {
    ApiError::invalid("MCP URL consent was not recorded: expected an explicit terminal response")
}

fn read_answer(question: FormSpec, form_limit: usize) -> anyhow::Result<AnswerPayload> {
    let mut input = std::io::stdin().lock();
    // Do not keep an stderr lock held across a cancellable terminal read.
    let mut display = std::io::stderr();
    let mut values = BTreeMap::new();
    let urls = question.mcp_urls.context("expected an MCP URL question")?;
    if urls.is_empty() {
        writeln!(display, "{}", question.title.escape_debug())?;
        write!(display, "Type continue to check again: ")?;
        display.flush()?;
        anyhow::ensure!(super::plan::read_bounded_confirmation(&mut input)?.trim() == "continue");
    }
    for request in urls {
        // The full validated URL remains visible, but invisible/control chars
        // are escaped so server input cannot spoof terminal output.
        writeln!(
            display,
            "MCP URL consent requested by {}\n  Host: {}\n  URL: {}\n  Message: {}",
            request.requester.escape_debug(),
            request.host.escape_debug(),
            request.url.escape_debug(),
            request.message.escape_debug(),
        )?;
        write!(
            display,
            "If you trust this server, open the link yourself and complete its external interaction. qcg will not open or fetch it. Type accept, decline, or cancel: "
        )?;
        display.flush()?;
        let action = match super::plan::read_bounded_confirmation(&mut input)?.trim() {
            "accept" => McpUrlAction::Accept,
            "decline" => McpUrlAction::Decline,
            "cancel" => McpUrlAction::Cancel,
            _ => anyhow::bail!("no explicit MCP URL choice"),
        };
        values.insert(request.id, json!(action));
    }
    if !question.fields.is_empty() {
        for field in question.fields {
            let label = field.label.as_deref().unwrap_or_default();
            writeln!(
                display,
                "  {}: {}",
                field.id.escape_debug(),
                label.escape_debug()
            )?;
            if let Some(schema) = field.schema {
                writeln!(display, "    Schema: {}", schema.to_string().escape_debug())?;
            }
        }
        write!(
            display,
            "Enter accompanying form values as one JSON object: "
        )?;
        display.flush()?;
        let mut line = String::new();
        (&mut input)
            .take((form_limit as u64).saturating_add(1))
            .read_line(&mut line)?;
        anyhow::ensure!(
            line.len() <= form_limit,
            "MCP URL form input exceeds the journal event limit"
        );
        contract::validate_json_number_tokens(&line).map_err(anyhow::Error::msg)?;
        for (id, value) in serde_json::from_str::<BTreeMap<String, Value>>(&line)? {
            anyhow::ensure!(
                !values.contains_key(&id),
                "form input cannot replace a URL choice"
            );
            values.insert(id, value);
        }
    }
    Ok(AnswerPayload { values })
}
