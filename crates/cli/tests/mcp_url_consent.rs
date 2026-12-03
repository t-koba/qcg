#![cfg(target_os = "linux")]

#[path = "../../../tests/support/mcp_url.rs"]
mod mcp_url_fixture;

use camino::{Utf8Path, Utf8PathBuf};
use engine::{Interaction, RunState, TerminalState};
use mcp_url_fixture::{BINDING, GENERATOR, MESSAGE, OPAQUE, URL, providers, reply};
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::os::fd::{AsRawFd, FromRawFd};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

struct Fixture {
    root: Utf8PathBuf,
    calls: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn new(action: &'static str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn({
            let calls = calls.clone();
            async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    tokio::time::timeout(Duration::from_secs(5), async {
                        let mut socket = BufReader::new(socket);
                        let mut line = String::new();
                        socket.read_line(&mut line).await.unwrap();
                        assert!(line.starts_with("POST /mcp "));
                        let mut length = 0;
                        loop {
                            line.clear();
                            assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                            if line == "\r\n" {break;}
                            if let Some((name, value)) = line.split_once(':')
                                && name.eq_ignore_ascii_case("content-length")
                            {
                                length = value.trim().parse().unwrap();
                            }
                        }
                        assert!((1..8192).contains(&length));
                        let mut body = vec![0; length];
                        socket.read_exact(&mut body).await.unwrap();
                        let mut response = reply(serde_json::from_slice(&body).unwrap(), &calls, action, action == "accept");
                        if action == "decline" && calls.load(Ordering::SeqCst) == 2 {
                            response.as_mut().unwrap()["result"] = serde_json::json!({
                                "content": [{"type":"text", "text":URL}],
                                "isError": true
                            });
                        }
                        let bytes = match response {
                            Some(response) => {
                                let body = response.to_string();
                                format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                            }
                            None => "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
                        };
                        socket.get_mut().write_all(bytes.as_bytes()).await.unwrap();
                    }).await.unwrap();
                }
            }
        });
        let root = Utf8PathBuf::try_from(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-cli-mcp-url-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(root.join("generator")).unwrap();
        std::fs::write(root.join("generator/qcg.toml"), GENERATOR).unwrap();
        std::fs::write(root.join("providers.toml"), providers(addr)).unwrap();
        Self {
            root,
            calls,
            server,
        }
    }

    fn start(&self, args: &[&str], terminal: bool) -> Run {
        let file = |name| File::create(self.root.join(name)).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_qcg"));
        command
            .current_dir(&self.root)
            .args([
                "--providers",
                "providers.toml",
                "run",
                "generator",
                "--output",
                "out",
            ])
            .args(args)
            .env("AUTO_GC", "false")
            .env("NO_PROXY", "127.0.0.1")
            .stdout(file("stdout"));
        let master = if terminal {
            let (mut master, mut slave) = (-1, -1);
            // SAFETY: openpty initializes the two owned descriptors on success.
            unsafe {
                assert_eq!(
                    libc::openpty(
                        &mut master,
                        &mut slave,
                        std::ptr::null_mut(),
                        std::ptr::null(),
                        std::ptr::null()
                    ),
                    0
                );
                let master = File::from_raw_fd(master);
                let slave = File::from_raw_fd(slave);
                // Only qcg output (not terminal input echo) is checked for URL scrubbing.
                let mut settings = std::mem::zeroed::<libc::termios>();
                assert_eq!(libc::tcgetattr(slave.as_raw_fd(), &mut settings), 0);
                settings.c_lflag &= !libc::ECHO;
                assert_eq!(
                    libc::tcsetattr(slave.as_raw_fd(), libc::TCSANOW, &settings),
                    0
                );
                assert_eq!(
                    libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK),
                    0
                );
                // These descriptors otherwise originate without close-on-exec.
                for file in [&master, &slave] {
                    assert_eq!(
                        libc::fcntl(file.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC),
                        0
                    );
                }
                command.stdin(slave.try_clone().unwrap()).stderr(slave);
                Some(master)
            }
        } else {
            command.stdin(Stdio::piped()).stderr(file("stderr"));
            None
        };
        let mut child = command.spawn().unwrap();
        if let Some(mut input) = child.stdin.take() {
            writeln!(input, "accept").unwrap();
        }
        Run {
            child,
            master,
            display: String::new(),
            deadline: Instant::now() + Duration::from_secs(15),
        }
    }

    fn meta(&self) -> Utf8PathBuf {
        self.root
            .join(service::direct_run_meta_dir(Utf8Path::new("out")))
    }

    fn state(&self) -> RunState {
        RunState::fold_journal(&self.meta().join("journal.jsonl")).unwrap()
    }

    fn public_files_are_private_free(&self) {
        for file in [
            self.root.join("stdout"),
            self.meta().join("journal.jsonl"),
            self.meta().join("state.json"),
        ] {
            redacted(&std::fs::read_to_string(file).unwrap());
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

struct Run {
    child: Child,
    master: Option<File>,
    display: String,
    deadline: Instant,
}

impl Run {
    fn read_display(&mut self) {
        let mut bytes = [0; 4096];
        if let Some(master) = &mut self.master {
            match master.read(&mut bytes) {
                Ok(n) => self.display.push_str(&String::from_utf8_lossy(&bytes[..n])),
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.raw_os_error() == Some(libc::EIO) => {}
                Err(error) => panic!("terminal read failed: {error}"),
            }
        }
    }

    fn tick(&mut self) {
        assert!(
            Instant::now() < self.deadline,
            "CLI timed out: {}",
            self.display
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    fn wait_for_prompt(&mut self, prompt: &str) {
        while !self.display.contains(prompt) {
            self.read_display();
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "CLI exited before consent: {}",
                self.display
            );
            self.tick();
        }
    }

    fn finish(&mut self) -> ExitStatus {
        loop {
            self.read_display();
            if let Some(status) = self.child.try_wait().unwrap() {
                self.read_display();
                return status;
            }
            self.tick();
        }
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn redacted(text: &str) {
    for private in [URL, "synthetic-url-token", MESSAGE, OPAQUE, BINDING] {
        assert!(
            !text.contains(private),
            "private MCP content escaped the prompt and sidecar"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn terminal_url_choices_are_submitted_without_reissuing_the_original_call() {
    for action in ["accept", "decline", "cancel", "interrupt"] {
        let fixture = Fixture::new(action).await;
        let mut run = fixture.start(&[], true);
        run.wait_for_prompt("Type accept, decline, or cancel:");
        for expected in [
            URL,
            MESSAGE,
            "Host: example.test",
            "private-mock/echo",
            "will not open",
        ] {
            assert!(
                run.display.contains(expected),
                "missing display field {expected:?}"
            );
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        assert!(fixture.state().mcp_url_answers.is_empty());
        assert!(fixture.meta().join("mcp-url/pending.json").exists());
        fixture.public_files_are_private_free();
        // The full URL is only expected in the live display above.
        run.display.clear();
        if action == "interrupt" {
            // SAFETY: send SIGINT to our still-running child, not the test.
            assert_eq!(
                unsafe { libc::kill(run.child.id() as libc::pid_t, libc::SIGINT) },
                0
            );
        } else {
            writeln!(run.master.as_mut().unwrap(), "{action}").unwrap();
            if action == "accept" {
                run.wait_for_prompt("Enter accompanying form values as one JSON object:");
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
                assert!(fixture.state().answers.is_empty());
                run.display.clear();
                writeln!(
                    run.master.as_mut().unwrap(),
                    "{}",
                    serde_json::json!({"response_1":{"reference":URL}})
                )
                .unwrap();
            }
        }
        let status = run.finish();
        redacted(&run.display);
        assert_eq!(
            status.success(),
            matches!(action, "accept" | "cancel"),
            "{}",
            run.display
        );
        if action == "decline" {
            assert!(!run.display.contains("--answer"), "{}", run.display);
        }
        let state = fixture.state();
        assert_eq!(
            fixture.calls.load(Ordering::SeqCst),
            if action == "interrupt" { 1 } else { 2 }
        );
        assert_eq!(
            state.terminal,
            Some(match action {
                "interrupt" => TerminalState::Canceled,
                "decline" => TerminalState::Failed,
                _ => TerminalState::Succeeded,
            })
        );
        assert_eq!(state.answers.len(), usize::from(action != "interrupt"));
        assert!(!fixture.meta().join("mcp-url").exists());
        fixture.public_files_are_private_free();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn noninteractive_run_refuses_url_consent_without_exposing_it() {
    let fixture = Fixture::new("must not respond").await;
    for (terminal, args) in [
        (false, &[][..]),
        (true, &["--yes"][..]),
        (true, &["--json"][..]),
    ] {
        let mut run = fixture.start(args, terminal);
        assert!(!run.finish().success());
        if !terminal {
            run.display = std::fs::read_to_string(fixture.root.join("stderr")).unwrap();
        }
        assert!(
            run.display
                .contains("MCP URL consent requires a live terminal"),
            "{}",
            run.display
        );
        assert!(!run.display.contains("--answer"));
        redacted(&run.display);
        fixture.public_files_are_private_free();
    }
    let state = fixture.state();
    let Some(Interaction::Question { question }) = state.settled_pending() else {
        panic!("no pending consent")
    };
    let supplied = format!("{}={{\"response_0\":\"accept\"}}", question.id);
    let mut run = fixture.start(&["--answer", &supplied], true);
    assert!(!run.finish().success());
    assert!(
        run.display
            .contains("MCP URL questions require an explicit answer"),
        "{}",
        run.display
    );
    redacted(&run.display);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert!(fixture.state().answers.is_empty());
    assert!(fixture.meta().join("mcp-url/pending.json").exists());
}
