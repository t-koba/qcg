use camino::{Utf8Path, Utf8PathBuf};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    net::TcpListener,
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

struct Fixture(Utf8PathBuf);
impl Fixture {
    fn new() -> Self {
        let path = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("install-archive-limit-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_qcg"));
        command
            .current_dir(&self.0)
            .env_remove("PROVIDERS")
            .env("AUTO_GC", "false")
            .env("DATA_HOME", self.0.join("data"));
        for name in [
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
        ] {
            command.env_remove(name);
        }
        command
    }
    /// Writes the one policy source for package limits and returns its path.
    fn providers(&self, archive_limit: u64) -> Utf8PathBuf {
        let path = self.0.join("providers-install.toml");
        std::fs::write(
            &path,
            format!("[operational_limits]\npackage_max_archive_bytes = {archive_limit}\n"),
        )
        .unwrap();
        path
    }
    fn install(&self, source: &str, digest: &str, providers: Option<&Utf8Path>) -> Command {
        let mut command = self.command();
        if let Some(providers) = providers {
            command.arg("--providers").arg(providers);
        }
        command
            .args([
                "install",
                source,
                "--yes",
                "--sha256",
                digest,
                "--generators-dir",
            ])
            .arg(self.0.join(format!("installed-{}", uuid::Uuid::now_v7())));
        command
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn file_url(path: &Utf8PathBuf) -> String {
    format!("file://{}", path.as_str().replace('\\', "/"))
}

// One bounded loopback response; never contacts a registry or provider. The
// test thread services the listener while the CLI child runs, avoiding extra
// server threads on resource-limited CI runners.
struct LoopbackServer {
    listener: TcpListener,
    response: Vec<u8>,
}

impl LoopbackServer {
    fn run(self, mut command: Command) -> Output {
        let mut child = command
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let (mut socket, _) = loop {
            match self.listener.accept() {
                Ok(socket) => break socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
                        let _ = child.kill();
                        let output = child.wait_with_output().unwrap();
                        panic!("no install request received: {}", stderr(&output));
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("{error}"),
            }
        };
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            socket.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
            assert!(request.len() < 8192);
        }
        socket.write_all(&self.response).unwrap();
        drop(socket);
        child.wait_with_output().unwrap()
    }
}

fn serve(response: Vec<u8>) -> (String, LoopbackServer) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/package.pkg", listener.local_addr().unwrap());
    (url, LoopbackServer { listener, response })
}

fn run(mut command: Command, server: Option<LoopbackServer>) -> Output {
    match server {
        Some(server) => server.run(command),
        None => command.output().unwrap(),
    }
}

fn chunked(bytes: &[u8]) -> Vec<u8> {
    let mut response =
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
    for chunk in bytes.chunks(512) {
        write!(response, "{:x}\r\n", chunk.len()).unwrap();
        response.extend_from_slice(chunk);
        response.extend_from_slice(b"\r\n");
    }
    response.extend_from_slice(b"0\r\n\r\n");
    response
}

#[test]
fn install_archive_boundary_from_policy_for_local_and_http() {
    let fixture = Fixture::new();
    let source = fixture.0.join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(
        source.join(contract::MANIFEST_FILE),
        "[generator]\nid = \"archive-limit\"\nname = \"Archive Limit\"\nversion = \"1.0.0\"\n",
    )
    .unwrap();
    let archive = fixture.0.join("package.pkg");
    let output = fixture
        .command()
        .arg("package")
        .arg(&source)
        .arg("--output")
        .arg(&archive)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let bytes = std::fs::read(&archive).unwrap();
    let digest = hex::encode(Sha256::digest(&bytes));
    let size = bytes.len() as u64;
    for (transport, policy_limit, success) in [
        ("path", size, true),
        ("file", size, true),
        ("http", size, true),
        ("path", size - 1, false),
        ("file", size - 1, false),
        ("http", size - 1, false),
    ] {
        let providers = fixture.providers(policy_limit);
        let (source, server) = match transport {
            "http" => {
                let (url, server) = serve(chunked(&bytes));
                (url, Some(server))
            }
            "file" => (file_url(&archive), None),
            _ => (archive.to_string(), None),
        };
        let command = fixture.install(&source, &digest, Some(&providers));
        let output = run(command, server);
        assert_eq!(
            output.status.success(),
            success,
            "{transport} policy {policy_limit}: {}",
            stderr(&output)
        );
        if !success {
            assert!(stderr(&output).contains("exceeds"), "{}", stderr(&output));
        }
    }
}

#[test]
fn default_archive_transport_boundary_and_raised_policy_override() {
    let fixture = Fixture::new();
    let archive = fixture.0.join("oversize.pkg");
    let limit = service::DEFAULT_PACKAGE_MAX_ARCHIVE_BYTES;
    // Deliberately invalid archive: a checksum mismatch proves the read passed
    // the transport gate, without relaxing the independent decompression gates.
    for size in [limit, limit + 1] {
        std::fs::File::create(&archive)
            .unwrap()
            .set_len(size)
            .unwrap();
        for http in [false, true] {
            let (source, server) = if http {
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
                )
                .into_bytes();
                // Above the default, advertised length must reject without a body.
                if size == limit {
                    response.resize(response.len() + size as usize, 0);
                }
                let (url, server) = serve(response);
                (url, Some(server))
            } else {
                (archive.to_string(), None)
            };
            let command = fixture.install(&source, &"0".repeat(64), None);
            let output = run(command, server);
            assert!(!output.status.success());
            let expected = if size == limit {
                "SHA-256 mismatch"
            } else {
                "exceeds"
            };
            assert!(stderr(&output).contains(expected), "{}", stderr(&output));
        }
    }
    // The one policy source can raise the provisional bound above 16 MiB.
    let providers = fixture.providers(limit + 1);
    let mut command = fixture.install(archive.as_str(), &"0".repeat(64), Some(&providers));
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("SHA-256 mismatch"),
        "{}",
        stderr(&output)
    );
}
