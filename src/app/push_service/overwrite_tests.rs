use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use serde_json::json;
use tempfile::tempdir;

use super::{PushResult, PushService};
use crate::{
    config::{Config, ConfigManager, OutputMode},
    network::ProxyConfig,
    seafile::SeafileClient,
    transfer::{ConflictPolicy, ProgressMode},
};

const PAYLOAD: &str = "replacement content";
const REMOTE_NAME: &str = "remote-name.txt";
const FILE_ID: &str = "0123456789abcdef0123456789abcdef01234567";

struct Server {
    base: String,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl Server {
    fn new(parent_dir: &'static str, update_status: u16, update_response: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server_base = base.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let worker = thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("test server: {error}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let (method, target, body) = read_request(&mut stream);
                let url = url::Url::parse(&format!("{server_base}{target}")).unwrap();
                let (status, response) = overwrite_response(
                    &method,
                    &url,
                    &body,
                    parent_dir,
                    update_status,
                    &update_response,
                );
                let body = response.as_bytes();
                write!(
                    stream,
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                ).unwrap();
                stream.write_all(body).unwrap();
            }
        });
        Self {
            base,
            stop,
            worker: Some(worker),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let result = self.worker.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
        }
    }
}

fn read_request(stream: &mut TcpStream) -> (String, String, String) {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap().to_string();
    let target = parts.next().unwrap().to_string();
    let mut length = 0;
    loop {
        line.clear();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        assert!(
            !name.eq_ignore_ascii_case("transfer-encoding"),
            "expected a known content length"
        );
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    (method, target, String::from_utf8(body).unwrap())
}

fn overwrite_response(
    method: &str,
    url: &url::Url,
    body: &str,
    parent_dir: &str,
    update_status: u16,
    update_response: &str,
) -> (u16, String) {
    let directory_matches = url
        .query_pairs()
        .any(|(key, value)| key == "p" && value == parent_dir);
    match (method, url.path()) {
        ("GET", "/api2/repos/") => (
            200,
            json!([{"id": "repo-id", "name": "Research"}]).to_string(),
        ),
        ("POST", "/api2/repos/repo-id/dir/") if directory_matches => (200, "{}".to_string()),
        ("GET", "/api2/repos/repo-id/dir/") if directory_matches => (
            200,
            json!([{"name": REMOTE_NAME, "type": "file", "size": 1, "mtime": 1704067200}])
                .to_string(),
        ),
        ("GET", "/api2/repos/repo-id/update-link/") if directory_matches => {
            let mut link = url.clone();
            link.set_path("/update-api/test-token");
            link.set_query(Some("session=fixture"));
            (200, json!(link.as_str()).to_string())
        }
        ("POST", "/update-api/test-token") => {
            assert!(
                url.query_pairs()
                    .any(|(key, value)| key == "session" && value == "fixture")
            );
            let target = format!("{}/{REMOTE_NAME}", parent_dir.trim_end_matches('/'));
            assert!(body.contains(&format!("name=\"target_file\"\r\n\r\n{target}\r\n")));
            assert!(body.contains("name=\"file\"; filename=\"local-name.txt\""));
            assert!(body.contains(&format!("\r\n\r\n{PAYLOAD}\r\n")));
            (update_status, update_response.to_string())
        }
        _ => (404, json!({"error_msg": "Folder not found"}).to_string()),
    }
}

fn push_overwrite(
    parent_dir: &'static str,
    status: u16,
    response: String,
) -> anyhow::Result<PushResult> {
    let server = Server::new(parent_dir, status, response);
    let temp = tempdir().unwrap();
    let config = ConfigManager::from_path(temp.path().join("config.json"));
    config
        .write_config(&Config {
            token: Some("test-token".to_string()),
            default_repo: None,
            output: OutputMode::Human,
            user_agent: None,
            proxy: ProxyConfig::Direct,
        })
        .unwrap();
    let client = SeafileClient::with_base_url(config.clone(), server.base.clone());
    let service = PushService::new(config, client);
    let local = temp.path().join("local-name.txt");
    std::fs::write(&local, PAYLOAD).unwrap();
    service.push(
        &local,
        &format!(
            "repo:Research{}/{REMOTE_NAME}",
            parent_dir.trim_end_matches('/')
        ),
        ConflictPolicy::Overwrite,
        ProgressMode::None,
    )
}

#[test]
fn overwrite_uses_parent_directory_and_preserves_remote_name() {
    for parent in ["/", "/nested/中文 folder"] {
        let result = push_overwrite(parent, 200, FILE_ID.to_string()).unwrap();
        let target = format!("{}/{REMOTE_NAME}", parent.trim_end_matches('/'));
        assert_eq!(result.requested_remote_path, target);
        assert_eq!(result.final_remote_path, target);
        assert_eq!(result.remote_path, target);
        assert_eq!(result.remote_name, REMOTE_NAME);
        assert_eq!(result.local_name, "local-name.txt");
        assert_eq!(result.size, PAYLOAD.len() as u64);
        assert!(result.overwritten);
        assert!(!result.uniquified);
    }
}

#[test]
fn overwrite_propagates_update_http_failure() {
    let error = push_overwrite("/nested", 500, FILE_ID.to_string()).unwrap_err();
    assert_eq!(error.to_string(), "update request failed");
}

#[test]
fn overwrite_rejects_empty_metadata() {
    let error = push_overwrite("/nested", 200, "[]".to_string()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "update response did not include file metadata"
    );
}

#[test]
fn overwrite_rejects_malformed_metadata() {
    let error = push_overwrite("/nested", 200, "[{}]".to_string()).unwrap_err();
    assert_eq!(error.to_string(), "failed to parse update response");
}

#[test]
fn overwrite_accepts_json_file_id_and_metadata_array() {
    for response in [
        json!(FILE_ID).to_string(),
        json!([{"name": REMOTE_NAME, "id": FILE_ID, "size": PAYLOAD.len()}]).to_string(),
    ] {
        let result = push_overwrite("/nested", 200, response).unwrap();
        assert!(result.overwritten);
        assert_eq!(result.remote_path, "/nested/remote-name.txt");
        assert_eq!(result.size, PAYLOAD.len() as u64);
    }
}

#[test]
fn overwrite_rejects_invalid_file_ids() {
    for response in [
        "",
        "success",
        "<html>Error</html>",
        "{}",
        "\"short-id\"",
        "g123456789abcdef0123456789abcdef01234567",
    ] {
        let error = push_overwrite("/nested", 200, response.to_string()).unwrap_err();
        assert_eq!(error.to_string(), "invalid file ID in update response");
    }
}
