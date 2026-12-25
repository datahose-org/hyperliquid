//! Test helpers: the spec's vectors, archive files written from records, and local servers that
//! play the Datahose side (a WebSocket server, and an HTTP server for documents).
#![allow(dead_code)]

use base64::{engine::general_purpose::STANDARD, Engine};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    tungstenite::{
        handshake::server::{ErrorResponse, Request, Response},
        http::StatusCode,
        Message,
    },
    WebSocketStream,
};

pub fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../spec/vectors")
}

pub fn vector(path: &str) -> Value {
    serde_json::from_slice(&std::fs::read(vectors().join(path)).unwrap()).unwrap()
}

pub fn b64(v: &Value) -> Vec<u8> {
    STANDARD.decode(v.as_str().unwrap()).unwrap()
}

/// A scratch folder for one test, removed when dropped.
pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "datahose-hyperliquid-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub const K_HEADER: u8 = 0;
pub const K_TEXT: u8 = 1;
pub const K_BINARY: u8 = 2;
pub const K_DOCUMENT: u8 = 3;
pub const K_CONNECTED: u8 = 4;
pub const K_FAILED: u8 = 5;
pub const K_FILE_DOCUMENT: u8 = 6;

/// The content of an archive file (spec/archive.md section 2), before compression.
pub struct Archive(Vec<u8>);

impl Archive {
    pub fn new(stream: &str, coins: Option<&[&str]>, version: u8) -> Self {
        let mut head = serde_json::Map::new();
        head.insert("type".into(), "datahose_archive".into());
        head.insert("v".into(), version.into());
        head.insert(
            if version >= 3 { "stream" } else { "channel" }.into(),
            stream.into(),
        );
        head.insert("coins".into(), json!(coins));
        let mut a = Self(Vec::new());
        a.record(K_HEADER, 1.0, &serde_json::to_vec(&head).unwrap());
        a
    }

    pub fn record(&mut self, kind: u8, received: f64, data: &[u8]) -> &mut Self {
        self.0.push(kind);
        self.0
            .extend_from_slice(&((received * 1e9).round() as u64).to_le_bytes());
        self.0.extend_from_slice(&(data.len() as u32).to_le_bytes());
        self.0.extend_from_slice(data);
        self
    }

    pub fn raw(&mut self, bytes: &[u8]) -> &mut Self {
        self.0.extend_from_slice(bytes);
        self
    }

    pub fn text(&mut self, at: f64, text: &str) -> &mut Self {
        self.record(K_TEXT, at, text.as_bytes())
    }

    pub fn binary(&mut self, at: f64, data: &[u8]) -> &mut Self {
        self.record(K_BINARY, at, data)
    }

    pub fn connected(&mut self, at: f64) -> &mut Self {
        self.record(K_CONNECTED, at, b"")
    }

    pub fn document(&mut self, kind: u8, at: f64, reference: u64, doc: &[u8]) -> &mut Self {
        let mut data = reference.to_le_bytes().to_vec();
        data.extend_from_slice(doc);
        self.record(kind, at, &data)
    }

    pub fn failed(&mut self, at: f64, reference: u64) -> &mut Self {
        self.record(K_FAILED, at, &reference.to_le_bytes())
    }

    pub fn write(&self, path: &Path) -> PathBuf {
        std::fs::write(path, zstd::encode_all(&self.0[..], 3).unwrap()).unwrap();
        path.to_owned()
    }
}

/// An L2 frame (spec/l2.md section 2): the header line, then each market's entry compressed
/// with the format's dictionary, without the zstd magic.
pub fn l2(block: u64, coins: Value) -> Vec<u8> {
    let dictionary = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../spec/l2dict/l2.zdict"
    ))
    .unwrap();
    let mut z = zstd::bulk::Compressor::with_dictionary(3, &dictionary).unwrap();
    z.set_parameter(zstd::stream::raw::CParameter::DictIdFlag(false))
        .unwrap();
    z.set_parameter(zstd::stream::raw::CParameter::ChecksumFlag(false))
        .unwrap();
    let mut out = json!({"type": "l2", "v": 2, "block": block, "time": "2026-11-13T18:00:11.1", "sent": 1000})
        .to_string()
        .into_bytes();
    out.push(b'\n');
    for (name, entry) in coins.as_object().unwrap() {
        let part = z.compress(entry.to_string().as_bytes()).unwrap();
        out.push(name.len() as u8);
        out.extend_from_slice(name.as_bytes());
        let mut n = part.len() - 4;
        while n >= 0x80 {
            out.push((n & 0x7f) as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
        out.extend_from_slice(&part[4..]);
    }
    out
}

pub fn reference(stream: &str, block: u64, url: &str) -> String {
    json!({"type": "snapshot_ref", "stream": stream, "block": block, "time": "2026-11-13T18:00:10.1",
           "sent": 1000, "url": url})
    .to_string()
}

/// The snapshot document after `block` (spec/l2.md section 2): BTC with one bid.
pub fn snapshot(block: u64) -> Vec<u8> {
    let part = zstd::bulk::compress(br#"{"b":[["100.0","1.0",1]],"a":[],"c":49022}"#, 3).unwrap();
    let mut out =
        json!({"type": "l2_snapshot", "block": block, "time": "2026-11-13T18:00:10.1", "v": 2,
                         "enc": "zstd", "idx": [["BTC", 0, part.len()]]})
        .to_string()
        .into_bytes();
    out.push(b'\n');
    out.extend_from_slice(&part);
    out
}

/// A request the HTTP server got: its path and `Range` header.
#[derive(Clone, Debug)]
pub struct Got {
    pub path: String,
    pub range: Option<String>,
    pub user_agent: Option<String>,
}

/// An HTTP server of documents by path, answering range requests (206).
pub struct Documents {
    pub port: u16,
    pub docs: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    pub got: Arc<Mutex<Vec<Got>>>,
}

impl Documents {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let docs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let got: Arc<Mutex<Vec<Got>>> = Arc::default();
        let (d, g) = (docs.clone(), got.clone());
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve_http(socket, d.clone(), g.clone()));
            }
        });
        Self { port, docs, got }
    }

    pub fn add(&self, path: &str, body: Vec<u8>) -> String {
        self.docs.lock().unwrap().insert(path.to_owned(), body);
        format!("http://127.0.0.1:{}{path}", self.port)
    }

    pub fn got(&self) -> Vec<Got> {
        self.got.lock().unwrap().clone()
    }
}

async fn serve_http(
    mut socket: TcpStream,
    docs: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    got: Arc<Mutex<Vec<Got>>>,
) {
    let mut request = Vec::new();
    let mut buf = [0; 4096];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        match socket.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => request.extend_from_slice(&buf[..n]),
        }
    }
    let text = String::from_utf8_lossy(&request).into_owned();
    let mut lines = text.lines();
    let path = lines
        .next()
        .unwrap_or("")
        .split(' ')
        .nth(1)
        .unwrap_or("")
        .to_owned();
    let header = |name: &str| {
        text.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
        })
    };
    let range = header("range");
    got.lock().unwrap().push(Got {
        path: path.clone(),
        range: range.clone(),
        user_agent: header("user-agent"),
    });
    let body = docs.lock().unwrap().get(&path).cloned();
    let response = match body {
        None => {
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
        }
        Some(body) => match range.as_deref().and_then(|r| r.strip_prefix("bytes=")) {
            Some(r) => {
                let (a, b) = r.split_once('-').unwrap();
                let a: usize = a.parse().unwrap();
                let b: usize = b.parse::<usize>().unwrap().min(body.len() - 1);
                let part = &body[a..=b];
                let mut out = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{b}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len(),
                    part.len()
                )
                .into_bytes();
                out.extend_from_slice(part);
                out
            }
            None => {
                let mut out = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .into_bytes();
                out.extend_from_slice(&body);
                out
            }
        },
    };
    let _ = socket.write_all(&response).await;
    let _ = socket.shutdown().await;
}

/// What a WebSocket client sent with its handshake.
#[derive(Clone, Debug)]
pub struct Handshake {
    pub uri: String,
    pub user_agent: Option<String>,
    pub authorization: Option<String>,
    pub extensions: Option<String>,
}

/// A WebSocket server: `script` runs each connection (its number, from 0), unless `refuse`
/// gives an HTTP status and body for it. With `connect` answers, it serves `POST /connect` too
/// (spec/l2.md section 1): each POST gets the next answer (the last one repeats).
pub struct Server {
    pub url: String,
    pub handshakes: Arc<Mutex<Vec<Handshake>>>,
    /// The `/connect` requests: their `Authorization` header and JSON body.
    pub connects: Connects,
}

/// The `/connect` requests a server got: their `Authorization` header and JSON body.
pub type Connects = Arc<Mutex<Vec<(Option<String>, Value)>>>;

/// A `/connect` answer with ticket `t<n>`.
pub fn ticket(n: usize) -> (u16, Value) {
    (
        200,
        json!({"url": "wss://x/subscribe?streams=l2", "ticket": format!("dht1.t{n}"), "expires_at": "", "lease_id": format!("lease_{n}"), "streams": ["l2"], "coins": null}),
    )
}

/// Answers one `POST /connect` with the next of `answers`.
async fn serve_connect(mut socket: TcpStream, answers: Arc<Vec<(u16, Value)>>, connects: Connects) {
    let mut request = Vec::new();
    let mut buf = [0; 4096];
    let head_end = loop {
        if let Some(i) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        match socket.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => request.extend_from_slice(&buf[..n]),
        }
    };
    let head = String::from_utf8_lossy(&request[..head_end]).into_owned();
    let header = |name: &str| {
        head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
        })
    };
    let length: usize = header("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while request.len() < head_end + length {
        match socket.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => request.extend_from_slice(&buf[..n]),
        }
    }
    let body: Value =
        serde_json::from_slice(&request[head_end..head_end + length]).unwrap_or(Value::Null);
    let n = {
        let mut got = connects.lock().unwrap();
        got.push((header("authorization"), body));
        got.len()
    };
    let (status, answer) = &answers[n.min(answers.len()) - 1];
    let answer = answer.to_string();
    let response = format!(
        "HTTP/1.1 {status} X\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
        if (300..400).contains(status) { "Location: /connect\r\n" } else { "" },
        answer.len()
    );
    let _ = socket.write_all(response.as_bytes()).await;
    let _ = socket.shutdown().await;
}

pub type Ws = WebSocketStream<TcpStream>;

impl Server {
    pub async fn start<F, Fut>(refuse: Option<(u16, &'static str)>, script: F) -> Self
    where
        F: Fn(usize, Ws) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self::with_connect(refuse, Vec::new(), script).await
    }

    pub async fn with_connect<F, Fut>(
        refuse: Option<(u16, &'static str)>,
        answers: Vec<(u16, Value)>,
        script: F,
    ) -> Self
    where
        F: Fn(usize, Ws) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let connects: Connects = Arc::default();
        let (answers, got) = (Arc::new(answers), connects.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let handshakes: Arc<Mutex<Vec<Handshake>>> = Arc::default();
        let seen = handshakes.clone();
        let script = Arc::new(script);
        tokio::spawn(async move {
            let mut n = 0;
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let mut first = [0; 5];
                if !answers.is_empty()
                    && matches!(socket.peek(&mut first).await, Ok(5))
                    && &first == b"POST "
                {
                    tokio::spawn(serve_connect(socket, answers.clone(), got.clone()));
                    continue;
                }
                let seen = seen.clone();
                let callback = move |request: &Request,
                                     response: Response|
                      -> Result<Response, ErrorResponse> {
                    let header = |name| {
                        request
                            .headers()
                            .get(name)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned)
                    };
                    seen.lock().unwrap().push(Handshake {
                        uri: request.uri().to_string(),
                        user_agent: header("user-agent"),
                        authorization: header("authorization"),
                        extensions: header("sec-websocket-extensions"),
                    });
                    match refuse {
                        Some((status, body)) => {
                            let mut error = ErrorResponse::new(Some(body.to_owned()));
                            *error.status_mut() = StatusCode::from_u16(status).unwrap();
                            Err(error)
                        }
                        None => Ok(response),
                    }
                };
                if let Ok(ws) = tokio_tungstenite::accept_hdr_async(socket, callback).await {
                    tokio::spawn(script(n, ws));
                }
                n += 1;
            }
        });
        Self {
            url,
            handshakes,
            connects,
        }
    }

    pub fn handshakes(&self) -> Vec<Handshake> {
        self.handshakes.lock().unwrap().clone()
    }
}

/// An address that answers every request with Cloudflare's own 403 page, as a Cloudflare address
/// does for a host it doesn't serve: listens at `ip`:`port` (none if it can't, e.g. no IPv6
/// loopback), keeps each request's `Authorization` header.
pub async fn cloudflare_refusal(ip: &str, port: u16) -> Option<Arc<Mutex<Vec<Option<String>>>>> {
    let listener = TcpListener::bind((ip, port)).await.ok()?;
    let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
    let got = seen.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let got = got.clone();
            tokio::spawn(async move {
                let mut request = [0; 4096];
                let n = socket.read(&mut request).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&request[..n]).into_owned();
                got.lock().unwrap().push(head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("authorization")
                        .then(|| v.trim().to_owned())
                }));
                let body = "<html>403 Forbidden cloudflare</html>\n";
                let answer = format!(
                    "HTTP/1.1 403 Forbidden\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    Some(seen)
}

/// The port of a local server's `ws://127.0.0.1:<port>` address.
pub fn port_of(url: &str) -> u16 {
    url.rsplit(':').next().unwrap().parse().unwrap()
}

pub async fn send_text(ws: &mut Ws, text: &str) {
    let _ = ws.send(Message::Text(text.into())).await;
}

pub async fn send_binary(ws: &mut Ws, data: &[u8]) {
    let _ = ws.send(Message::Binary(data.to_vec().into())).await;
}

/// Keep reading the client (acks) until it goes away: the acks it sent.
pub async fn read_acks(ws: &mut Ws, acks: &Arc<Mutex<Vec<String>>>) {
    while let Some(Ok(m)) = ws.next().await {
        if let Message::Text(t) = m {
            acks.lock().unwrap().push(t.as_str().to_owned());
        }
    }
}

pub async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}
