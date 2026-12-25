//! An environment proxy that can't be used stops a live stream, as in Python: reconnecting won't
//! change the setting. Its own test binary: the setting holds for the whole process.

use datahose_hyperliquid::{Error, L2Stream, LiveOptions, SnapshotRef, Stopped, Stream};
use futures::StreamExt;
use std::time::Duration;
use tokio::{io::AsyncReadExt, io::AsyncWriteExt, net::TcpListener, time::timeout};

/// One test: the setting is read once per process.
#[tokio::test]
async fn an_unusable_proxy_stops_the_stream() {
    for name in [
        "https_proxy",
        "all_proxy",
        "no_proxy",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
    ] {
        std::env::remove_var(name);
    }
    // a stream made before the setting: each stream reads it for itself, none for the process
    let _before = L2Stream::new(LiveOptions {
        url: Some("wss://stream.example".into()),
        token: Some(String::new()),
        ..LiveOptions::default()
    })
    .unwrap();
    std::env::set_var("HTTPS_PROXY", "http://proxy.example:0");
    let stream = L2Stream::new(LiveOptions {
        url: Some("wss://stream.example".into()),
        token: Some("dh_test_key".into()), // traded for a ticket at /connect, through the proxy
        ..LiveOptions::default()
    })
    .unwrap();
    let mut blocks = stream.blocks();
    let ended = timeout(Duration::from_secs(5), blocks.next())
        .await
        .unwrap();
    assert!(
        matches!(&ended, Some(Err(Error::Stopped(Stopped::Setting(why)))) if why.contains("can't be used") && !why.contains("proxy.example")),
        "{ended:?}"
    );

    // a document on this machine (no proxy) that redirects to one the proxy would fetch
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = tcp.read(&mut buf).await;
            let _ = tcp
                .write_all(b"HTTP/1.1 302 Found\r\nLocation: https://docs.example/l2/10\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });
    let reference = SnapshotRef {
        block: 10,
        time: String::new(),
        sent: 0,
        url: format!("http://127.0.0.1:{port}/l2/10"),
    };
    let fetched = timeout(Duration::from_secs(5), stream.fetcher().fetch(&reference))
        .await
        .unwrap();
    assert!(
        matches!(&fetched, Err(Error::Stopped(Stopped::Setting(_)))),
        "{fetched:?}"
    );
}
