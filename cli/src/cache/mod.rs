//! The cache process: the Datahose stream and its documents, served again (spec/cache.md).
//!
//! One address serves the WebSocket (`/subscribe?streams=…&coins=…&from=…`, as spec/l2.md
//! section 1) and the documents its references point to (`GET /documents/<stream>/<block>`,
//! with ranges). Off this machine it serves `wss://` and `https://` only, unless told otherwise.

pub mod relay;
pub mod server;

use datahose_hyperliquid::{Source, StreamName, Tap};
use datahose_hyperliquid_core::{Envelope, SnapshotRef};
use futures::StreamExt;
use relay::Relay;
use std::{sync::Arc, time::Duration};

pub use server::{overdue, serve, Limits, HOST, PORT};

/// How often a refused upstream (HTTP 401) is looked for.
const REFUSED_CHECK: Duration = Duration::from_millis(250);

/// What a cache process serves: one upstream source (a stream, or two on one connection) and a
/// relay per stream.
pub struct Cache {
    pub source: Source,
    pub relays: Vec<Arc<Relay>>,
    pub limits: Limits,
}

impl Cache {
    /// Serve `source`'s streams (of `coins`, none: every market), keeping `window` blocks (at
    /// least one: panics on 0).
    pub fn new(source: Source, coins: Option<Vec<String>>, window: usize) -> Self {
        let streams = source.streams();
        let relays: Vec<Arc<Relay>> = streams
            .iter()
            .map(|&stream| {
                let fetcher = match stream {
                    StreamName::L2 => source.l2().expect("an L2 stream").fetcher(),
                    StreamName::L4 => source.l4().expect("an L4 stream").fetcher(),
                    StreamName::PositionMap => source.pm().expect("a PositionMap stream").fetcher(),
                };
                Relay::new(stream.name(), coins.clone(), window, fetcher)
            })
            .collect();
        let carrier = streams[0].name();
        source.taps().push(Box::new(Upstream {
            carrier,
            relays: relays.clone(),
        }));
        Self {
            source,
            relays,
            limits: Limits::default(),
        }
    }

    pub fn relay(&self, name: &str) -> Option<&Arc<Relay>> {
        self.relays.iter().find(|r| r.name == name)
    }

    /// Read upstream until it ends for good. An upstream that refuses the token (HTTP 401) is
    /// for good here too: the programs can't be served, and only the operator can fix the token.
    pub async fn run(&self) {
        let mut blocks = self.source.blocks();
        let mut check = tokio::time::interval(REFUSED_CHECK);
        loop {
            tokio::select! {
                next = blocks.next() => match next {
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return self.stop(&e.to_string()),
                    None => return self.stop("the stream ended"),
                },
                _ = check.tick() => {
                    if let Some(had_token) = self.source.refused() {
                        return self.stop(if had_token {
                            "the server refused the token (HTTP 401): check DATAHOSE_TOKEN"
                        } else {
                            "this stream needs a token (HTTP 401): set DATAHOSE_TOKEN"
                        });
                    }
                }
            }
        }
    }

    fn stop(&self, why: &str) {
        for relay in &self.relays {
            relay.stop(why);
        }
    }
}

/// The tap on the upstream connection: what it receives goes to each stream's relay.
struct Upstream {
    /// The stream the connection is of (the first one).
    carrier: &'static str,
    relays: Vec<Arc<Relay>>,
}

impl Tap for Upstream {
    fn connected(&mut self, _received: f64) {
        for relay in &self.relays {
            relay.connected();
        }
    }

    fn message(&mut self, env: &Envelope, _received: f64) {
        for relay in &self.relays {
            relay.message(env, self.carrier);
        }
    }

    fn fetched(
        &mut self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        _received: f64,
        stream: &str,
    ) {
        if let (Some(content), Some(relay)) =
            (content, self.relays.iter().find(|r| r.name == stream))
        {
            relay.fetched(reference, content);
        }
    }
}
