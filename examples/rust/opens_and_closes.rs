//! Print the positions opened and closed per market and hour, and the profit or loss the closes
//! realized: the Rust twin of `examples/python/posmap/opens_and_closes.py`, with the same lines.
//!
//! How to build and run it, in a Cargo project of your own with the crates it needs:
//! https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md#rust
//! plus `cargo add serde_json bigdecimal`. `cargo run -- live` counts every market (needs
//! DATAHOSE_TOKEN, of a key for L2 and PositionMap); `cargo run -- live BTC ETH --every 15` some
//! markets every 15 minutes (a key for a number of markets has to name them). `sample`, `cache`
//! or `replay:FILE,FILE` (archive files of both streams) in place of `live` read the other
//! sources.
//!
//! PositionMap gives every account's position in every perpetual market (spot and outcome
//! markets have none), block by block: its size and its cost basis. L2 gives every trade with
//! its buyer and seller. Together, on one connection, they show each change of a position and
//! the prices it happened at. PositionMap sends only the new values, so this keeps its own copy
//! of every position, to know what each one was before.
//!
//! Each line is one market and hour (or `--every` minutes) with changes: `time` (the start of
//! the hour, UTC, by block time), `first` and `last` (the first and last block counted),
//! `complete` (false for an hour some of whose changes weren't counted: the hour the positions
//! loaded in, an hour with a gap in PositionMap, and the hour a replay ends in), `market`, `opened` (`{"long": [n, sz],
//! "short": [n, sz]}`, positions that grew, new ones included: how many times, and by how much
//! in total; PositionMap gives a position once per block, so changes within one block count as
//! one), `closed` (the same for positions that shrank, closed in full included; a position that
//! turns from long to short in one block counts as closed (long) and opened (short)), `pnl` (the
//! profit or loss the closes realized, in the market's collateral: per close, the closed size
//! times (exit price − entry price) for a long, (entry − exit) for a short, rounded to 6
//! decimals, half to even; entry: the position's cost basis per coin before the close; exit: the
//! average price, weighted by size, of the account's fills on the closing side in that block),
//! `pnlUnknown` (`[n, sz]` for the closes without `pnl`: the cost basis
//! is unknown, or the account has no fill on the closing side in that block). Sizes are in coins,
//! and sizes and `pnl` are decimal strings (exact).
//!
//! Like Hyperliquid's `closedPnl`, `pnl` leaves out fees and funding. It is not the same number.
//! Hyperliquid first rounds the entry price down to the market's price step (0.1 for BTC), so a
//! close differs by up to that step per coin closed. And PositionMap shows only a block's net
//! change: when an account trades both ways in one block (sells and buys back, or turns from long
//! to short), this prices the net close at the average of all its fills on the closing side,
//! where Hyperliquid realizes each closing fill on its own.
//!
//! An hour's lines come with the first PositionMap block after it, once that block is counted:
//! when L2 has reached it too, or PositionMap is 3,000 blocks further on. A replay that ends
//! prints the hour so far. The
//! positions load within about a minute of connecting; changes
//! before that aren't counted. After a gap in PositionMap the positions reload: the changes of
//! the missed blocks aren't counted. A gap in L2 loses the trades of its blocks: their closes
//! count in `pnlUnknown`, as do those of the blocks when one stream falls more than 3,000 blocks
//! (about 5 minutes) behind the other, rather than being kept waiting (it says so on stderr).
//!
//! What it costs, following every market: about 5 % of one CPU core, at most 113 MiB of memory
//! (resident) and 80 KB/s of incoming data. Measured 2026-12-24 03:25 to 04:25 UTC on a small
//! cloud server: 2 virtual cores (Intel Haswell, 2.4 GHz), 4 GB of memory. Fewer markets need
//! less. Most of the memory is the copy of the positions, about 390,000 of them when measured.

use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, Signed, Zero};
use datahose_hyperliquid::{
    open_source, Address, AnyBlock, Block, Error, MarketPositions, PMBlock, SourceOptions,
};
use futures::StreamExt;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};

const MINUTE_NS: i64 = 60_000_000_000;
/// Blocks one stream may wait for the other.
const LAG: u64 = 3000;

/// Per market and account: size bought, price × size bought, size sold, price × size sold.
type Fills = HashMap<(String, Address), [BigDecimal; 4]>;

/// Per market and account: the position's size (10⁻⁸) and cost basis (10⁻⁶).
type Held = HashMap<String, HashMap<Address, (i64, u64)>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    // the library's warnings (no access, missed blocks, a damaged recording) go to stderr
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    let mut args = std::env::args().skip(1);
    let name = args.next().unwrap_or_else(|| "live".into());
    let (mut markets, mut every) = (Vec::new(), 60);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--every" => every = minutes(args.next())?,
            _ if arg.starts_with('-') => {
                let hint = "the option is --every N, with its value after a space";
                return Err(Error::ValueError(format!("unknown option {arg:?}: {hint}")));
            }
            _ => markets.push(arg),
        }
    }
    let source = open_source(
        &name,
        SourceOptions {
            streams: Some("l2,posmap".into()),
            coins: (!markets.is_empty()).then_some(markets),
            ..SourceOptions::default()
        },
    )
    .await?;
    let Some(pm) = source.pm() else {
        return Err(Error::ValueError(
            "this example reads L2 and PositionMap".into(),
        ));
    };
    eprintln!("Counting the opens and closes per {every} min, once the positions have loaded...");

    let mut flows = Flows::new(every);
    let mut blocks = source.blocks();
    while let Some(block) = blocks.next().await {
        let mut lines = Vec::new();
        match block? {
            AnyBlock::Pm(block) => {
                let n = block.block;
                if block.snapshot {
                    flows.load(&pm.books(), n, block.nanos(), &mut lines);
                } else {
                    flows.changes.insert(n, block);
                }
                flows.pm_at = Some(n);
            }
            AnyBlock::L2(block) => {
                flows.fills.insert(block.block, fills(&block));
                flows.l2_at = Some(block.block);
            }
            AnyBlock::L4(_) => {}
        }
        if let Some(top) = flows.top() {
            flows.advance(top, &mut lines);
        }
        for line in &lines {
            println!("{line}");
        }
    }
    // a replay ended: count what PositionMap gave, and print the period so far
    let mut lines = Vec::new();
    if let Some(pm) = flows.pm_at {
        flows.advance(pm, &mut lines);
    }
    flows.complete = false;
    flows.end(&mut lines);
    for line in &lines {
        println!("{line}");
    }
    eprintln!("End of the recording.");
    Ok(())
}

/// `--every`: a whole number of minutes, 1 or more.
fn minutes(text: Option<String>) -> Result<i64, Error> {
    let text = text.unwrap_or_default();
    text.parse().ok().filter(|&n| n >= 1).ok_or_else(|| {
        Error::ValueError(format!("--every must be 1 or more minutes, not {text:?}"))
    })
}

fn fills(block: &Block) -> Fills {
    let mut out = Fills::new();
    for (market, trades) in &block.trades {
        for trade in trades.iter().filter_map(|event| event.trade()) {
            let (px, sz) = (trade.px.to_bigdecimal(), trade.sz.to_bigdecimal());
            for (i, user) in trade.users.iter().enumerate() {
                // buyer, seller
                if let Some(user) = user {
                    let f = out
                        .entry((market.clone(), *user))
                        .or_insert_with(|| std::array::from_fn(|_| BigDecimal::zero()));
                    f[2 * i] += &sz;
                    f[2 * i + 1] += &px * &sz;
                }
            }
        }
    }
    out
}

/// A size in units of 10⁻⁸ as coins, as text.
fn coins(s8: i128) -> String {
    text(&BigDecimal::new(s8.into(), 8))
}

/// A decimal as plain digits, without trailing zeros: `1E+2` → `100`.
fn text(d: &BigDecimal) -> String {
    d.normalized().to_plain_string()
}

/// The profit or loss of closing `size` (10⁻⁸) of a position of `old_s8` and cost basis `old_e`,
/// at the average price of `fill`'s closing side; none if it can't be known.
fn realized(
    old_s8: i64,
    old_e: u64,
    size: i64,
    fill: Option<&[BigDecimal; 4]>,
) -> Option<BigDecimal> {
    let f = fill?;
    let (sz, px_sz) = if old_s8 > 0 {
        (&f[2], &f[3])
    } else {
        (&f[0], &f[1])
    };
    if old_e == 0 || sz.is_zero() {
        return None;
    }
    let closed = BigDecimal::new(size.into(), 8);
    let held = BigDecimal::new(old_s8.unsigned_abs().into(), 8);
    let cost = BigDecimal::new(old_e.into(), 6);
    // exact: the average exit price, less the cost per coin, times the size closed, as one fraction
    let gain = closed * (px_sz * &held - cost * sz);
    let gain = if old_s8 > 0 { gain } else { -gain };
    Some(divide(&gain, &(sz * held)))
}

/// `num / den` (`den` above 0) rounded to 6 decimals, half to even, exactly.
fn divide(num: &BigDecimal, den: &BigDecimal) -> BigDecimal {
    let ((n, n_scale), (d, d_scale)) = (num.as_bigint_and_exponent(), den.as_bigint_and_exponent());
    let shift = d_scale + 6 - n_scale; // num / den × 10⁶ = n × 10^shift / d
    let ten = |power: i64| BigInt::from(10).pow(power.unsigned_abs() as u32);
    let (n, d) = if shift >= 0 {
        (n * ten(shift), d)
    } else {
        (n, d * ten(shift))
    };
    let q = &n / &d; // toward zero
    let twice = (&n - &q * &d).abs() * 2;
    let odd = !(&q % BigInt::from(2)).is_zero();
    let q = if twice > d || (twice == d && odd) {
        q + n.signum()
    } else {
        q
    };
    BigDecimal::new(q, 6)
}

/// One market's changes in one period: [n, size in 10⁻⁸] per side, long first.
#[derive(Default)]
struct Tally {
    opened: [[i128; 2]; 2],
    closed: [[i128; 2]; 2],
    pnl: BigDecimal,
    unknown: [i128; 2],
}

impl Tally {
    fn open(&mut self, s8: i64, size: i64) {
        let side = &mut self.opened[usize::from(s8 < 0)];
        side[0] += 1;
        side[1] += i128::from(size);
    }

    fn close(&mut self, old_s8: i64, old_e: u64, size: i64, fill: Option<&[BigDecimal; 4]>) {
        let side = &mut self.closed[usize::from(old_s8 < 0)];
        side[0] += 1;
        side[1] += i128::from(size);
        match realized(old_s8, old_e, size, fill) {
            Some(pnl) => self.pnl += pnl,
            None => {
                self.unknown[0] += 1;
                self.unknown[1] += i128::from(size);
            }
        }
    }

    fn line(&self) -> Value {
        let sides = |t: &[[i128; 2]; 2]| json!({"long": [t[0][0], coins(t[0][1])], "short": [t[1][0], coins(t[1][1])]});
        json!({
            "opened": sides(&self.opened),
            "closed": sides(&self.closed),
            "pnl": text(&self.pnl),
            "pnlUnknown": [self.unknown[0], coins(self.unknown[1])],
        })
    }
}

/// The program's copy of the positions, the blocks waiting for the other stream, and the periods
/// added up.
struct Flows {
    every: i64,
    held: Option<Held>,
    changes: BTreeMap<u64, PMBlock>,
    fills: BTreeMap<u64, Fills>,
    l2_at: Option<u64>,
    pm_at: Option<u64>,
    slot: Option<i64>,
    first: u64,
    last: u64,
    complete: bool,
    /// The period of the last keyframe: blocks up to it weren't counted.
    gap_until: Option<i64>,
    /// The stream more than `LAG` blocks behind.
    lagging: Option<&'static str>,
    tallies: BTreeMap<String, Tally>,
}

impl Flows {
    fn new(every: i64) -> Self {
        Self {
            every,
            held: None,
            changes: BTreeMap::new(),
            fills: BTreeMap::new(),
            l2_at: None,
            pm_at: None,
            slot: None,
            first: 0,
            last: 0,
            complete: false,
            gap_until: None,
            lagging: None,
            tallies: BTreeMap::new(),
        }
    }

    /// The positions as a PositionMap keyframe of `block` at `nanos` brought them: counting
    /// starts (again) after it.
    fn load(
        &mut self,
        books: &BTreeMap<String, MarketPositions>,
        block: u64,
        nanos: Option<i64>,
        lines: &mut Vec<Value>,
    ) {
        if self.held.is_some() {
            // a gap: count what came before it, then start over
            self.advance(block.saturating_sub(1), lines);
            self.complete = false;
        }
        self.gap_until = nanos.map(|t| t.div_euclid(MINUTE_NS) / self.every);
        self.l2_at.get_or_insert(block); // L2 not started yet: it waits from here on
        let copy = books.iter().map(|(market, positions)| {
            let read = positions.read();
            let held = read.iter().map(|p| (p.account, (p.s8, p.e))).collect();
            (market.clone(), held)
        });
        self.held = Some(copy.collect());
        self.changes.retain(|&n, _| n > block);
        self.fills.retain(|&n, _| n > block);
    }

    /// The last block to count: both streams have given it, or one stream is more than `LAG`
    /// blocks behind and isn't waited for.
    fn top(&self) -> Option<u64> {
        match (self.l2_at, self.pm_at) {
            (Some(l2), Some(pm)) => Some(l2.min(pm).max(l2.max(pm).saturating_sub(LAG))),
            (Some(at), None) | (None, Some(at)) => at.checked_sub(LAG),
            (None, None) => None,
        }
    }

    /// Count every block up to `top`, in order; the lines of each period that ended.
    fn advance(&mut self, top: u64, lines: &mut Vec<Value>) {
        if self.held.is_none() {
            // nothing to count yet
            self.fills.retain(|&n, _| n > top);
            return;
        }
        if let (Some(l2), Some(pm)) = (self.l2_at, self.pm_at) {
            let behind = match (l2.abs_diff(pm) > LAG, l2 < pm) {
                (false, _) => None,
                (true, true) => Some("L2"),
                (true, false) => Some("PositionMap"),
            };
            if behind != self.lagging {
                self.lagging = behind;
                match behind {
                    None => eprintln!("Both streams in step again."),
                    Some(behind) => eprintln!("{behind} is more than {LAG} blocks behind: counting without it; closes count as unknown"),
                }
            }
        }
        let ready: Vec<u64> = self.changes.range(..=top).map(|(&n, _)| n).collect();
        for n in ready {
            let block = self.changes.remove(&n).expect("listed above");
            let Some(nanos) = block.nanos() else { continue };
            let slot = nanos.div_euclid(MINUTE_NS) / self.every;
            if Some(slot) != self.slot {
                self.end(lines);
                // complete: no blocks of it before the last keyframe, so none uncounted
                self.complete = self.gap_until.is_some_and(|gap| slot > gap);
                (self.slot, self.first) = (Some(slot), n);
            }
            self.last = n;
            let fill = self.fills.remove(&n).unwrap_or_default();
            self.count(&block, &fill);
        }
        self.fills.retain(|&n, _| n > top);
    }

    fn count(&mut self, block: &PMBlock, fill: &Fills) {
        let all = self.held.as_mut().expect("loaded");
        for (market, positions) in &block.changes {
            let held = all.entry(market.clone()).or_default();
            for p in positions {
                let (old_s8, old_e) = held.remove(&p.account).unwrap_or((0, 0));
                if p.s8 != 0 {
                    held.insert(p.account, (p.s8, p.e));
                }
                if p.s8 == old_s8 {
                    continue;
                }
                let tally = self.tallies.entry(market.clone()).or_default();
                let fill = fill.get(&(market.clone(), p.account));
                if old_s8 != 0 && (p.s8 == 0 || (p.s8 > 0) != (old_s8 > 0)) {
                    // closed in full, maybe turned
                    tally.close(old_s8, old_e, old_s8.abs(), fill);
                    if p.s8 != 0 {
                        tally.open(p.s8, p.s8.abs());
                    }
                } else if p.s8.abs() > old_s8.abs() {
                    tally.open(p.s8, p.s8.abs() - old_s8.abs());
                } else {
                    tally.close(old_s8, old_e, old_s8.abs() - p.s8.abs(), fill);
                }
            }
        }
    }

    /// The lines of the period counted so far.
    fn end(&mut self, lines: &mut Vec<Value>) {
        if let Some(slot) = self.slot {
            let time = utc_minute(slot * self.every);
            for (market, tally) in &self.tallies {
                // in the Python twin's order: the period, the market, then the counts
                let mut line = json!({"time": time, "first": self.first, "last": self.last, "complete": self.complete, "market": market});
                if let Value::Object(counts) = tally.line() {
                    line.as_object_mut().unwrap().extend(counts);
                }
                lines.push(line);
            }
        }
        self.tallies.clear();
    }
}

/// Minutes since 1970-01-01 as `2026-11-13T18:00:00+00:00` (Python's `isoformat`).
fn utc_minute(minutes: i64) -> String {
    let (days, minute_of_day) = (minutes.div_euclid(1440), minutes.rem_euclid(1440));
    // days → civil date (Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (h, m) = (minute_of_day / 60, minute_of_day % 60);
    format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:00+00:00")
}
