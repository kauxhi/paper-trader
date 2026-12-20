//! Paper trading engine: fake money, real (delayed) prices. Never touches a real broker.
use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::{BTreeMap, HashMap}, sync::{Arc, Mutex}, time::{Duration, Instant}};

const DIR: &str = "/Users/kaushika/paper-trader";
const POLL_SECONDS: u64 = 2;

fn now() -> String {
    chrono::Local::now().format("%Y-%m-%dT%H:%M:%S").to_string()
}
fn round(x: f64, d: i32) -> f64 {
    let m = 10f64.powi(d);
    (x * m).round() / m
}

// ---------------------------------------------------------------------------
// INDstocks (read-only market data) + Yahoo. SAFETY: the INDstocks token can place real
// orders, so every request goes through `indstocks_url`, which only allows GET-style data paths.
// ---------------------------------------------------------------------------
const IND_BASE: &str = "https://api.indstocks.com";
const IND_ALLOWED: [&str; 2] = ["/market/quotes/", "/market/historical/"];
const IND_ACCOUNT: [&str; 3] = ["/portfolio/holdings", "/portfolio/positions", "/funds"];
const IND_GLOBAL_BASE: &str = "https://api.indmoney.com";
/// US holdings: only this exact read path; offset is the only variable part.
fn global_portfolio_url(offset: u32) -> String { format!("{IND_GLOBAL_BASE}/global/v1/portfolio?limit=10&offset={}", offset.min(10000)) }
const TOKEN_MAX_AGE: Duration = Duration::from_secs(3600);
const CANDLE_TTL: Duration = Duration::from_secs(30);

/// The ONLY way to build an INDstocks URL. Errors for any path outside the two data prefixes.
fn indstocks_url(path_and_query: &str) -> Result<String, String> {
    let path = path_and_query.split('?').next().unwrap_or("");
    let query = path_and_query.split_once('?').map_or("", |x| x.1);
    // instruments master: exactly this path with exactly this query, nothing else
    let master = path == "/market/instruments" && query == "source=equity";
    // read-only account views: exact paths, no query, GET only (ind_get never POSTs)
    let account = query.is_empty() && !path_and_query.contains('?') && IND_ACCOUNT.contains(&path);
    let ok = (master || account || IND_ALLOWED.iter().any(|p| path.starts_with(p)))
        && !path.contains("..") && !path.contains("//") && !path.contains('%') && !path.contains('\\');
    if !ok {
        return Err(format!("blocked INDstocks path: {path}"));
    }
    Ok(format!("{IND_BASE}{path_and_query}"))
}

#[derive(Debug, PartialEq)]
enum Route {
    India(String), // bare NSE trading symbol, e.g. RELIANCE
    Us(String),
}

fn route(sym: &str) -> Route {
    let s = sym.trim().to_uppercase();
    if let Some(r) = s.strip_prefix("NSE:") {
        return Route::India(r.to_string());
    }
    if let Some(r) = s.strip_suffix(".NS") {
        return Route::India(r.to_string());
    }
    Route::Us(s)
}

fn yahoo_sym(r: &Route) -> String {
    match r { Route::India(s) => format!("{s}.NS"), Route::Us(s) => s.clone() }
}

fn read_env_token() -> Option<String> {
    let s = std::fs::read_to_string(format!("{DIR}/.env")).ok()?;
    s.lines().find_map(|l| {
        let v = l.trim().strip_prefix("INDSTOCKS_TOKEN=")?;
        let v = v.trim().trim_matches(|c| c == '"' || c == '\'');
        (!v.is_empty()).then(|| v.to_string())
    })
}

fn env_mtime() -> Option<std::time::SystemTime> {
    std::fs::metadata(format!("{DIR}/.env")).and_then(|m| m.modified()).ok()
}

#[derive(Default)]
struct Tok {
    mtime: Option<std::time::SystemTime>,
    token: Option<String>,
    loaded: Option<Instant>,
    bad: Option<String>, // token that got a 401; cleared by pasting a different one
}

impl Tok {
    /// Re-reads .env when forced, missing, older than 1h, or its mtime changed.
    fn current(&mut self, force: bool) -> Result<String, &'static str> {
        let mt = env_mtime();
        if force || self.token.is_none() || mt != self.mtime || self.loaded.is_none_or(|t| t.elapsed() > TOKEN_MAX_AGE) {
            self.mtime = mt;
            self.token = read_env_token();
            self.loaded = Some(Instant::now());
        }
        match &self.token {
            None => Err("no_token"),
            Some(t) if self.bad.as_deref() == Some(t) => Err("expired"),
            Some(t) => Ok(t.clone()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct Candle { t: i64, o: f64, h: f64, l: f64, c: f64, v: f64 }

fn parse_yahoo_candles(v: &Value) -> Vec<Candle> {
    let r = &v["chart"]["result"][0];
    let (ts, q) = (r["timestamp"].as_array(), &r["indicators"]["quote"][0]);
    let Some(ts) = ts else { return vec![] };
    let col = |k: &str, i: usize| q[k][i].as_f64();
    ts.iter().enumerate().filter_map(|(i, t)| {
        Some(Candle { t: t.as_i64()? * 1000, o: col("open", i)?, h: col("high", i)?, l: col("low", i)?,
                      c: col("close", i)?, v: col("volume", i).unwrap_or(0.0) })
    }).collect()
}

/// Docs: data.<scrip>.candles[{ts (epoch seconds), o,h,l,c,v}]
fn parse_ind_candles(v: &Value, code: &str) -> Vec<Candle> {
    v["data"][code]["candles"].as_array().map(|a| a.iter().filter_map(|c| {
        Some(Candle { t: c["ts"].as_i64()? * 1000, o: c["o"].as_f64()?, h: c["h"].as_f64()?,
                      l: c["l"].as_f64()?, c: c["c"].as_f64()?, v: c["v"].as_f64().unwrap_or(0.0) })
    }).collect()).unwrap_or_default()
}

fn parse_ind_ltp(v: &Value, code: &str) -> Option<f64> {
    v["data"][code]["live_price"].as_f64()
}

/// (yahoo interval, indstocks interval, indstocks max window in days)
fn interval_map(i: &str) -> Option<(&'static str, &'static str, i64)> {
    Some(match i {
        "1m" => ("1m", "1minute", 7), "5m" => ("5m", "5minute", 7), "15m" => ("15m", "15minute", 7),
        "1h" => ("60m", "60minute", 15), "1d" => ("1d", "1day", 365), _ => return None,
    })
}
fn range_days(r: &str) -> Option<i64> {
    Some(match r { "1d" => 1, "5d" => 5, "1mo" => 30, "6mo" => 183, _ => return None })
}

fn split_csv(l: &str) -> Vec<String> {
    let (mut out, mut cur, mut q) = (vec![], String::new(), false);
    for c in l.chars() {
        match c {
            '"' => q = !q,
            ',' if !q => out.push(std::mem::take(&mut cur).trim().to_string()),
            _ => cur.push(c),
        }
    }
    out.push(cur.trim().to_string());
    out
}

/// Instruments master (CSV, cols incl. EXCH, SECURITY_ID, TRADING_SYMBOL) -> NSE trading symbol to scrip code.
fn parse_instruments(csv: &str) -> HashMap<String, String> {
    let mut lines = csv.lines();
    let hdr = split_csv(lines.next().unwrap_or(""));
    let idx = |n: &str| hdr.iter().position(|h| h.eq_ignore_ascii_case(n));
    let (Some(e), Some(id), Some(ts)) = (idx("EXCH"), idx("SECURITY_ID"), idx("TRADING_SYMBOL")) else { return HashMap::new() };
    let mut m = HashMap::new();
    for l in lines {
        let f = split_csv(l);
        if f.len() > e.max(id).max(ts) && f[e].eq_ignore_ascii_case("NSE") {
            m.entry(f[ts].to_uppercase()).or_insert(format!("NSE_{}", f[id]));
        }
    }
    m
}

#[derive(Default)]
struct DataStatus { indstocks: String, yahoo: String }

#[derive(Serialize, Deserialize, Clone, Debug)]
struct Pos {
    qty: f64,
    avg: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct Order {
    id: String,
    symbol: String,
    side: String,
    qty: f64,
    #[serde(rename = "type")]
    typ: String,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fill_price: Option<f64>,
    created: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    filled: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct Point {
    t: String,
    equity: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct Ledger {
    start_cash: f64,
    cash: f64,
    fx_inr: f64,
    positions: BTreeMap<String, Pos>,
    orders: Vec<Order>,
    prices: BTreeMap<String, f64>,
    history: Vec<Point>,
    log: Vec<String>,
    #[serde(default)]
    halted: bool,
}

fn seed() -> Ledger {
    let ord = |id: &str, side: &str, typ: &str, status: &str, price, fill_price, filled| Order {
        id: id.into(), symbol: "MBX".into(), side: side.into(), qty: 28.0, typ: typ.into(),
        status: status.into(), price, fill_price,
        created: if id == "seed-buy" { "2026-12-09T21:34:49".into() } else { now() },
        filled, reason: None, note: None,
    };
    Ledger {
        start_cash: 2222.22, cash: 60.62, fx_inr: 90.0,
        positions: BTreeMap::from([("MBX".into(), Pos { qty: 28.0, avg: 77.20 })]),
        orders: vec![
            ord("seed-buy", "BUY", "MARKET", "FILLED", None, Some(77.20), Some("2026-12-09T21:34:49".into())),
            ord("risk-stop", "SELL", "STOP", "OPEN", Some(62.0), None, None),
        ],
        prices: BTreeMap::new(), history: vec![],
        log: vec!["Seeded paper account: 28 MBX @ $77.20, stop-loss $62.".into()],
        halted: false,
    }
}

fn ledger_path() -> String {
    format!("{DIR}/ledger.json")
}

fn load() -> Ledger {
    match std::fs::read_to_string(ledger_path()) {
        Ok(s) => serde_json::from_str(&s).expect("ledger.json is invalid"),
        Err(_) => seed(),
    }
}

fn save(l: &Ledger) {
    // write-then-rename so a crash never leaves a half-written ledger
    let tmp = format!("{}.tmp", ledger_path());
    if let Err(e) = std::fs::write(&tmp, serde_json::to_string_pretty(l).unwrap())
        .and_then(|_| std::fs::rename(&tmp, ledger_path()))
    {
        eprintln!("save failed: {e}");
    }
}

fn triggered(o: &Order, p: f64) -> bool {
    let (buy, lvl) = (o.side == "BUY", o.price.unwrap_or(0.0));
    match o.typ.as_str() {
        "MARKET" => true,
        "LIMIT" => if buy { p <= lvl } else { p >= lvl },
        "STOP" => if buy { p >= lvl } else { p <= lvl },
        _ => false,
    }
}

const MAX_POS_PCT: f64 = 0.40;
const KILL_PCT: f64 = 0.75;
const HALT_MSG: &str = "halted: drawdown 25%";
const CAP_MSG: &str = "position cap 40%";

fn equity(l: &Ledger) -> f64 {
    l.cash + l.positions.iter().map(|(s, v)| v.qty * l.prices.get(s).copied().unwrap_or(v.avg)).sum::<f64>()
}

/// Latch the kill switch once equity falls to 75% of start cash. Never auto-clears.
fn check_halt(l: &mut Ledger) {
    if !l.halted && equity(l) <= KILL_PCT * l.start_cash {
        l.halted = true;
        let m = format!("{} KILL SWITCH: equity ${:.2} <= 75% of start, BUYs halted", now(), equity(l));
        println!("{m}");
        l.log.push(m);
    }
}

/// BUY-only gate: halted switch, then 40% single-name cap on post-fill value.
fn buy_gate(l: &Ledger, sym: &str, qty: f64, price: f64) -> Result<(), String> {
    if l.halted {
        return Err(HALT_MSG.into());
    }
    let held = l.positions.get(sym).map_or(0.0, |p| p.qty);
    if (held + qty) * price > MAX_POS_PCT * equity(l) {
        return Err(CAP_MSG.into());
    }
    Ok(())
}

fn note_suffix(n: &Option<String>) -> String {
    n.as_ref().map(|n| format!(" \u{2014} {n}")).unwrap_or_default()
}

fn fill(l: &mut Ledger, idx: usize, price: f64) {
    let o = l.orders[idx].clone();
    let cost = price * o.qty;
    let mut pos = l.positions.get(&o.symbol).cloned().unwrap_or(Pos { qty: 0.0, avg: 0.0 });
    let reject = |l: &mut Ledger, why: &str| {
        l.orders[idx].status = "REJECTED".into();
        l.orders[idx].reason = Some(why.into());
        let m = format!("{} REJECTED {} {} {}: {why}{}", now(), o.side, o.qty, o.symbol, note_suffix(&o.note));
        println!("{m}");
        l.log.push(m);
    };
    if o.side == "BUY" {
        if l.halted {
            return reject(l, HALT_MSG);
        }
        if cost > l.cash {
            return reject(l, "insufficient cash");
        }
        if let Err(e) = buy_gate(l, &o.symbol, o.qty, price) {
            return reject(l, &e);
        }
        l.cash -= cost;
        pos.avg = (pos.avg * pos.qty + cost) / (pos.qty + o.qty);
        pos.qty += o.qty;
    } else {
        if o.qty > pos.qty {
            return reject(l, "not enough shares");
        }
        l.cash += cost;
        pos.qty -= o.qty;
    }
    if pos.qty.abs() > 1e-9 {
        l.positions.insert(o.symbol.clone(), pos);
    } else {
        l.positions.remove(&o.symbol);
    }
    let w = &mut l.orders[idx];
    w.status = "FILLED".into();
    w.fill_price = Some(round(price, 4));
    w.filled = Some(now());
    let m = format!("{} FILLED {} {} {} @ ${:.2} ({}){}", now(), o.side, o.qty, o.symbol, price, o.typ, note_suffix(&o.note));
    println!("{m}");
    l.log.push(m);
}

fn matcher(l: &mut Ledger) {
    for i in 0..l.orders.len() {
        let o = &l.orders[i];
        if o.status != "OPEN" {
            continue;
        }
        if let Some(&p) = l.prices.get(&o.symbol) {
            if p != 0.0 && triggered(o, p) {
                fill(l, i, p);
            }
        }
    }
}

fn tail<T: Clone>(v: &[T], n: usize) -> Vec<T> {
    v[v.len().saturating_sub(n)..].iter().rev().cloned().collect()
}

fn snapshot(l: &Ledger) -> Value {
    let positions: Vec<Value> = l.positions.iter().map(|(s, v)| {
        let p = l.prices.get(s).copied();
        json!({"symbol": s, "qty": v.qty, "avg": v.avg, "price": p,
               "pnl": round((p.unwrap_or(v.avg) - v.avg) * v.qty, 2)})
    }).collect();
    let eq = equity(l);
    json!({"cash": round(l.cash, 2), "equity": round(eq, 2), "start": l.start_cash,
           "pnl": round(eq - l.start_cash, 2), "fx_inr": l.fx_inr, "positions": positions,
           "orders": tail(&l.orders, 50), "history": l.history, "halted": l.halted, "log": tail(&l.log, 30)})
}

#[derive(Clone)]
struct App {
    st: Arc<Mutex<Ledger>>,
    http: reqwest::Client,
    tok: Arc<Mutex<Tok>>,
    status: Arc<Mutex<DataStatus>>,
    sources: Arc<Mutex<BTreeMap<String, &'static str>>>,
    cache: Arc<Mutex<HashMap<(String, String, String), (Instant, Vec<Candle>, &'static str)>>>,
    instruments: Arc<Mutex<Option<(Instant, HashMap<String, String>)>>>,
    inst_try: Arc<Mutex<Option<Instant>>>,
    real: Arc<Mutex<HashMap<String, (Instant, Result<Value, String>)>>>,
}

impl App {
    fn set_ind(&self, s: &str) { self.status.lock().unwrap().indstocks = s.into(); }
    fn set_yahoo(&self, s: &str) { self.status.lock().unwrap().yahoo = s.into(); }

    /// Token check only (no network). Updates data_status.indstocks when unusable.
    fn ind_ready(&self) -> Result<(), String> {
        match self.tok.lock().unwrap().current(false) {
            Ok(_) => Ok(()),
            Err(s) => { self.set_ind(s); Err(s.into()) }
        }
    }

    /// NSE trading symbol -> scrip code via the cached instruments master (cache/instruments_equity.csv).
    fn scrip(&self, sym: &str) -> Result<String, String> {
        let mut g = self.instruments.lock().unwrap();
        if g.as_ref().is_none_or(|(t, _)| t.elapsed() > Duration::from_secs(3600)) {
            let csv = std::fs::read_to_string(format!("{DIR}/cache/instruments_equity.csv")).unwrap_or_default();
            *g = Some((Instant::now(), parse_instruments(&csv)));
        }
        g.as_ref().unwrap().1.get(sym).cloned().ok_or_else(|| format!("no scrip code for {sym} (instruments master missing or symbol unknown)"))
    }

    /// GET only, URL only via indstocks_url. Re-reads the token on 401.
    async fn ind_get(&self, path_and_query: &str) -> Result<Value, String> {
        let t = self.ind_text(path_and_query).await?;
        serde_json::from_str(&t).map_err(|e| { self.set_ind("error"); e.to_string() })
    }

    async fn ind_text(&self, path_and_query: &str) -> Result<String, String> {
        self.auth_get(indstocks_url(path_and_query)?).await
    }

    /// US holdings page. URL comes ONLY from global_portfolio_url.
    async fn ind_global_get(&self, offset: u32) -> Result<Value, String> {
        let t = self.auth_get(global_portfolio_url(offset)).await?;
        serde_json::from_str(&t).map_err(|e| e.to_string())
    }

    /// GET with the token; private, callers pass only URLs from indstocks_url / global_portfolio_url.
    async fn auth_get(&self, url: String) -> Result<String, String> {
        let mut force = false;
        for _ in 0..2 {
            let tok = self.tok.lock().unwrap().current(force).map_err(|s| { self.set_ind(s); s.to_string() })?;
            let r = self.http.get(&url).header("Authorization", &tok).send().await
                .map_err(|e| { self.set_ind("error"); e.without_url().to_string() })?;
            if r.status() == StatusCode::UNAUTHORIZED {
                let mut t = self.tok.lock().unwrap();
                if t.current(true) == Ok(tok.clone()) { // same token still on disk: it is dead
                    t.bad = Some(tok);
                    drop(t);
                    self.set_ind("expired");
                    return Err("expired".into());
                }
                force = true;
                continue;
            }
            if !r.status().is_success() {
                self.set_ind("error");
                return Err(format!("indstocks http {}", r.status()));
            }
            return r.text().await.map_err(|e| { self.set_ind("error"); e.to_string() });
        }
        self.set_ind("expired");
        Err("expired".into())
    }

    /// At most once a day, and only with a token. Failed tries wait 1h.
    async fn refresh_instruments(&self) {
        let path = format!("{DIR}/cache/instruments_equity.csv");
        let fresh = std::fs::metadata(&path).and_then(|m| m.modified()).ok()
            .and_then(|t| t.elapsed().ok()).is_some_and(|e| e < Duration::from_secs(86_400));
        if fresh || self.ind_ready().is_err() {
            return;
        }
        {
            let mut last = self.inst_try.lock().unwrap();
            if last.is_some_and(|t| t.elapsed() < TOKEN_MAX_AGE) { return; }
            *last = Some(Instant::now());
        }
        match self.ind_text("/market/instruments?source=equity").await {
            Ok(csv) if !parse_instruments(&csv).is_empty() => {
                let tmp = format!("{path}.tmp");
                let w = std::fs::create_dir_all(format!("{DIR}/cache")).and_then(|_| std::fs::write(&tmp, &csv))
                    .and_then(|_| std::fs::rename(&tmp, &path));
                match w {
                    Ok(_) => { *self.instruments.lock().unwrap() = None; println!("instruments master refreshed"); }
                    Err(e) => eprintln!("instruments save failed: {e}"),
                }
            }
            Ok(_) => { self.set_ind("error"); eprintln!("instruments master unparseable"); }
            Err(e) => eprintln!("instruments download failed: {e}"),
        }
    }

    async fn yahoo_chart(&self, ysym: &str, interval: &str, range: &str) -> Result<Value, String> {
        let url = format!("https://query1.finance.yahoo.com/v8/finance/chart/{ysym}?interval={interval}&range={range}");
        let r = self.http.get(url).header("User-Agent", "paper-trader/1.0").send().await
            .and_then(|r| r.error_for_status());
        let v = match r { Ok(r) => r.json::<Value>().await.map_err(|e| e.to_string()), Err(e) => Err(e.to_string()) };
        self.set_yahoo(if v.is_ok() { "ok" } else { "error" });
        v
    }

    async fn yahoo_price(&self, ysym: &str) -> Result<f64, String> {
        let v = self.yahoo_chart(ysym, "1m", "1d").await?;
        v["chart"]["result"][0]["meta"]["regularMarketPrice"].as_f64().ok_or("no regularMarketPrice".into())
    }

    async fn ind_price(&self, sym: &str) -> Result<f64, String> {
        self.ind_ready()?;
        let code = self.scrip(sym).inspect_err(|_| self.set_ind("error"))?;
        let v = self.ind_get(&format!("/market/quotes/ltp?scrip-codes={code}")).await?;
        match parse_ind_ltp(&v, &code) {
            Some(p) => { self.set_ind("ok"); Ok(p) }
            None => { self.set_ind("error"); Err("no live_price".into()) }
        }
    }

    /// Price + source. India: INDstocks first, Yahoo `.NS` fallback. US: Yahoo.
    async fn price(&self, sym: &str) -> Result<(f64, &'static str), String> {
        let r = route(sym);
        if let Route::India(s) = &r {
            if let Ok(p) = self.ind_price(s).await {
                return Ok((p, "indstocks"));
            }
        }
        self.yahoo_price(&yahoo_sym(&r)).await.map(|p| (p, "yahoo"))
    }

    async fn ind_candles(&self, sym: &str, interval: &str, range: &str) -> Result<Vec<Candle>, String> {
        self.ind_ready()?;
        let (_, iv, max_days) = interval_map(interval).ok_or("bad interval")?;
        let days = range_days(range).ok_or("bad range")?.min(max_days);
        let code = self.scrip(sym).inspect_err(|_| self.set_ind("error"))?;
        let end = chrono::Utc::now().timestamp_millis();
        let start = end - days * 86_400_000;
        let v = self.ind_get(&format!("/market/historical/{iv}?scrip-codes={code}&start_time={start}&end_time={end}")).await?;
        self.set_ind("ok");
        Ok(parse_ind_candles(&v, &code))
    }

    async fn candles(&self, sym: &str, interval: &str, range: &str) -> Result<(Vec<Candle>, &'static str), String> {
        let (yi, _, _) = interval_map(interval).ok_or("bad interval (1m,5m,15m,1h,1d)")?;
        range_days(range).ok_or("bad range (1d,5d,1mo,6mo)")?;
        let r = route(sym);
        let key = (format!("{r:?}"), interval.to_string(), range.to_string());
        if let Some((t, c, s)) = self.cache.lock().unwrap().get(&key) {
            if t.elapsed() < CANDLE_TTL { return Ok((c.clone(), s)); }
        }
        let mut out = None;
        if let Route::India(s) = &r {
            if let Ok(c) = self.ind_candles(s, interval, range).await {
                if !c.is_empty() { out = Some((c, "indstocks")); }
            }
        }
        let out = match out {
            Some(o) => o,
            None => {
                let v = self.yahoo_chart(&yahoo_sym(&r), yi, range).await?;
                (parse_yahoo_candles(&v), "yahoo")
            }
        };
        self.cache.lock().unwrap().insert(key, (Instant::now(), out.0.clone(), out.1));
        Ok(out)
    }
}

async fn tick(app: &App) {
    app.refresh_instruments().await;
    let syms: Vec<String> = {
        let l = app.st.lock().unwrap();
        let mut s: Vec<String> = l.positions.keys().cloned().collect();
        s.extend(l.orders.iter().filter(|o| o.status == "OPEN").map(|o| o.symbol.clone()));
        s.sort();
        s.dedup();
        s
    };
    let mut res = vec![];
    for s in syms {
        let r = app.price(&s).await;
        res.push((s, r));
    }
    let mut l = app.st.lock().unwrap();
    for (s, r) in res {
        match r {
            Ok((p, src)) => { app.sources.lock().unwrap().insert(s.clone(), src); l.prices.insert(s, p); }
            Err(e) => l.log.push(format!("{} price fetch failed for {s}: {e}", now())),
        }
    }
    check_halt(&mut l);
    matcher(&mut l);
    let pt = Point { t: now(), equity: round(equity(&l), 2) };
    l.history.push(pt);
    let n = l.history.len().saturating_sub(20000);
    l.history.drain(..n);
    let n = l.log.len().saturating_sub(200);
    l.log.drain(..n);
    save(&l);
}

// ---------------------------------------------------------------------------
// Real INDmoney account view (read-only). GET only, via ind_get / ind_global_get.
// ---------------------------------------------------------------------------
fn num(v: &Value) -> Option<f64> { v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())) }

fn status_of(e: &str) -> String {
    if e == "expired" || e == "no_token" { return e.into(); }
    match e.strip_prefix("indstocks http ") { Some(c) => format!("error: http {}", c.split(' ').next().unwrap_or(c)), None => format!("error: {e}") }
}

/// One holdings row: value/pnl from ltp, falling back to avg when no quote.
fn hold_row(symbol: &str, qty: f64, avg: f64, ltp: Option<f64>) -> Value {
    let px = ltp.unwrap_or(avg);
    let pnl = (px - avg) * qty;
    json!({"symbol": symbol, "qty": qty, "avg": round(avg, 2), "ltp": ltp, "value": round(px * qty, 2),
           "pnl": round(pnl, 2), "pnl_pct": if avg * qty != 0.0 { round(pnl / (avg * qty) * 100.0, 2) } else { 0.0 }})
}

fn in_holdings(raw: &Value, ltp: &HashMap<String, f64>) -> Vec<Value> {
    raw["data"].as_array().into_iter().flatten().filter_map(|h| {
        let qty = num(&h["total_qty"]).or_else(|| num(&h["quantity"]))?;
        if qty == 0.0 { return None; }
        let id = h["security_id"].to_string().trim_matches('"').to_string();
        Some(hold_row(h["symbol"].as_str().unwrap_or(&id), qty, num(&h["avg_price"]).unwrap_or(0.0), ltp.get(&format!("NSE_{id}")).copied()))
    }).collect()
}

fn in_positions(raw: &Value, ltp: &HashMap<String, f64>) -> Vec<Value> {
    raw["data"].as_array().into_iter().flatten().map(|p| {
        let (q, avg) = (num(&p["net_qty"]).unwrap_or(0.0), num(&p["avg_price"]).unwrap_or(0.0));
        let id = p["security_id"].to_string().trim_matches('"').to_string();
        let l = ltp.get(&format!("NSE_{id}")).copied();
        json!({"symbol": p["symbol"].as_str().unwrap_or(&id), "net_qty": q, "avg": round(avg, 2), "ltp": l,
               "unreal": l.map(|l| round((l - avg) * q, 2)), "realized": num(&p["realized_profit"]).map(|r| round(r, 2))})
    }).collect()
}

fn us_holdings(rows: &[Value], px: &HashMap<String, f64>) -> Vec<Value> {
    rows.iter().filter(|h| h["is_active"].as_bool() != Some(false)).filter_map(|h| {
        let (s, q) = (h["symbol"].as_str()?, num(&h["quantity"])?);
        (q != 0.0).then(|| hold_row(s, q, num(&h["avg_price"]).unwrap_or(0.0), px.get(s).copied()))
    }).collect()
}

fn sum(rows: &[Value], k: &str) -> f64 { round(rows.iter().filter_map(|r| r[k].as_f64()).sum::<f64>() + 0.0, 2) }

impl App {
    /// Caches Ok and Err alike so a failing upstream is not hammered (US limit is 10/min).
    async fn cached<F: std::future::Future<Output = Result<Value, String>>>(&self, k: &str, ttl: Duration, f: F) -> Result<Value, String> {
        if let Some((t, v)) = self.real.lock().unwrap().get(k) { if t.elapsed() < ttl { return v.clone(); } }
        let v = f.await;
        self.real.lock().unwrap().insert(k.into(), (Instant::now(), v.clone()));
        v
    }

    async fn us_raw(&self) -> Result<Value, String> {
        let (mut all, mut off) = (vec![], 0u32);
        for _ in 0..5 {
            let v = self.ind_global_get(off).await?;
            let d = &v["data"];
            all.extend(d["holdings"].as_array().cloned().unwrap_or_default());
            match (d["has_more"].as_bool(), d["next_offset"].as_u64()) { (Some(true), Some(n)) if n as u32 > off => off = n as u32, _ => break }
        }
        Ok(Value::Array(all))
    }

    async fn real_build(&self) -> Value {
        let t30 = Duration::from_secs(30);
        let ready = self.ind_ready();
        let (h, p, f, u) = if let Err(e) = ready {
            let e: Result<Value, String> = Err(e);
            (e.clone(), e.clone(), e.clone(), e)
        } else {
            (self.cached("holdings", t30, self.ind_get("/portfolio/holdings")).await,
             self.cached("positions", t30, self.ind_get("/portfolio/positions")).await,
             self.cached("funds", t30, self.ind_get("/funds")).await,
             self.cached("us", Duration::from_secs(60), self.us_raw()).await)
        };
        // one LTP batch (chunks of 50) for every India security
        let mut codes: Vec<String> = [&h, &p].iter().filter_map(|r| r.as_ref().ok()).flat_map(|v| v["data"].as_array().cloned().unwrap_or_default())
            .map(|x| format!("NSE_{}", x["security_id"].to_string().trim_matches('"'))).filter(|c| c != "NSE_null").collect();
        codes.sort(); codes.dedup();
        let mut ltp = HashMap::new();
        for ch in codes.chunks(50) {
            let j = ch.join(",");
            if let Ok(v) = self.ind_get(&format!("/market/quotes/ltp?scrip-codes={j}")).await {
                for c in ch { if let Some(x) = parse_ind_ltp(&v, c) { ltp.insert(c.clone(), x); } }
            }
        }
        let ih = h.as_ref().map(|v| in_holdings(v, &ltp)).unwrap_or_default();
        let ip = p.as_ref().map(|v| in_positions(v, &ltp)).unwrap_or_default();
        let funds = f.as_ref().ok().map(|v| { let d = &v["data"];
            json!({"sod_balance": num(&d["sod_balance"]), "withdrawal_balance": num(&d["withdrawal_balance"]),
                   "realized_pnl": num(&d["realized_pnl"]), "unrealized_pnl": num(&d["unrealized_pnl"])}) });
        let urows = u.as_ref().ok().and_then(|v| v.as_array().cloned()).unwrap_or_default();
        let mut px = HashMap::new();
        for r in &urows { if let Some(s) = r["symbol"].as_str().filter(|s| valid_symbol(s)) {
            if !px.contains_key(s) { if let Ok(x) = self.yahoo_price(s).await { px.insert(s.to_string(), x); } } } }
        let uh = us_holdings(&urows, &px);
        let st = |r: &Result<Value, String>| r.as_ref().err().map_or("ok".to_string(), |e| status_of(e));
        let ind = [&h, &p, &f].iter().find(|r| r.is_err()).map_or("ok".into(), |r| st(r));
        json!({"status": {"ind": ind, "global": st(&u)}, "in_holdings": ih, "in_positions": ip, "funds": funds, "us_holdings": uh,
               "totals": {"in_value": sum(&ih, "value"), "in_pnl": sum(&ih, "pnl"), "us_value_usd": sum(&uh, "value"), "us_pnl_usd": sum(&uh, "pnl")},
               "updated": chrono::Utc::now().to_rfc3339()})
    }
}

async fn real_api(State(a): State<App>) -> Json<Value> {
    Json(a.cached("real", Duration::from_secs(5), async { Ok(a.real_build().await) }).await.unwrap_or_default())
}

fn bad(msg: impl ToString) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": msg.to_string()}))).into_response()
}

async fn portfolio(State(a): State<App>) -> Json<Value> {
    let mut v = snapshot(&a.st.lock().unwrap());
    let _ = a.ind_ready(); // surfaces no_token/expired even when no Indian position is held
    let src = a.sources.lock().unwrap().clone();
    for p in v["positions"].as_array_mut().into_iter().flatten() {
        let k = p["symbol"].as_str().unwrap_or("").to_string();
        p["source"] = json!(src.get(&k).copied().unwrap_or("yahoo"));
    }
    let st = a.status.lock().unwrap();
    v["data_status"] = json!({"indstocks": st.indstocks, "yahoo": st.yahoo});
    Json(v)
}

fn valid_symbol(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || ".-=^:".contains(c))
}

async fn quote_api(State(a): State<App>, Path(sym): Path<String>) -> Response {
    let symbol = sym.trim().to_uppercase();
    if !valid_symbol(&symbol) {
        return bad("bad symbol");
    }
    match a.price(&symbol).await {
        Ok((price, source)) => Json(json!({"symbol": symbol, "price": price, "source": source})).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"error": format!("quote failed: {e}")}))).into_response(),
    }
}

fn parse_note(b: &Value) -> Result<Option<String>, String> {
    match b.get("note") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(n)) if n.chars().count() <= 280 => Ok(Some(n.clone()).filter(|n| !n.is_empty())),
        Some(Value::String(_)) => Err("note too long (max 280 chars)".into()),
        Some(_) => Err("note must be a string".into()),
    }
}

async fn place(State(a): State<App>, body: Option<Json<Value>>) -> Response {
    let b = body.map(|j| j.0).unwrap_or(json!({}));
    let side = b["side"].as_str().unwrap_or("").to_uppercase();
    let typ = b.get("type").and_then(|t| t.as_str()).unwrap_or("MARKET").to_uppercase();
    let symbol = b["symbol"].as_str().unwrap_or("").trim().to_uppercase();
    let qty = b["qty"].as_f64().unwrap_or(0.0);
    if !["BUY", "SELL"].contains(&side.as_str()) || !["MARKET", "LIMIT", "STOP"].contains(&typ.as_str()) || qty <= 0.0 {
        return bad("bad order");
    }
    if !valid_symbol(&symbol) {
        return bad("bad symbol");
    }
    let note = match parse_note(&b) { Ok(n) => n, Err(e) => return bad(e) };
    let price = if typ == "MARKET" { None } else {
        match b["price"].as_f64().filter(|p| *p > 0.0) {
            Some(p) => Some(p),
            None => return bad("price required for LIMIT/STOP"),
        }
    };
    let known = a.st.lock().unwrap().prices.contains_key(&symbol);
    let fetched = if known { None } else {
        match a.price(&symbol).await { Ok((p, _)) => Some(p), Err(e) => return bad(format!("quote failed: {e}")) }
    };
    let mut l = a.st.lock().unwrap();
    if let Some(p) = fetched {
        l.prices.entry(symbol.clone()).or_insert(p);
    }
    check_halt(&mut l);
    if side == "BUY" {
        let ref_price = price.or_else(|| l.prices.get(&symbol).copied()).unwrap_or(0.0);
        if let Err(e) = buy_gate(&l, &symbol, qty, ref_price) {
            let m = format!("{} REJECTED {side} {qty} {symbol}: {e}{}", now(), note_suffix(&note));
            println!("{m}");
            l.log.push(m);
            save(&l);
            return bad(e);
        }
    }
    let o = Order {
        id: uuid::Uuid::new_v4().simple().to_string()[..8].into(), symbol, side, qty, typ,
        status: "OPEN".into(), price, fill_price: None, created: now(), filled: None, reason: None, note,
    };
    l.orders.push(o.clone());
    let m = format!("{} PLACED {} {} {} {}{}", now(), o.side, o.qty, o.symbol, o.typ, note_suffix(&o.note));
    println!("{m}");
    l.log.push(m);
    matcher(&mut l);
    save(&l);
    let out = l.orders.iter().find(|x| x.id == o.id).cloned().unwrap_or(o);
    Json(out).into_response()
}

async fn cancel(State(a): State<App>, Path(id): Path<String>) -> Response {
    let mut l = a.st.lock().unwrap();
    match l.orders.iter_mut().find(|o| o.id == id && o.status == "OPEN") {
        Some(o) => {
            o.status = "CANCELLED".into();
            let o = o.clone();
            save(&l);
            Json(o).into_response()
        }
        None => (StatusCode::NOT_FOUND, Json(json!({"error": "not found"}))).into_response(),
    }
}

#[derive(Deserialize)]
struct CandleQ { interval: Option<String>, range: Option<String> }

async fn candles_api(State(a): State<App>, Path(sym): Path<String>, Query(q): Query<CandleQ>) -> Response {
    let symbol = sym.trim().to_uppercase();
    if !valid_symbol(&symbol) {
        return bad("bad symbol");
    }
    let (iv, rg) = (q.interval.unwrap_or("5m".into()), q.range.unwrap_or("1d".into()));
    if interval_map(&iv).is_none() || range_days(&rg).is_none() {
        return bad("interval must be 1m,5m,15m,1h,1d; range 1d,5d,1mo,6mo");
    }
    match a.candles(&symbol, &iv, &rg).await {
        Ok((candles, source)) => Json(json!({"symbol": symbol, "source": source, "candles": candles})).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"error": format!("candles failed: {e}")}))).into_response(),
    }
}

async fn index() -> Response {
    match tokio::fs::read(format!("{DIR}/web/index.html")).await {
        Ok(b) => ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], b).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "web/index.html not found").into_response(),
    }
}

#[tokio::main]
async fn main() {
    let app = App {
        st: Arc::new(Mutex::new(load())),
        http: reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap(),
        tok: Default::default(),
        status: Arc::new(Mutex::new(DataStatus { indstocks: "no_token".into(), yahoo: "ok".into() })),
        sources: Default::default(),
        cache: Default::default(),
        instruments: Default::default(),
        inst_try: Default::default(),
        real: Default::default(),
    };
    let bg = app.clone();
    tokio::spawn(async move {
        loop {
            tick(&bg).await;
            tokio::time::sleep(Duration::from_secs(POLL_SECONDS)).await;
        }
    });
    let router = Router::new()
        .route("/api/portfolio", get(portfolio))
        .route("/api/quote/{symbol}", get(quote_api))
        .route("/api/real", get(real_api))
        .route("/api/candles/{symbol}", get(candles_api))
        .route("/api/orders", post(place))
        .route("/api/orders/{id}/cancel", post(cancel))
        .fallback(get(index))
        .with_state(app);
    let port = std::env::var("PORT").unwrap_or_else(|_| "8765".into());
    let l = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await.unwrap();
    println!("Paper engine on http://127.0.0.1:{port} (fake money only)");
    axum::serve(l, router).await.unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ord(side: &str, typ: &str, price: Option<f64>, qty: i64) -> Order {
        Order { id: "t".into(), symbol: "X".into(), side: side.into(), qty: qty as f64, typ: typ.into(),
                status: "OPEN".into(), price, fill_price: None, created: now(), filled: None, reason: None, note: None }
    }
    fn ledger(cash: f64, pos: Option<(i64, f64)>) -> Ledger {
        let mut l = seed();
        l.orders.clear(); l.positions.clear(); l.cash = cash;
        if let Some((qty, avg)) = pos { l.positions.insert("X".into(), Pos { qty: qty as f64, avg }); }
        l
    }

    #[test]
    fn trigger_rules() {
        assert!(triggered(&ord("BUY", "MARKET", None, 1), 1.0));
        assert!(triggered(&ord("SELL", "MARKET", None, 1), 1.0));
        assert!(triggered(&ord("BUY", "LIMIT", Some(10.0), 1), 10.0));
        assert!(!triggered(&ord("BUY", "LIMIT", Some(10.0), 1), 10.01));
        assert!(triggered(&ord("SELL", "LIMIT", Some(10.0), 1), 10.0));
        assert!(!triggered(&ord("SELL", "LIMIT", Some(10.0), 1), 9.99));
        assert!(triggered(&ord("BUY", "STOP", Some(10.0), 1), 10.0));
        assert!(!triggered(&ord("BUY", "STOP", Some(10.0), 1), 9.99));
        assert!(triggered(&ord("SELL", "STOP", Some(10.0), 1), 10.0));
        assert!(!triggered(&ord("SELL", "STOP", Some(10.0), 1), 10.01));
    }

    #[test]
    fn rejects_insufficient_cash() {
        let mut l = ledger(50.0, None);
        l.orders.push(ord("BUY", "MARKET", None, 10));
        fill(&mut l, 0, 10.0);
        assert_eq!(l.orders[0].status, "REJECTED");
        assert_eq!(l.orders[0].reason.as_deref(), Some("insufficient cash"));
        assert_eq!(l.cash, 50.0);
        assert!(l.positions.is_empty());
    }

    #[test]
    fn rejects_oversell() {
        let mut l = ledger(0.0, Some((5, 10.0)));
        l.orders.push(ord("SELL", "MARKET", None, 6));
        fill(&mut l, 0, 10.0);
        assert_eq!(l.orders[0].status, "REJECTED");
        assert_eq!(l.orders[0].reason.as_deref(), Some("not enough shares"));
        assert_eq!(l.positions["X"].qty, 5.0);
    }

    #[test]
    fn weighted_average_cost_and_close() {
        let mut l = ledger(1000.0, Some((10, 10.0)));
        l.orders.push(ord("BUY", "MARKET", None, 10));
        fill(&mut l, 0, 20.0);
        assert_eq!(l.positions["X"].qty, 20.0);
        assert!((l.positions["X"].avg - 15.0).abs() < 1e-9);
        assert!((l.cash - 800.0).abs() < 1e-9);
        // partial sell keeps avg; full sell removes the position
        l.orders.push(ord("SELL", "MARKET", None, 5));
        fill(&mut l, 1, 30.0);
        assert!((l.positions["X"].avg - 15.0).abs() < 1e-9);
        l.orders.push(ord("SELL", "MARKET", None, 15));
        fill(&mut l, 2, 30.0);
        assert!(l.positions.is_empty());
        assert!((l.cash - 1400.0).abs() < 1e-9);
        assert_eq!(l.orders[2].status, "FILLED");
    }

    #[test]
    fn position_cap_40pct() {
        // equity = 700 cash + 10*30 = 1000; cap = 400
        let mut l = ledger(700.0, Some((10, 30.0)));
        l.prices.insert("X".into(), 30.0);
        assert!(buy_gate(&l, "X", 3.0, 30.0).is_ok()); // (10+3)*30 = 390 <= 400
        assert_eq!(buy_gate(&l, "X", 4.0, 30.0), Err("position cap 40%".to_string())); // 420 > 400
        assert!(buy_gate(&l, "Y", 13.0, 30.0).is_ok()); // new name 390
        // fill() enforces it too, and SELLs are never gated
        l.orders.push(ord("BUY", "MARKET", None, 4));
        fill(&mut l, 0, 30.0);
        assert_eq!(l.orders[0].reason.as_deref(), Some("position cap 40%"));
        l.orders.push(ord("SELL", "MARKET", None, 10));
        fill(&mut l, 1, 30.0);
        assert_eq!(l.orders[1].status, "FILLED");
    }

    #[test]
    fn kill_switch_latches_and_blocks_buys_only() {
        let mut l = ledger(0.0, Some((10, 100.0)));
        l.start_cash = 1000.0;
        l.prices.insert("X".into(), 75.0); // equity 750 == 75% of 1000
        check_halt(&mut l);
        assert!(l.halted);
        assert_eq!(buy_gate(&l, "X", 1.0, 75.0), Err("halted: drawdown 25%".to_string()));
        l.orders.push(ord("BUY", "MARKET", None, 1));
        fill(&mut l, 0, 75.0);
        assert_eq!(l.orders[0].reason.as_deref(), Some("halted: drawdown 25%"));
        l.orders.push(ord("SELL", "MARKET", None, 5));
        fill(&mut l, 1, 75.0);
        assert_eq!(l.orders[1].status, "FILLED");
        // recovery does not clear it
        l.prices.insert("X".into(), 500.0);
        check_halt(&mut l);
        assert!(l.halted);
        assert_eq!(snapshot(&l)["halted"], json!(true));
    }

    #[test]
    fn not_halted_above_threshold() {
        let mut l = ledger(0.0, Some((10, 100.0)));
        l.start_cash = 1000.0;
        l.prices.insert("X".into(), 75.1);
        check_halt(&mut l);
        assert!(!l.halted);
    }

    #[test]
    fn note_validation_and_logging() {
        assert_eq!(parse_note(&json!({})), Ok(None));
        assert_eq!(parse_note(&json!({"note": "hi"})), Ok(Some("hi".to_string())));
        assert!(parse_note(&json!({"note": "x".repeat(280)})).is_ok());
        assert!(parse_note(&json!({"note": "x".repeat(281)})).is_err());
        assert!(parse_note(&json!({"note": 5})).is_err());
        let mut l = ledger(1000.0, None);
        let mut o = ord("BUY", "MARKET", None, 1);
        o.note = Some("trim reason".into());
        l.orders.push(o);
        fill(&mut l, 0, 10.0);
        assert!(l.log.last().unwrap().ends_with(" \u{2014} trim reason"));
        assert_eq!(l.orders[0].note.as_deref(), Some("trim reason"));
    }

    #[test]
    fn matcher_fills_only_triggered_open_orders() {
        let mut l = ledger(1000.0, Some((10, 10.0)));
        l.prices.insert("X".into(), 8.0);
        l.orders.push(ord("SELL", "STOP", Some(9.0), 10));
        l.orders.push(ord("BUY", "LIMIT", Some(5.0), 1));
        matcher(&mut l);
        assert_eq!(l.orders[0].status, "FILLED");
        assert_eq!(l.orders[1].status, "OPEN");
    }

    #[test]
    fn indstocks_allowlist() {
        assert!(indstocks_url("/market/quotes/ltp?scrip-codes=NSE_3045").is_ok());
        assert!(indstocks_url("/market/instruments?source=equity").is_ok());
        assert!(indstocks_url("/market/historical/5minute?scrip-codes=NSE_1&start_time=1&end_time=2").is_ok());
        for p in ["/portfolio/holdings", "/portfolio/positions", "/funds"] { assert!(indstocks_url(p).is_ok(), "{p}"); }
        assert!(global_portfolio_url(99999).ends_with("offset=10000"));
        for p in ["/order", "/order/modify", "/order/cancel", "/smart/order", "/smart/order/cancel", "/orders/place", "/portfolio/holdings?x=1", "/portfolio/holdings/../order", "/funds?", "/portfolio", "/portfolio/", "/fundsX", "/generate/token", "/market/instruments", "/market/instruments?source=fno", "/market/instruments?source=equity&x=1",
                  "/market/instruments/x?source=equity", "/market/instrumentsX?source=equity",
                  "/market/quotes", "/market/quotesX/ltp", "/market/quotes/../order", "/market/historical/%2e%2e/order",
                  "//market/quotes/ltp", "market/quotes/ltp", "/market/quotes//x", "", "/user/profile?x=/market/quotes/"] {
            assert!(indstocks_url(p).is_err(), "should block {p}");
        }
    }

    #[test]
    fn symbol_routing() {
        assert_eq!(route("NSE:RELIANCE"), Route::India("RELIANCE".into()));
        assert_eq!(route("nse:reliance"), Route::India("RELIANCE".into()));
        assert_eq!(route("RELIANCE.NS"), Route::India("RELIANCE".into()));
        assert_eq!(route("MBX"), Route::Us("MBX".into()));
        assert_eq!(route("BRK-B"), Route::Us("BRK-B".into()));
        assert_eq!(yahoo_sym(&route("NSE:RELIANCE")), "RELIANCE.NS");
        assert_eq!(yahoo_sym(&route("AAPL")), "AAPL");
    }

    #[test]
    fn yahoo_candles_drop_nulls() {
        let v = json!({"chart": {"result": [{"timestamp": [100, 160, 220, 280],
            "indicators": {"quote": [{"open": [1.0, null, 3.0, 4.0], "high": [1.5, 2.5, 3.5, 4.5],
                "low": [0.5, 1.5, 2.5, 3.5], "close": [1.2, 2.2, null, 4.2], "volume": [10, 20, 30, null]}]}}]}});
        let c = parse_yahoo_candles(&v);
        assert_eq!(c, vec![
            Candle { t: 100_000, o: 1.0, h: 1.5, l: 0.5, c: 1.2, v: 10.0 },
            Candle { t: 280_000, o: 4.0, h: 4.5, l: 3.5, c: 4.2, v: 0.0 },
        ]);
        assert!(parse_yahoo_candles(&json!({"chart": {"result": null}})).is_empty());
    }

    #[test]
    fn indstocks_candles_and_ltp() {
        let v = json!({"success": true, "data": {"NSE_1594": {"candles": [
            {"ts": 1782877500, "o": 1007, "h": 1013.9, "l": 999.3, "c": 1000.4, "v": 2847163},
            {"ts": 1782881100, "o": 1000.4, "h": 1002, "l": 996.7, "c": 999.6, "v": 1389042},
            {"ts": 1782884700, "o": null, "h": 1, "l": 1, "c": 1, "v": 1}]}}});
        let c = parse_ind_candles(&v, "NSE_1594");
        assert_eq!(c.len(), 2);
        assert_eq!(c[0], Candle { t: 1782877500000, o: 1007.0, h: 1013.9, l: 999.3, c: 1000.4, v: 2847163.0 });
        assert!(parse_ind_candles(&v, "NSE_9").is_empty());
        let q = json!({"status": "success", "data": {"NSE_3045": {"live_price": 792.5}}});
        assert_eq!(parse_ind_ltp(&q, "NSE_3045"), Some(792.5));
        assert_eq!(parse_ind_ltp(&q, "NSE_1"), None);
    }

    #[test]
    fn instruments_resolution() {
        let csv = "EXCH,SEGMENT,SECURITY_ID,TRADING_SYMBOL\nBSE,E,500325,RELIANCE\nNSE,E,2885,RELIANCE\nNSE,E,3045,SBIN\n";
        let m = parse_instruments(csv);
        assert_eq!(m.get("RELIANCE").map(String::as_str), Some("NSE_2885"));
        assert_eq!(m.get("SBIN").map(String::as_str), Some("NSE_3045"));
        assert!(parse_instruments("garbage").is_empty());
        let q = parse_instruments("\"EXCH\",\"SECURITY_ID\",\"TRADING_SYMBOL\"\n\"NSE\",\"7\",\"M&M, X\"\n");
        assert_eq!(q.get("M&M, X").map(String::as_str), Some("NSE_7"));
    }

    #[test]
    fn real_join_math() {
        let h = json!({"data": [{"security_id": 3045, "symbol": "SBIN", "total_qty": 10, "avg_price": 700.0},
                                {"security_id": "1", "symbol": "ZERO", "total_qty": 0, "avg_price": 5.0},
                                {"security_id": 2, "symbol": "NOQ", "total_qty": 2, "avg_price": "100"}]});
        let ltp = HashMap::from([("NSE_3045".to_string(), 792.5)]);
        let r = in_holdings(&h, &ltp);
        assert_eq!(r.len(), 2);
        assert_eq!(r[0]["value"], json!(7925.0));
        assert_eq!(r[0]["pnl"], json!(925.0));
        assert_eq!(r[0]["pnl_pct"], json!(13.21));
        assert_eq!(r[1]["ltp"], Value::Null);
        assert_eq!(r[1]["pnl"], json!(0.0));
        let p = in_positions(&json!({"data": [{"security_id": 3045, "symbol": "SBIN", "net_qty": -5, "avg_price": 800, "realized_profit": 12.5}]}), &ltp);
        assert_eq!(p[0]["unreal"], json!(37.5));
        assert_eq!(p[0]["realized"], json!(12.5));
        let u = us_holdings(&[json!({"symbol": "AAPL", "quantity": 0.5, "avg_price": 200.0, "is_active": true}),
                              json!({"symbol": "OLD", "quantity": 1, "avg_price": 1.0, "is_active": false})],
                            &HashMap::from([("AAPL".to_string(), 210.0)]));
        assert_eq!(u.len(), 1);
        assert_eq!(u[0]["pnl"], json!(5.0));
        assert_eq!(sum(&r, "pnl"), 925.0);
        assert_eq!(status_of("indstocks http 403 Forbidden"), "error: http 403");
        assert_eq!(status_of("expired"), "expired");
    }
}
