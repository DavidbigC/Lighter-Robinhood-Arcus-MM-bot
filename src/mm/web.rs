//! The /arcus/ page and its JSON API. Behind the site's basic auth in
//! nginx; every POST and the live socket must also carry the dashboard's
//! exact Origin.

use super::{Command, MARKETS, StateReads, ladder::Params};
use axum::{
    Json, Router,
    extract::{
        Query, Request, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time,
};

/// The dashboard's base path.
pub const BASE: &str = "/arcus";
/// Rows in the all-markets trades table.
const RECENT_TRADES: usize = 300;
/// How long a state read waits for the engine to build a state after it
/// asked. Past it (engine busy or stopped) the read gets the last state built.
const STATE_WAIT: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub struct AppState {
    pub state: watch::Receiver<Arc<String>>,
    pub reads: StateReads,
    pub live: watch::Receiver<Arc<String>>,
    pub commands: mpsc::Sender<Command>,
    pub origin: String,
    ledger: PathBuf,
    csp: HeaderValue,
}

impl AppState {
    pub fn new(
        state: watch::Receiver<Arc<String>>,
        reads: StateReads,
        live: watch::Receiver<Arc<String>>,
        commands: mpsc::Sender<Command>,
        origin: String,
        ledger: PathBuf,
    ) -> Self {
        // The live socket is named outright: older Safari does not let 'self'
        // cover wss: to the same host.
        let socket = origin.replacen("https://", "wss://", 1).replacen("http://", "ws://", 1);
        let csp = format!(
            "default-src 'none'; style-src 'self'; script-src 'self'; connect-src 'self' {socket}; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
        );
        let csp = HeaderValue::from_str(&csp).unwrap_or_else(|_| HeaderValue::from_static("default-src 'none'"));
        Self { state, reads, live, commands, origin, ledger, csp }
    }
}

fn asset(kind: &'static str, body: &'static str) -> impl Fn() -> std::future::Ready<Response> + Clone {
    move || std::future::ready(([(header::CONTENT_TYPE, kind)], body).into_response())
}

pub fn router(app: AppState) -> Router {
    let page = asset("text/html; charset=utf-8", include_str!("../../web/mm.html"));
    Router::new()
        .route(BASE, get(page.clone()))
        .route(&format!("{BASE}/"), get(page))
        .route(&format!("{BASE}/mm.js"), get(asset("text/javascript; charset=utf-8", include_str!("../../web/mm.js"))))
        .route(&format!("{BASE}/mm.css"), get(asset("text/css; charset=utf-8", include_str!("../../web/mm.css"))))
        .route(&format!("{BASE}/uplot.min.js"), get(asset("text/javascript; charset=utf-8", include_str!("../../web/vendor/uplot.min.js"))))
        .route(&format!("{BASE}/uplot.min.css"), get(asset("text/css; charset=utf-8", include_str!("../../web/vendor/uplot.min.css"))))
        .route(&format!("{BASE}/api/state"), get(state))
        .route(&format!("{BASE}/api/history"), get(history))
        .route(&format!("{BASE}/api/funding"), get(funding))
        .route(&format!("{BASE}/api/pnl"), get(pnl))
        .route(&format!("{BASE}/api/trades"), get(trades))
        .route(&format!("{BASE}/api/pickoffs"), get(pickoffs))
        .route(&format!("{BASE}/api/live"), get(live))
        .route(&format!("{BASE}/api/arm"), post(|s: State<AppState>, b: Json<Market>| on_market(s, b, Command::Arm)))
        .route(&format!("{BASE}/api/disarm"), post(|s: State<AppState>, b: Json<Market>| on_market(s, b, Command::Disarm)))
        .route(&format!("{BASE}/api/maintenance"), post(maintenance))
        .route(&format!("{BASE}/api/flatten"), post(|s: State<AppState>, b: Json<Market>| on_market(s, b, Command::Flatten)))
        .route(&format!("{BASE}/api/hedger"), post(hedger))
        .route(&format!("{BASE}/api/params"), post(params))
        .layer(middleware::from_fn_with_state(app.clone(), protect))
        .with_state(app)
}

fn same_origin(app: &AppState, headers: &HeaderMap) -> bool {
    headers.get(header::ORIGIN).and_then(|o| o.to_str().ok()) == Some(app.origin.as_str())
}

async fn protect(State(app): State<AppState>, request: Request, next: Next) -> Response {
    let mut response = if request.method() == "POST" && !same_origin(&app, request.headers()) {
        (StatusCode::FORBIDDEN, "Use the HTTPS dashboard.").into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::CONTENT_SECURITY_POLICY, app.csp.clone());
    headers.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    response
}

fn json_text(body: String) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// The engine builds the page state on demand: ask, then wait for a build
/// that follows the ask, so every read is at most one build old.
async fn state(State(app): State<AppState>) -> Response {
    let mut built = app.state.clone();
    built.mark_unchanged();
    app.reads.ask();
    // A wedged, busy or stopped engine still gets an answer: the last state.
    let _ = time::timeout(STATE_WAIT, built.changed()).await;
    let body = built.borrow().as_str().to_owned();
    json_text(body)
}

async fn pnl(State(app): State<AppState>, Query(q): Query<Market>) -> Response {
    let Some(i) = market_index(&q.symbol) else {
        return (StatusCode::BAD_REQUEST, "unknown market").into_response();
    };
    let symbol = MARKETS[i].symbol;
    match tokio::task::spawn_blocking(move || super::pnl::report(&app.ledger, symbol, super::now_ms())).await {
        Ok(Ok(body)) => Json(body).into_response(),
        failure => {
            eprintln!("arcus-mm db: reading {symbol} spread report: {failure:?}");
            (StatusCode::SERVICE_UNAVAILABLE, "spread capture unavailable").into_response()
        }
    }
}

/// The newest fills over every market, for the page's all-markets table.
async fn trades(State(app): State<AppState>) -> Response {
    let symbols: Vec<&str> = MARKETS.iter().map(|m| m.symbol).collect();
    match tokio::task::spawn_blocking(move || super::pnl::recent(&app.ledger, &symbols, super::now_ms(), RECENT_TRADES)).await {
        Ok(Ok(body)) => Json(body).into_response(),
        failure => {
            eprintln!("arcus-mm db: reading recent trades: {failure:?}");
            (StatusCode::SERVICE_UNAVAILABLE, "recent trades unavailable").into_response()
        }
    }
}

/// Each market's Binance-led maker fills, for the page's tab chips and P&L line.
async fn pickoffs(State(app): State<AppState>) -> Response {
    let symbols: Vec<&str> = MARKETS.iter().map(|m| m.symbol).collect();
    match tokio::task::spawn_blocking(move || super::pnl::pickoffs(&app.ledger, &symbols, super::now_ms())).await {
        Ok(Ok(body)) => Json(body).into_response(),
        failure => {
            eprintln!("arcus-mm db: reading Binance-led pick-offs: {failure:?}");
            (StatusCode::SERVICE_UNAVAILABLE, "pick-offs unavailable").into_response()
        }
    }
}

/// Asks the engine and waits briefly for its answer.
async fn ask<T>(app: &AppState, command: impl FnOnce(oneshot::Sender<T>) -> Command) -> Option<T> {
    let (tx, rx) = oneshot::channel();
    app.commands.send(command(tx)).await.ok()?;
    time::timeout(Duration::from_secs(5), rx).await.ok()?.ok()
}

#[derive(Deserialize)]
struct HistoryQuery {
    symbol: Option<String>,
    window: Option<String>,
}

fn window_seconds(window: Option<&str>) -> u64 {
    match window {
        Some("4h") => 14_400,
        Some("24h") => 86_400,
        Some("7d") => 7 * 86_400,
        _ => 3_600,
    }
}

async fn history(State(app): State<AppState>, Query(q): Query<HistoryQuery>) -> Response {
    let market = MARKETS.iter().position(|m| Some(m.symbol) == q.symbol.as_deref()).unwrap_or(0);
    let window_s = window_seconds(q.window.as_deref());
    match ask(&app, |reply| Command::History { market, window_s, reply }).await {
        Some(body) => json_text(body),
        None => (StatusCode::SERVICE_UNAVAILABLE, "engine busy").into_response(),
    }
}

#[derive(Deserialize)]
struct FundingQuery {
    symbol: Option<String>,
}

async fn funding(State(app): State<AppState>, Query(q): Query<FundingQuery>) -> Response {
    let market = MARKETS.iter().position(|m| Some(m.symbol) == q.symbol.as_deref()).unwrap_or(0);
    match ask(&app, |reply| Command::Funding { market, reply }).await {
        Some(body) => json_text(body),
        None => (StatusCode::SERVICE_UNAVAILABLE, "engine busy").into_response(),
    }
}

/// The live socket: the five-minute tail once, then every engine frame
/// (~5 a second). A slow client just skips to the newest frame.
async fn live(State(app): State<AppState>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if !same_origin(&app, &headers) {
        return (StatusCode::FORBIDDEN, "Use the HTTPS dashboard.").into_response();
    }
    ws.on_upgrade(move |socket| stream(socket, app))
}

async fn stream(mut socket: WebSocket, app: AppState) {
    let mut frames = app.live.clone();
    frames.mark_unchanged();
    let Some(seed) = ask(&app, Command::LiveSeed).await else { return };
    if socket.send(Message::Text(seed)).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            changed = frames.changed() => {
                if changed.is_err() {
                    return;
                }
                let frame = frames.borrow_and_update().as_str().to_owned();
                if socket.send(Message::Text(frame)).await.is_err() {
                    return;
                }
            }
            incoming = socket.recv() => match incoming {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

async fn send(State(app): State<AppState>, command: Command) -> Response {
    match app.commands.send(command).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "engine stopped").into_response(),
    }
}

#[derive(Deserialize)]
struct Hedger {
    on: bool,
}

async fn hedger(app: State<AppState>, Json(body): Json<Hedger>) -> Response {
    send(app, Command::Hedger(body.on)).await
}

#[derive(Deserialize)]
struct Maintenance {
    paused: bool,
}

async fn maintenance(State(app): State<AppState>, Json(body): Json<Maintenance>) -> Response {
    match ask(&app, |reply| Command::Maintenance { paused: body.paused, reply }).await {
        Some(Ok(blocked)) => Json(serde_json::json!({"blocked": blocked})).into_response(),
        Some(Err(why)) => (StatusCode::CONFLICT, why).into_response(),
        None => (StatusCode::SERVICE_UNAVAILABLE, "Maintenance status is unavailable. Check the dashboard before retrying.").into_response(),
    }
}

fn market_index(symbol: &str) -> Option<usize> {
    MARKETS.iter().position(|m| m.symbol == symbol)
}

/// The market a start, stop or flatten is for.
#[derive(Deserialize)]
struct Market {
    symbol: String,
}

async fn on_market(app: State<AppState>, Json(body): Json<Market>, command: fn(usize) -> Command) -> Response {
    match market_index(&body.symbol) {
        Some(i) => send(app, command(i)).await,
        None => (StatusCode::BAD_REQUEST, "unknown market").into_response(),
    }
}

/// One market's settings.
#[derive(Deserialize)]
struct MarketParams {
    symbol: String,
    params: Option<Params>,
    changes: Option<serde_json::Map<String, serde_json::Value>>,
}

async fn params(app: State<AppState>, Json(body): Json<MarketParams>) -> Response {
    let Some(i) = market_index(&body.symbol) else {
        return (StatusCode::BAD_REQUEST, "unknown market").into_response();
    };
    let command = match (body.params, body.changes) {
        (Some(params), None) => Command::Params(i, params),
        (None, Some(changes)) => Command::PatchParams(i, changes),
        _ => return (StatusCode::BAD_REQUEST, "send params or changes").into_response(),
    };
    send(app, command).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_live_socket_in_the_content_policy() {
        let (_, state) = watch::channel(Arc::new(String::new()));
        let (_, live) = watch::channel(Arc::new(String::new()));
        let (commands, _) = mpsc::channel(1);
        let app = AppState::new(state, StateReads::default(), live, commands, "https://example.invalid".into(), "mm.sqlite".into());
        assert!(app.csp.to_str().unwrap().contains("connect-src 'self' wss://example.invalid;"));
    }

    #[tokio::test]
    async fn serves_every_markets_recent_trades_in_one_list() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::super::db::Db::open(dir.path()).unwrap();
        let now = super::super::now_ms();
        db.event(now - 2_000, serde_json::json!({"kind":"arcus_fill","symbol":"GOOGL","trade_id":"g1",
            "signed_qty":1.0,"price":280.0,"fee":0.0,"role":"MAKER"}));
        db.event(now - 1_000, serde_json::json!({"kind":"arcus_fill","symbol":"TSLA","trade_id":"t1",
            "signed_qty":-1.0,"price":400.0,"fee":0.0,"role":"TAKER"}));
        drop(db);
        let (_, state) = watch::channel(Arc::new(String::new()));
        let (_, live) = watch::channel(Arc::new(String::new()));
        let (commands, _) = mpsc::channel(1);
        let app = AppState::new(state, StateReads::default(), live, commands, "https://example.invalid".into(), dir.path().join(super::super::db::FILE));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(app)).await });

        let body: serde_json::Value = reqwest::get(format!("http://{addr}{BASE}/api/trades")).await.unwrap().json().await.unwrap();
        let rows: Vec<_> = body["trades"].as_array().unwrap().iter()
            .map(|r| (r["symbol"].as_str().unwrap().to_owned(), r["trade_id"].as_str().unwrap().to_owned())).collect();
        assert_eq!(rows, [("TSLA".to_owned(), "t1".to_owned()), ("GOOGL".to_owned(), "g1".to_owned())]);
    }

    #[tokio::test]
    async fn serves_binance_led_pickoff_counts_for_every_market() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::super::db::Db::open(dir.path()).unwrap();
        let now = super::super::now_ms();
        db.event(now - 1_000, serde_json::json!({"kind":"arcus_fill","symbol":"NVDA","trade_id":"n1",
            "signed_qty":-1.0,"price":150.0,"fee":0.0,"role":"MAKER","lead_bps":2.5}));
        drop(db);
        let (_, state) = watch::channel(Arc::new(String::new()));
        let (_, live) = watch::channel(Arc::new(String::new()));
        let (commands, _) = mpsc::channel(1);
        let app = AppState::new(state, StateReads::default(), live, commands, "https://example.invalid".into(), dir.path().join(super::super::db::FILE));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(app)).await });

        let reply = reqwest::get(format!("http://{addr}{BASE}/api/pickoffs")).await.unwrap();
        assert_eq!(reply.status(), 200);
        let body: serde_json::Value = reply.json().await.unwrap();
        assert_eq!(body["markets"]["NVDA"]["today"]["fills"], 1, "{body}");
        assert_eq!(body["markets"].as_object().unwrap().len(), MARKETS.len());
    }

    #[test]
    fn the_page_carries_the_always_on_guard_and_pickoff_fields() {
        let (html, js) = (include_str!("../../web/mm.html"), include_str!("../../web/mm.js"));
        for needle in ["name=\"bn_smooth\"", "name=\"bn_release_ms\"", "name=\"bn_speed_bps\"", "name=\"bn_speed_ms\"", "name=\"calm_pullback_bps\"", "name=\"retreat_cancel\"", "name=\"arcus_rtt_by_action\""] {
            assert!(html.contains(needle), "{needle}");
        }
        for needle in ["\"bn_release_ms\"", "\"bn_speed_bps\"", "\"bn_speed_ms\"", "\"calm_pullback_bps\"", "retreat_cancel", "arcus_rtt_by_action", "bn_smooth", "${API}pickoffs", "tab-chip pickoff"] {
            assert!(js.contains(needle), "{needle}");
        }
        assert!(!html.contains("style="));
    }

    #[test]
    fn the_page_carries_the_reference_gap_filter_and_its_badge() {
        let (html, js) = (include_str!("../../web/mm.html"), include_str!("../../web/mm.js"));
        for needle in ["name=\"ref_gap_filter\"", "name=\"ref_gap_min\"", "name=\"ref_gap_min_off_hours\""] {
            assert!(html.contains(needle), "{needle}");
        }
        for needle in ["\"ref_gap_min\"", "\"ref_gap_min_off_hours\"", "p.ref_gap_filter = form.elements.ref_gap_filter.checked",
            "form.elements.ref_gap_filter.checked = !!p.ref_gap_filter", "function refGapBadge"] {
            assert!(js.contains(needle), "{needle}");
        }
    }

    #[test]
    fn the_page_carries_the_reference_gap_hold_and_shows_it_on_the_badge() {
        let (html, js) = (include_str!("../../web/mm.html"), include_str!("../../web/mm.js"));
        for needle in ["name=\"ref_gap_hold\"", "name=\"ref_gap_hold_min\"", "id=\"funding-gate-badge\"", "id=\"funding-gate\""] {
            assert!(html.contains(needle), "{needle}");
        }
        for needle in ["\"ref_gap_hold_min\"", "p.ref_gap_hold = form.elements.ref_gap_hold.checked",
            "form.elements.ref_gap_hold.checked = !!p.ref_gap_hold", "g.would_hold", "function fundingGateSummary"] {
            assert!(js.contains(needle), "{needle}");
        }
    }

    #[test]
    fn names_a_market_by_its_symbol_only() {
        assert_eq!(market_index("SPY"), Some(1));
        assert_eq!(market_index("NVDA"), Some(0));
        assert_eq!(market_index("spy"), None);
        assert_eq!(market_index("HOOD"), None);
    }

    #[test]
    fn reads_the_history_window_and_defaults_to_an_hour() {
        assert_eq!(window_seconds(Some("7d")), 604_800);
        assert_eq!(window_seconds(Some("24h")), 86_400);
        assert_eq!(window_seconds(Some("nonsense")), 3_600);
        assert_eq!(window_seconds(None), 3_600);
    }

    async fn serve_state(state: watch::Receiver<Arc<String>>, reads: StateReads) -> std::net::SocketAddr {
        let (_, live) = watch::channel(Arc::new(String::new()));
        let (commands, _) = mpsc::channel(1);
        let app = AppState::new(state, reads, live, commands, "https://example.invalid".into(), "mm.sqlite".into());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(app)).await });
        addr
    }

    #[tokio::test]
    async fn a_state_read_gets_a_state_built_after_it_asked() {
        let (engine, state) = watch::channel(Arc::new(String::from(r#"{"built":"before any read"}"#)));
        let reads = StateReads::default();
        let asked = reads.clone();
        // Stands in for the engine loop: it builds only when a reader asked.
        tokio::spawn(async move {
            let mut served = 0;
            loop {
                time::sleep(Duration::from_millis(5)).await;
                if let Some(n) = asked.pending_since(served) {
                    served = n;
                    engine.send_replace(Arc::new(format!(r#"{{"built":"after","asks":{n}}}"#)));
                }
            }
        });
        let addr = serve_state(state, reads).await;
        let get = || async { reqwest::get(format!("http://{addr}{BASE}/api/state")).await.unwrap().json::<serde_json::Value>().await.unwrap() };
        assert_eq!(get().await, serde_json::json!({"built": "after", "asks": 1}));
        assert_eq!(get().await, serde_json::json!({"built": "after", "asks": 2}), "each read gets its own build");
    }

    #[tokio::test]
    async fn a_state_read_serves_the_last_state_when_the_engine_does_not_build() {
        let (_engine, state) = watch::channel(Arc::new(String::from(r#"{"built":"last"}"#)));
        let addr = serve_state(state, StateReads::default()).await;
        let started = std::time::Instant::now();
        let reply = reqwest::get(format!("http://{addr}{BASE}/api/state")).await.unwrap();
        assert_eq!(reply.status(), 200);
        assert_eq!(reply.json::<serde_json::Value>().await.unwrap(), serde_json::json!({"built": "last"}));
        let waited = started.elapsed();
        assert!(waited >= STATE_WAIT && waited < STATE_WAIT + Duration::from_millis(400), "waited {waited:?}");
    }
}
