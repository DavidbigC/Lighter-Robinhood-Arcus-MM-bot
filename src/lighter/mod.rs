//! Lighter transaction signing, vendored from `lighter-rh-arb/lighter-execd`
//! (src/lighter/vendored at 842d747), which took it from Bvvvp009/lighter-rust.
//! Only `crypto/` and `create_order.rs` are copied, unchanged apart from the
//! 2024-edition `r#gen` spelling. The arb's daemons sign every live arb order
//! with this code.

#[allow(dead_code)]
pub mod create_order;
#[allow(dead_code, unused_imports)]
pub mod crypto;

use anyhow::{Result, anyhow, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use create_order::{OrderAttributes, build_tx_info, hash_create_order};
use crypto::{Fp5Element, Goldilocks, Point, ScalarField, hash_to_quintic_extension};

/// The L2 signing domain baked into every tx hash: main = 304, rh = 466324.
/// A wrong value reads as a bad signature (code 21120).
pub const RH_CHAIN_ID: u64 = 466_324;

/// The 40-byte public key Lighter registers for an API private key.
pub fn public_key(private_key: &[u8; 40]) -> Result<[u8; 40]> {
    let scalar = ScalarField::from_bytes_le(private_key).map_err(|e| anyhow!(e))?;
    Ok(Point::generator().mul(&scalar).encode().to_bytes_le())
}

pub struct Order {
    pub market_index: i16,
    pub client_order_index: i64,
    pub base_amount: i64,
    pub price: u32,
    pub is_ask: bool,
    pub reduce_only: bool,
}

/// A signed limit IOC createOrder (tx type 14) as the `tx_info` JSON string.
pub fn sign_limit_ioc(
    private_key: &[u8; 40],
    chain_id: u64,
    account_index: i64,
    api_key_index: u8,
    nonce: i64,
    now_ms: i64,
    order: &Order,
) -> Result<String> {
    let tif = (create_order::TIF_IOC, create_order::NIL_ORDER_EXPIRY);
    sign_limit(private_key, chain_id, account_index, api_key_index, nonce, now_ms, tif, order)
}

/// A signed post-only limit createOrder, resting until `order_expiry_ms`
/// unless cancelled. Lighter rejects it if it would cross.
#[allow(clippy::too_many_arguments)]
pub fn sign_post_only(
    private_key: &[u8; 40],
    chain_id: u64,
    account_index: i64,
    api_key_index: u8,
    nonce: i64,
    now_ms: i64,
    order_expiry_ms: i64,
    order: &Order,
) -> Result<String> {
    ensure!(order_expiry_ms > now_ms, "a resting order needs an expiry in the future");
    let tif = (create_order::TIF_POST_ONLY, order_expiry_ms);
    sign_limit(private_key, chain_id, account_index, api_key_index, nonce, now_ms, tif, order)
}

#[allow(clippy::too_many_arguments)]
fn sign_limit(
    private_key: &[u8; 40],
    chain_id: u64,
    account_index: i64,
    api_key_index: u8,
    nonce: i64,
    now_ms: i64,
    (tif, expiry): (u8, i64),
    order: &Order,
) -> Result<String> {
    ensure!(order.base_amount > 0, "order size must be positive");
    ensure!(order.price > 0, "order price must be positive");
    let expired_at = now_ms + 3_600_000;
    let attrs = OrderAttributes::none();
    let (order_type, trigger) = (create_order::ORDER_TYPE_LIMIT, create_order::NIL_TRIGGER_PRICE);
    let hash = hash_create_order(
        chain_id,
        nonce,
        expired_at,
        account_index,
        api_key_index,
        order.market_index,
        order.client_order_index,
        order.base_amount,
        order.price,
        u8::from(order.is_ask),
        order_type,
        tif,
        u8::from(order.reduce_only),
        trigger,
        expiry,
        &attrs,
    );
    let signature = sign(private_key, &hash)?;
    let tx = build_tx_info(
        account_index,
        api_key_index,
        order.market_index,
        order.client_order_index,
        order.base_amount,
        order.price,
        u8::from(order.is_ask),
        order_type,
        tif,
        u8::from(order.reduce_only),
        trigger,
        expiry,
        expired_at,
        nonce,
        &signature,
        &attrs,
    );
    Ok(serde_json::to_string(&tx)?)
}

/// A signed immediate cancel of every resting order on the account
/// (L2CancelAllOrders, tx type 16). Pre-image and field names follow the Go
/// SDK, as lighter-execd's `cancel_all_orders_native` does:
/// `[chain_id, 16, nonce, expired_at, account_index, api_key_index, TimeInForce=0, Time=0]`.
pub fn sign_cancel_all(
    private_key: &[u8; 40],
    chain_id: u64,
    account_index: i64,
    api_key_index: u8,
    nonce: i64,
    now_ms: i64,
) -> Result<String> {
    const TX_TYPE_CANCEL_ALL: u64 = 16;
    const IMMEDIATE: u8 = 0;
    const NIL_TIME: i64 = 0;
    let expired_at = now_ms + 3_600_000;
    let elems = [
        Goldilocks::from_canonical_u64(chain_id),
        Goldilocks::from_canonical_u64(TX_TYPE_CANCEL_ALL),
        Goldilocks::from_i64(nonce),
        Goldilocks::from_i64(expired_at),
        Goldilocks::from_i64(account_index),
        Goldilocks::from_canonical_u64(api_key_index.into()),
        Goldilocks::from_canonical_u64(IMMEDIATE.into()),
        Goldilocks::from_i64(NIL_TIME),
    ];
    let hash = hash_to_quintic_extension(&elems).to_bytes_le();
    let tx = serde_json::json!({
        "AccountIndex": account_index,
        "ApiKeyIndex": api_key_index,
        "TimeInForce": IMMEDIATE,
        "Time": NIL_TIME,
        "ExpiredAt": expired_at,
        "Nonce": nonce,
        "Sig": sign(private_key, &hash)?,
    });
    Ok(serde_json::to_string(&tx)?)
}

/// A signed leverage change for one market in cross margin
/// (L2UpdateLeverage, tx type 20). `initial_margin_fraction` is in
/// hundredths of a percent: 500 is 5%, 20x. Pre-image as lighter-go v1.0.2
/// `update_leverage.go`: `[chain_id, 20, nonce, expired_at, account_index,
/// api_key_index, market_index, initial_margin_fraction, margin_mode]`.
#[allow(clippy::too_many_arguments)]
pub fn sign_update_leverage(
    private_key: &[u8; 40],
    chain_id: u64,
    account_index: i64,
    api_key_index: u8,
    nonce: i64,
    now_ms: i64,
    market_index: i16,
    initial_margin_fraction: u16,
) -> Result<String> {
    const TX_TYPE_UPDATE_LEVERAGE: u64 = 20;
    const CROSS_MARGIN: u8 = 0;
    ensure!(initial_margin_fraction > 0 && initial_margin_fraction <= 10_000, "initial margin fraction out of range");
    let expired_at = now_ms + 3_600_000;
    let elems = [
        Goldilocks::from_canonical_u64(chain_id),
        Goldilocks::from_canonical_u64(TX_TYPE_UPDATE_LEVERAGE),
        Goldilocks::from_i64(nonce),
        Goldilocks::from_i64(expired_at),
        Goldilocks::from_i64(account_index),
        Goldilocks::from_canonical_u64(api_key_index.into()),
        Goldilocks::from_i64(market_index.into()),
        Goldilocks::from_i64(initial_margin_fraction.into()),
        Goldilocks::from_canonical_u64(CROSS_MARGIN.into()),
    ];
    let hash = hash_to_quintic_extension(&elems).to_bytes_le();
    let tx = serde_json::json!({
        "AccountIndex": account_index,
        "ApiKeyIndex": api_key_index,
        "MarketIndex": market_index,
        "InitialMarginFraction": initial_margin_fraction,
        "MarginMode": CROSS_MARGIN,
        "ExpiredAt": expired_at,
        "Nonce": nonce,
        "Sig": sign(private_key, &hash)?,
    });
    Ok(serde_json::to_string(&tx)?)
}

/// The auth-token pre-image hash (lighter-go `ConstructAuthToken`): the
/// message's bytes in 8-byte little-endian Goldilocks chunks, hashed to the
/// quintic extension.
pub fn auth_message_hash(message: &str) -> [u8; 40] {
    let elements: Vec<Goldilocks> = message
        .as_bytes()
        .chunks(8)
        .map(|chunk| {
            let mut buf = [0u8; 8];
            buf[..chunk.len()].copy_from_slice(chunk);
            Goldilocks::from_canonical_u64(u64::from_le_bytes(buf))
        })
        .collect();
    let mut out = [0u8; 40];
    out.copy_from_slice(&hash_to_quintic_extension(&elements).to_bytes_le());
    out
}

/// An auth token for private reads and channels,
/// `"{deadline}:{account}:{api_key}:{hex(signature)}"`. Lighter refuses a
/// deadline more than 8 hours ahead.
pub fn auth_token(private_key: &[u8; 40], account_index: i64, api_key_index: u8, deadline_unix: i64) -> Result<String> {
    let message = format!("{deadline_unix}:{account_index}:{api_key_index}");
    let signature = sign_prepared(private_key, &auth_message_hash(&message), take_nonce())?;
    Ok(format!("{message}:{}", hex::encode(signature)))
}

/// Schnorr over a 40-byte message hash, base64 for `Sig`. The nonce comes
/// from the pool when [`start_nonce_pool`] runs, else it is made here.
fn sign(private_key: &[u8; 40], hash: &[u8]) -> Result<String> {
    Ok(BASE64.encode(sign_prepared(private_key, hash, take_nonce())?))
}

/// A one-time Schnorr nonce `k` with its point `R = k·G` already computed.
/// That scalar multiplication is ~95% of a signature (66 of 69 µs measured)
/// and does not depend on the message, so the pool does it ahead of the
/// order. Not `Clone`: signing takes it by value, so a nonce signs once.
pub struct PreparedNonce {
    k: ScalarField,
    r: Fp5Element,
}

impl PreparedNonce {
    fn from_scalar(k: ScalarField) -> Self {
        Self { k, r: Point::generator().mul(&k).encode() }
    }

    fn sample() -> Self {
        Self::from_scalar(ScalarField::sample_crypto())
    }
}

/// `crypto::sign_hashed_message` with `R` given: e = H(R || m),
/// s = k - e·x, signature = s || e. Same bytes for the same key, message and
/// nonce (a test holds it to that).
fn sign_prepared(private_key: &[u8; 40], hash: &[u8], nonce: PreparedNonce) -> Result<[u8; 80]> {
    ensure!(hash.len() == 40, "message hash must be 40 bytes, not {}", hash.len());
    let x = ScalarField::from_bytes_le(private_key).map_err(|e| anyhow!("private key: {e}"))?;
    let m = Fp5Element::from_bytes_le(hash).map_err(|e| anyhow!("message hash: {e}"))?;
    let mut pre_image = [Goldilocks::zero(); 10];
    pre_image[..5].copy_from_slice(&nonce.r.0);
    pre_image[5..].copy_from_slice(&m.0);
    let e = ScalarField::from_fp5_element(&hash_to_quintic_extension(&pre_image));
    let s = nonce.k.sub(e.mul(&x));
    let mut signature = [0u8; 80];
    signature[..40].copy_from_slice(&s.to_bytes_le());
    signature[40..].copy_from_slice(&e.to_bytes_le());
    Ok(signature)
}

/// Prepared nonces waiting to sign. Each is popped (moved out) exactly once.
static NONCES: std::sync::Mutex<Vec<PreparedNonce>> = std::sync::Mutex::new(Vec::new());
static NONCES_LOW: std::sync::Condvar = std::sync::Condvar::new();
const NONCE_POOL: usize = 32;

fn nonces() -> std::sync::MutexGuard<'static, Vec<PreparedNonce>> {
    NONCES.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A fresh nonce for one signature: from the pool if one is ready, else made
/// now (the pre-pool cost). Wakes the filler either way.
fn take_nonce() -> PreparedNonce {
    let ready = nonces().pop();
    NONCES_LOW.notify_one();
    ready.unwrap_or_else(PreparedNonce::sample)
}

/// Keep [`NONCE_POOL`] prepared nonces ready on a background thread, so an
/// order's signature skips the scalar multiplication. Safe to call more than
/// once; only the first call starts the thread.
pub fn start_nonce_pool() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        let filler = std::thread::Builder::new().name("sign-nonces".into()).spawn(|| loop {
            {
                let mut pool = nonces();
                while pool.len() >= NONCE_POOL {
                    pool = NONCES_LOW.wait(pool).unwrap_or_else(|poisoned| poisoned.into_inner());
                }
            }
            // Made outside the lock: a signer never waits on this.
            let nonce = PreparedNonce::sample();
            nonces().push(nonce);
        });
        if let Err(e) = filler {
            eprintln!("signing nonce pool not started ({e}); signatures make their own nonce");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crypto::{sign_hashed_message, verify_signature};

    fn key() -> [u8; 40] {
        ScalarField::sample_crypto().to_bytes_le()
    }

    #[test]
    fn signed_ioc_verifies_against_the_derived_public_key() {
        let private = key();
        let public = public_key(&private).unwrap();
        let order = Order {
            market_index: 15,
            client_order_index: 7,
            base_amount: 740,
            price: 16_250,
            is_ask: false,
            reduce_only: false,
        };
        let tx = sign_limit_ioc(&private, RH_CHAIN_ID, 1000, 3, 42, 1_794_650_000_000, &order).unwrap();
        let tx: serde_json::Value = serde_json::from_str(&tx).unwrap();
        assert_eq!(tx["TimeInForce"], create_order::TIF_IOC);
        assert_eq!(tx["Type"], create_order::ORDER_TYPE_LIMIT);
        assert_eq!(tx["OrderExpiry"], 0);
        assert_eq!(tx["ExpiredAt"], 1_794_650_000_000_i64 + 3_600_000);
        assert_eq!((tx["MarketIndex"].clone(), tx["Nonce"].clone()), (15.into(), 42.into()));
        let hash = hash_create_order(
            RH_CHAIN_ID, 42, 1_794_653_600_000, 1000, 3, 15, 7, 740, 16_250, 0,
            create_order::ORDER_TYPE_LIMIT, create_order::TIF_IOC, 0,
            create_order::NIL_TRIGGER_PRICE, create_order::NIL_ORDER_EXPIRY,
            &OrderAttributes::none(),
        );
        let signature = BASE64.decode(tx["Sig"].as_str().unwrap()).unwrap();
        assert!(verify_signature(&signature, &hash, &public).unwrap());
    }

    #[test]
    fn a_post_only_order_carries_its_expiry_and_verifies() {
        let private = key();
        let order = Order {
            market_index: 15, client_order_index: 9, base_amount: 700, price: 15_960,
            is_ask: false, reduce_only: false,
        };
        let expiry = 1_794_650_000_000 + 28 * 86_400_000;
        let tx = sign_post_only(&private, RH_CHAIN_ID, 1000, 4, 43, 1_794_650_000_000, expiry, &order).unwrap();
        let tx: serde_json::Value = serde_json::from_str(&tx).unwrap();
        assert_eq!(tx["TimeInForce"], create_order::TIF_POST_ONLY);
        assert_eq!(tx["Type"], create_order::ORDER_TYPE_LIMIT);
        assert_eq!(tx["OrderExpiry"], expiry);
        let hash = hash_create_order(
            RH_CHAIN_ID, 43, 1_794_653_600_000, 1000, 4, 15, 9, 700, 15_960, 0,
            create_order::ORDER_TYPE_LIMIT, create_order::TIF_POST_ONLY, 0,
            create_order::NIL_TRIGGER_PRICE, expiry, &OrderAttributes::none(),
        );
        let signature = BASE64.decode(tx["Sig"].as_str().unwrap()).unwrap();
        assert!(verify_signature(&signature, &hash, &public_key(&private).unwrap()).unwrap());
    }

    #[test]
    fn a_cancel_all_signs_the_go_sdk_pre_image() {
        let private = key();
        let tx = sign_cancel_all(&private, RH_CHAIN_ID, 1000, 4, 44, 1_794_650_000_000).unwrap();
        let tx: serde_json::Value = serde_json::from_str(&tx).unwrap();
        assert_eq!(tx["AccountIndex"], 1000);
        assert_eq!(tx["ApiKeyIndex"], 4);
        assert_eq!((tx["TimeInForce"].clone(), tx["Time"].clone()), (0.into(), 0.into()));
        assert_eq!(tx["ExpiredAt"], 1_794_653_600_000_i64);
        assert_eq!(tx["Nonce"], 44);
        let elems = [RH_CHAIN_ID as i64, 16, 44, 1_794_653_600_000, 1000, 4, 0, 0].map(Goldilocks::from_i64);
        let hash = hash_to_quintic_extension(&elems).to_bytes_le();
        let signature = BASE64.decode(tx["Sig"].as_str().unwrap()).unwrap();
        assert!(verify_signature(&signature, &hash, &public_key(&private).unwrap()).unwrap());
    }

    #[test]
    fn a_leverage_update_signs_the_go_sdk_pre_image() {
        let private = key();
        // NVDA at 5% initial margin (20x), cross margin.
        let tx = sign_update_leverage(&private, RH_CHAIN_ID, 1000, 4, 45, 1_794_650_000_000, 15, 500).unwrap();
        let tx: serde_json::Value = serde_json::from_str(&tx).unwrap();
        assert_eq!((tx["AccountIndex"].clone(), tx["ApiKeyIndex"].clone()), (1000.into(), 4.into()));
        assert_eq!((tx["MarketIndex"].clone(), tx["InitialMarginFraction"].clone()), (15.into(), 500.into()));
        assert_eq!(tx["MarginMode"], 0);
        assert_eq!((tx["ExpiredAt"].clone(), tx["Nonce"].clone()), (1_794_653_600_000_i64.into(), 45.into()));
        let elems = [RH_CHAIN_ID as i64, 20, 45, 1_794_653_600_000, 1000, 4, 15, 500, 0].map(Goldilocks::from_i64);
        let hash = hash_to_quintic_extension(&elems).to_bytes_le();
        let signature = BASE64.decode(tx["Sig"].as_str().unwrap()).unwrap();
        assert!(verify_signature(&signature, &hash, &public_key(&private).unwrap()).unwrap());
    }

    #[test]
    fn a_different_key_does_not_verify() {
        let order = Order {
            market_index: 15, client_order_index: 1, base_amount: 1, price: 1,
            is_ask: true, reduce_only: false,
        };
        let tx = sign_limit_ioc(&key(), RH_CHAIN_ID, 1000, 3, 1, 0, &order).unwrap();
        let tx: serde_json::Value = serde_json::from_str(&tx).unwrap();
        let hash = hash_create_order(
            RH_CHAIN_ID, 1, 3_600_000, 1000, 3, 15, 1, 1, 1, 1,
            create_order::ORDER_TYPE_LIMIT, create_order::TIF_IOC, 0, 0, 0,
            &OrderAttributes::none(),
        );
        let signature = BASE64.decode(tx["Sig"].as_str().unwrap()).unwrap();
        assert!(!verify_signature(&signature, &hash, &public_key(&key()).unwrap()).unwrap());
    }

    #[test]
    fn a_prepared_nonce_signs_exactly_what_the_inline_signer_does() {
        for i in 0..20 {
            let private = key();
            let hash = hash_to_quintic_extension(&[Goldilocks::from_i64(1_000 + i); 7]).to_bytes_le();
            let k = ScalarField::sample_crypto();
            let inline = sign_hashed_message(&private, &hash, &k.to_bytes_le()).unwrap();
            let prepared = sign_prepared(&private, &hash, PreparedNonce::from_scalar(k)).unwrap();
            assert_eq!(prepared.to_vec(), inline, "same key, message and nonce: same bytes");
            assert!(verify_signature(&prepared, &hash, &public_key(&private).unwrap()).unwrap());
        }
    }

    #[test]
    fn pooled_signatures_verify_and_never_reuse_a_nonce() {
        start_nonce_pool();
        let private = key();
        let public = public_key(&private).unwrap();
        let hash = hash_to_quintic_extension(&[Goldilocks::from_i64(7); 3]).to_bytes_le();
        let mut challenges = std::collections::HashSet::new();
        for _ in 0..200 {
            let sig = BASE64.decode(sign(&private, &hash).unwrap()).unwrap();
            assert!(verify_signature(&sig, &hash, &public).unwrap());
            // e = H(R || m): with one message, a repeated e means a repeated nonce.
            assert!(challenges.insert(sig[40..].to_vec()), "a nonce was used twice");
        }
    }

    #[test]
    fn a_short_message_hash_is_refused_not_signed() {
        assert!(sign_prepared(&key(), &[1u8; 39], PreparedNonce::sample()).is_err());
    }


    #[test]
    fn the_auth_hash_matches_reference_vectors() {
        // Golden hash vectors verified against Lighter account-read auth tokens.
        for (message, want) in [
            ("1:2:3", "1db579daa166101deb1e0b0c2c51cfb26c6638b7b6c1e207fad837363c7f385de28abd02703f7194"),
        ] {
            assert_eq!(hex::encode(auth_message_hash(message)), want, "{message}");
        }
    }

    #[test]
    fn an_auth_token_names_its_scope_and_verifies() {
        let private = key();
        let token = auth_token(&private, 1000, 4, 1_796_730_000).unwrap();
        let (message, signature) = token.rsplit_once(':').unwrap();
        assert_eq!(message, "1796730000:1000:4");
        let signature = hex::decode(signature).unwrap();
        assert_eq!(signature.len(), 80);
        assert!(verify_signature(&signature, &auth_message_hash(message), &public_key(&private).unwrap()).unwrap());
    }
}

