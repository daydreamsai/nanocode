use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};

use nanocode_tempo::{Address, Call, SigningKey, U256, abi::selector, hex};
use serde::Deserialize;
use serde_json::{Value, json};

use super::accounts::RpcKeyAuthorization;
use super::charge;
use super::keys::{self, Accounts};
use super::session::channel::{self, TIP20_CHANNEL_RESERVE_ADDRESS};
use super::session::wire::ChannelDescriptor;
use super::store::{ChannelStore, StoreFault, StoredChannelEntry};
use super::tempo_id::ESCROW_SIGNATURES;
use super::tx;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    SpentSaveRegresses,
    ReserveSkipsCompare,
    KeysIgnoreCalls,
    BatchSkipsScopes,
}

pub const ESCROW_CALLS: usize = ESCROW_SIGNATURES.len();

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

pub async fn open_channel(
    store: &ChannelStore,
    channel_id: [u8; 32],
    cumulative_amount: u128,
) -> Result<String, StoreFault> {
    let entry = entry(channel_id, cumulative_amount);
    store.set(&entry).await?;
    Ok(entry.key())
}

fn entry(channel_id: [u8; 32], cumulative_amount: u128) -> StoredChannelEntry {
    StoredChannelEntry {
        channel_id,
        cumulative_amount,
        deposit: cumulative_amount,
        descriptor: ChannelDescriptor {
            payer: String::new(),
            payee: String::new(),
            operator: String::new(),
            token: String::new(),
            salt: String::new(),
            authorized_signer: String::new(),
            expiring_nonce_hash: String::new(),
        },
        settlement_route: None,
        escrow: Address::ZERO,
        chain_id: 0,
        opened: true,
        pending_open: None,
        origin: None,
    }
}

pub async fn save_server_spent(
    store: &ChannelStore,
    key: &str,
    channel_id: &[u8; 32],
    spent: u128,
) -> Result<bool, StoreFault> {
    store.set_server_spent(key, channel_id, spent).await
}

pub async fn server_spent(
    store: &ChannelStore,
    key: &str,
    channel_id: &[u8; 32],
) -> Result<Option<u128>, StoreFault> {
    store.server_spent(key, channel_id).await
}

pub async fn cumulative(store: &ChannelStore, key: &str) -> Result<Option<u128>, StoreFault> {
    Ok(store.get(key).await?.map(|entry| entry.cumulative_amount))
}

pub async fn reserve(
    store: &ChannelStore,
    channel_id: [u8; 32],
    base: u128,
    cumulative_amount: u128,
) -> Result<bool, StoreFault> {
    store
        .reserve(&entry(channel_id, cumulative_amount), base)
        .await
}

pub fn tempo_id_keys(
    root: &[u8; 32],
    secret: &[u8; 32],
    omitted: Option<usize>,
    path: &Path,
) -> Result<[bool; 4], String> {
    let chain_id = tx::CHAIN_ID;
    let account = SigningKey::secp256k1(root).map_err(|error| error.to_string())?;
    let key = SigningKey::secp256k1(secret).map_err(|error| error.to_string())?;
    let address = |address: Address| hex::encode_prefixed(address.as_bytes());
    let rule = |signature: &str| json!({ "selector": hex::encode_prefixed(selector(signature)) });
    let escrow: Vec<Value> = ESCROW_SIGNATURES
        .iter()
        .enumerate()
        .filter(|(index, _)| Some(*index) != omitted)
        .map(|(_, signature)| rule(signature))
        .collect();
    let mut authorization = json!({
        "chainId": format!("{chain_id:#x}"),
        "keyId": address(key.address()),
        "keyType": "secp256k1",
        "allowedCalls": [{ "target": address(TIP20_CHANNEL_RESERVE_ADDRESS), "selectorRules": escrow }],
        "signature": { "type": "secp256k1", "r": "0x0", "s": "0x0", "yParity": "0x0" },
    });
    let parsed =
        RpcKeyAuthorization::deserialize(&authorization).map_err(|error| error.to_string())?;
    let hash = keys::rpc_authorization(parsed)
        .map_err(|error| error.to_string())?
        .authorization
        .signature_hash();
    let signature = account
        .sign_prehash(&hash)
        .map_err(|error| error.to_string())?;
    authorization["signature"] = json!({
        "type": "secp256k1",
        "r": hex::encode_prefixed(signature.r),
        "s": hex::encode_prefixed(signature.s),
        "yParity": format!("{:#x}", u8::from(signature.y_parity)),
    });
    let credentials: Value = json!({
        "account": address(account.address()),
        "chain_id": chain_id,
        "key_type": "secp256k1",
        "private_key": hex::encode_prefixed(secret),
        "key_authorization": authorization,
    });
    std::fs::write(path, credentials.to_string()).map_err(|error| error.to_string())?;
    let accounts = Accounts::from_store(path)
        .map_err(|error| error.to_string())?
        .with_chain_id(chain_id);
    let open = Call {
        to: TIP20_CHANNEL_RESERVE_ADDRESS,
        value: U256::ZERO,
        input: channel::open_call(
            account.address(),
            Address::ZERO,
            tx::USDC,
            1,
            [0; 32],
            key.address(),
        )
        .map_err(|error| error.to_string())?,
    };
    let swap = [
        charge::build_approve_call(tx::PATH_USD, 1),
        charge::build_swap_call(tx::PATH_USD, tx::USDC, 1, 1, 0),
        open.clone(),
    ];
    let session = accounts.session_access_key();
    let allows = |calls: &[Call]| {
        session
            .as_ref()
            .is_ok_and(|key| key.allow_calls(calls).is_ok())
    };
    Ok([
        session.is_ok(),
        accounts.proof_access_key().is_ok(),
        allows(std::slice::from_ref(&open)),
        allows(&swap),
    ])
}
