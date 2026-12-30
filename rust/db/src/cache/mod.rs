pub mod dir;
pub mod ffi;
pub mod tree;

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

struct Entry {
    val: Vec<u8>,
    expires_at: u64, 
}

static CACHE: Mutex<Option<HashMap<String, Entry>>> = Mutex::new(None);

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn ensure() -> std::sync::MutexGuard<'static, Option<HashMap<String, Entry>>> {
    let mut g = CACHE.lock().unwrap();
    if g.is_none() {
        *g = Some(HashMap::new());
    }
    g
}

fn is_expired(e: &Entry) -> bool {
    e.expires_at != 0 && now_secs() >= e.expires_at
}

pub fn init() {
    drop(ensure());
}

pub fn set_bytes(key: &str, val: Vec<u8>, ttl_secs: u64) {
    let expires_at = if ttl_secs == 0 { 0 } else { now_secs() + ttl_secs };
    let mut g = ensure();
    if let Some(m) = g.as_mut() {
        m.insert(key.to_string(), Entry { val, expires_at });
    }
}

pub fn get_bytes(key: &str) -> Option<Vec<u8>> {
    let mut g = ensure();
    if let Some(m) = g.as_mut() {
        if let Some(e) = m.get(key) {
            if is_expired(e) {
                m.remove(key);
            } else {
                return Some(e.val.clone());
            }
        }
    }
    None
}

pub fn del_key(key: &str) {
    let mut g = ensure();
    if let Some(m) = g.as_mut() {
        m.remove(key);
    }
}

pub fn clear_all() {
    let mut g = ensure();
    if let Some(m) = g.as_mut() {
        m.clear();
    }
}
