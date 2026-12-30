use std::ffi::{CStr, CString};
use std::os::raw::c_char;

use super::{dir, tree};

fn to_c_string(s: String) -> *mut c_char {
    CString::new(s).map(|c| c.into_raw()).unwrap_or(std::ptr::null_mut())
}

fn from_c_str<'a>(p: *const c_char) -> Option<std::borrow::Cow<'a, str>> {
    if p.is_null() {
        return None;
    }
    Some(unsafe { CStr::from_ptr(p) }.to_string_lossy())
}


#[no_mangle]
pub extern "C" fn mc_init() {
    super::init();
}

#[no_mangle]
pub extern "C" fn mc_set(key: *const c_char, val: *const c_char) {
    mc_set_ex(key, val, 0);
}

#[no_mangle]
pub extern "C" fn mc_set_ex(key: *const c_char, val: *const c_char, ttl_secs: u64) {
    let (k, v) = match (from_c_str(key), from_c_str(val)) {
        (Some(k), Some(v)) => (k.into_owned(), v.as_bytes().to_vec()),
        _ => return,
    };
    super::set_bytes(&k, v, ttl_secs);
}

#[no_mangle]
pub extern "C" fn mc_get(key: *const c_char) -> *mut c_char {
    let k = match from_c_str(key) {
        Some(k) => k.into_owned(),
        None => return std::ptr::null_mut(),
    };
    match super::get_bytes(&k) {
        Some(v) => match String::from_utf8(v) {
            Ok(s) => to_c_string(s),
            Err(_) => std::ptr::null_mut(),
        },
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn mc_free(ptr: *mut c_char) {
    if !ptr.is_null() {
        unsafe { let _ = CString::from_raw(ptr); }
    }
}

#[no_mangle]
pub extern "C" fn mc_del(key: *const c_char) {
    if let Some(k) = from_c_str(key) {
        super::del_key(&k);
    }
}

#[no_mangle]
pub extern "C" fn mc_clear() {
    super::clear_all();
}

#[no_mangle]
pub extern "C" fn dir_list_json(path: *const c_char) -> *mut c_char {
    match from_c_str(path) {
        Some(p) => to_c_string(dir::dir_list(&p)),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn memcache_set_galleria_dir(dir: *const c_char) {
    if let Some(d) = from_c_str(dir) {
        tree::set_galleria_dir(&d);
    }
}

#[no_mangle]
pub extern "C" fn invalidate_api_tree() {
    tree::invalidate();
}

#[no_mangle]
pub extern "C" fn build_api_tree(folders: *const c_char) -> *mut c_char {
    match from_c_str(folders) {
        Some(f) => to_c_string(tree::build_tree(&f)),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn build_api_tree_from_array(folders: *const *const c_char, count: usize) -> *mut c_char {
    if folders.is_null() || count == 0 {
        return std::ptr::null_mut();
    }
    let mut list: Vec<String> = Vec::with_capacity(count);
    for i in 0..count {
        let p = unsafe { *folders.add(i) };
        if let Some(s) = from_c_str(p) {
            if !s.trim().is_empty() {
                list.push(s.into_owned());
            }
        }
    }
    match tree::build_tree_from_folders(&list) {
        Some(json) => to_c_string(json),
        None => std::ptr::null_mut(),
    }
}
