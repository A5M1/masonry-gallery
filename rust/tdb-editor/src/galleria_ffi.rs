use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::path::{Path, PathBuf};

use serde::Deserialize;

const DB_OK: c_int = 0;

extern "C" {
    fn db_open(path: *const c_char) -> *mut c_void;
    fn db_close(db: *mut c_void);
    fn db_sync(db: *mut c_void) -> c_int;
    fn galleria_free(ptr: *mut c_void);

    fn thumbdb_set(db: *mut c_void, key: *const c_char, value: *const c_char) -> c_int;
    fn thumbdb_get(
        db: *mut c_void,
        key: *const c_char,
        buf: *mut c_char,
        buflen: usize,
    ) -> c_int;
    fn thumbdb_delete(db: *mut c_void, key: *const c_char) -> c_int;
    fn thumbdb_iterate(
        db: *mut c_void,
        callback: Option<extern "C" fn(*const c_char, *const c_char, *mut c_void)>,
        context: *mut c_void,
    );
    fn thumbdb_compact(db: *mut c_void) -> c_int;
    fn thumbdb_validate(db: *mut c_void) -> c_int;
    fn thumbdb_verify_records_ex(
        db: *mut c_void,
        total: *mut usize,
        valid: *mut usize,
        missing: *mut usize,
    ) -> c_int;
    fn thumbdb_get_record_detail(db: *mut c_void, key: *const c_char) -> *mut c_char;
}


pub struct Db {
    handle: *mut c_void,
    path: PathBuf,
}


#[derive(Clone, Debug, Deserialize)]
pub struct RecordDetail {
    pub record_seq: u64,
    pub timestamp: u64,
    pub media_type: String,
    pub animated: bool,
    pub thumb_mode: u8,
    pub hash_mode: String,
    pub hash: String,
    pub dir_count: usize,
    #[serde(default)]
    pub dir_indexes: Vec<u32>,
    pub width: u32,
    pub height: u32,
    pub duration: u32,
    pub crc32: u32,
    pub orientation: u8,
    #[serde(default)]
    pub perceptual_hash: String,
    #[serde(default)]
    pub perceptual_hash_valid: bool,
    #[serde(default)]
    pub codec: String,
    pub gps_lat: f64,
    pub gps_lon: f64,
}

impl Db {
    pub fn open(path: &str) -> Result<Self, String> {
        let c_path = CString::new(path.as_bytes()).map_err(|_| "path contains NUL".to_string())?;
        let handle = unsafe { db_open(c_path.as_ptr()) };
        if handle.is_null() {
            return Err(format!("failed to open {path}"));
        }
        Ok(Self {
            handle,
            path: PathBuf::from(path),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, key: &str) -> Option<String> {
        let c_key = CString::new(key.as_bytes()).ok()?;
        for capacity in [4096usize, 65536] {
            let mut buf = vec![0 as c_char; capacity];
            let rc = unsafe {
                thumbdb_get(
                    self.handle,
                    c_key.as_ptr(),
                    buf.as_mut_ptr(),
                    buf.len(),
                )
            };
            if rc == DB_OK {
                return Some(
                    unsafe { CStr::from_ptr(buf.as_ptr()) }
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
        None
    }

    pub fn set(&self, key: &str, value: &str) -> Result<(), String> {
        let c_key = CString::new(key.as_bytes()).map_err(|_| "key contains NUL".to_string())?;
        let c_value =
            CString::new(value.as_bytes()).map_err(|_| "value contains NUL".to_string())?;
        let rc = unsafe { thumbdb_set(self.handle, c_key.as_ptr(), c_value.as_ptr()) };
        if rc == DB_OK {
            Ok(())
        } else {
            Err("the database rejected the value".to_string())
        }
    }

    pub fn delete(&self, key: &str) -> Result<bool, String> {
        let existed = self.get(key).is_some();
        let c_key = CString::new(key.as_bytes()).map_err(|_| "key contains NUL".to_string())?;
        let rc = unsafe { thumbdb_delete(self.handle, c_key.as_ptr()) };
        if rc == DB_OK {
            Ok(existed)
        } else {
            Err("the database rejected the delete".to_string())
        }
    }

    pub fn iterate(&self) -> Vec<(String, String)> {
        extern "C" fn collect(
            key: *const c_char,
            value: *const c_char,
            context: *mut c_void,
        ) {
            if key.is_null() || value.is_null() || context.is_null() {
                return;
            }
            let out = unsafe { &mut *(context as *mut Vec<(String, String)>) };
            let key = unsafe { CStr::from_ptr(key) }
                .to_string_lossy()
                .into_owned();
            let value = unsafe { CStr::from_ptr(value) }
                .to_string_lossy()
                .into_owned();
            out.push((key, value));
        }

        let mut out: Vec<(String, String)> = Vec::new();
        unsafe {
            thumbdb_iterate(
                self.handle,
                Some(collect),
                &mut out as *mut _ as *mut c_void,
            );
        }
        out
    }

    pub fn get_record(&self, key: &str) -> Option<RecordDetail> {
        let c_key = CString::new(key.as_bytes()).ok()?;
        let detail = unsafe { thumbdb_get_record_detail(self.handle, c_key.as_ptr()) };
        if detail.is_null() {
            return None;
        }
        let json = unsafe { CStr::from_ptr(detail) }
            .to_string_lossy()
            .into_owned();
        unsafe { galleria_free(detail as *mut c_void) };
        serde_json::from_str(&json).ok()
    }

    pub fn validate(&self) -> i32 {
        unsafe { thumbdb_validate(self.handle) as i32 }
    }

    pub fn compact(&self) -> Result<(), String> {
        let rc = unsafe { thumbdb_compact(self.handle) };
        if rc == DB_OK {
            Ok(())
        } else {
            Err("compact failed".to_string())
        }
    }

    pub fn sync(&self) -> Result<(), String> {
        let rc = unsafe { db_sync(self.handle) };
        if rc == DB_OK {
            Ok(())
        } else {
            Err("sync failed".to_string())
        }
    }

    pub fn verify_records(&self) -> Result<(usize, usize, usize), String> {
        let mut total = 0usize;
        let mut valid = 0usize;
        let mut missing = 0usize;
        let rc = unsafe {
            thumbdb_verify_records_ex(self.handle, &mut total, &mut valid, &mut missing)
        };
        if rc == DB_OK {
            Ok((total, valid, missing))
        } else {
            Err("verify failed".to_string())
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        unsafe { db_close(self.handle) };
    }
}
