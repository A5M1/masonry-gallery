use std::fs;

use super::{get_bytes, set_bytes};

pub fn dir_list(path: &str) -> String {
    let key = format!("dir:{}", path);
    if let Some(bytes) = get_bytes(&key) {
        if let Ok(s) = String::from_utf8(bytes) {
            return s;
        }
    }

    let mut out = String::from("[");
    if let Ok(entries) = fs::read_dir(path) {
        let mut first = true;
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            let is_dir = e.file_type().map(|t| t.is_dir()).unwrap_or(false);
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str(&format!(
                "{{\"name\":\"{}\",\"dir\":{}}}",
                name.replace('"', "\\\""),
                is_dir
            ));
        }
    }
    out.push(']');

    set_bytes(&key, out.as_bytes().to_vec(), 0);
    out
}
