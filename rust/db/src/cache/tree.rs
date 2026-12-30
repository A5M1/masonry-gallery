use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use super::{del_key, get_bytes, set_bytes};

static GALLERIA_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

const TREE_KEY: &str = "api_tree";
const LEGACY_FOLDERS_KEY: &str = "legacy_folders";

pub fn set_galleria_dir(dir: &str) {
    if dir.is_empty() {
        return;
    }
    if let Ok(mut g) = GALLERIA_DIR.lock() {
        *g = Some(PathBuf::from(dir));
    }
}

fn has_nogallery(dir: &Path) -> bool {
    dir.join(".nogallery").exists() || dir.join("nogallery").exists()
}

fn galleria_dir() -> PathBuf {
    if let Ok(g) = GALLERIA_DIR.lock() {
        if let Some(ref d) = *g {
            return d.clone();
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(parent) = exe.parent() {
            return parent.to_path_buf();
        }
    }
    PathBuf::from(".")
}

fn data_dir() -> PathBuf {
    let d = galleria_dir().join("data");
    let _ = fs::create_dir_all(&d);
    d
}

fn disk_cache_path() -> PathBuf {
    data_dir().join("api_tree.json")
}

fn folders_meta_path() -> PathBuf {
    data_dir().join("api_tree.folders")
}

fn append_escaped(out: &mut String, s: &str) {
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            _ => out.push(ch),
        }
    }
}

fn build_node(dir: &Path, root: &Path, depth: i32, budget: &AtomicUsize) -> String {
    let base = dir
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| dir.to_string_lossy().to_string());
    let rel = dir.strip_prefix(root).unwrap_or(dir);
    let rel_str = rel.to_string_lossy().replace('\\', "/");
    let rel_str = if rel_str == "." { String::new() } else { rel_str };

    let children = if depth > 0 && dir.is_dir() && !has_nogallery(dir) {
        let mut names: Vec<String> = Vec::new();
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().to_string();
                if name == "." || name == ".." || name == "thumbs" {
                    continue;
                }
                if !e.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                    continue;
                }
                names.push(name);
            }
        }
        names.sort();
        let mut out = String::new();
        let mut first = true;
        if names.len() > 1 && budget.load(Ordering::Relaxed) > 0 {
            std::thread::scope(|scope| {
                let mut handles: Vec<Option<std::thread::ScopedJoinHandle<'_, String>>> =
                    Vec::with_capacity(names.len());
                for name in &names {
                    let child = dir.join(name);
                    if budget
                        .try_update(Ordering::Relaxed, Ordering::Relaxed, |b| {
                            if b > 0 { Some(b - 1) } else { None }
                        })
                        .is_ok()
                    {
                        let b = budget;
                        handles.push(Some(scope.spawn(move || build_node(&child, root, depth - 1, b))));
                    } else {
                        handles.push(None);
                    }
                }
                for (i, h) in handles.into_iter().enumerate() {
                    if !first {
                        out.push(',');
                    }
                    first = false;
                    match h {
                        Some(h) => out.push_str(&h.join().unwrap_or_default()),
                        None => out.push_str(&build_node(&dir.join(&names[i]), root, depth - 1, budget)),
                    }
                }
            });
        } else {
            for name in &names {
                if !first {
                    out.push(',');
                }
                first = false;
                out.push_str(&build_node(&dir.join(name), root, depth - 1, budget));
            }
        }
        out
    } else {
        String::new()
    };

    let mut out = String::new();
    out.push_str("{\"name\":\"");
    append_escaped(&mut out, &base);
    out.push_str("\",\"path\":\"");
    append_escaped(&mut out, &rel_str);
    out.push_str("\",\"children\":[");
    out.push_str(&children);
    out.push_str("]}");
    out
}

fn build_json(folders: &str) -> String {
    let folder_list: Vec<&str> = folders.lines().filter(|l| !l.trim().is_empty()).collect();
    let budget = AtomicUsize::new(
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .saturating_mul(2),
    );
    let mut out = String::new();
    if folder_list.len() == 1 {
        let p = PathBuf::from(folder_list[0]);
        if !p.exists() || !p.is_dir() || has_nogallery(&p) {
            out.push_str("null");
        } else {
            out.push_str(&build_node(&p, &p, 8, &budget));
        }
    } else {
        out.push_str("{\"name\":\"root\",\"path\":\"\",\"children\":[");
        let mut first = true;
        for f in folder_list {
            let p = PathBuf::from(f);
            if !p.exists() || !p.is_dir() || has_nogallery(&p) {
                continue;
            }
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str(&build_node(&p, &p, 8, &budget));
        }
        out.push_str("]}");
    }
    out
}

fn store(folders: &str, json: &str) {
    set_bytes(TREE_KEY, json.as_bytes().to_vec(), 0);
    let _ = fs::write(disk_cache_path(), json.as_bytes());
    let _ = fs::write(folders_meta_path(), folders.as_bytes());
}

pub fn invalidate() {
    del_key(TREE_KEY);
    del_key(LEGACY_FOLDERS_KEY);
    let _ = fs::remove_file(disk_cache_path());
    let _ = fs::remove_file(folders_meta_path());
}

/// Build (or fetch from cache) the recursive `/api/tree` JSON for the given newline-joined folders.
pub fn build_tree(folders: &str) -> String {
    if let Some(bytes) = get_bytes(TREE_KEY) {
        if let Ok(s) = String::from_utf8(bytes) {
            return s;
        }
    }

    // Disk cache is only trusted when it was built for the same folder set.
    let same_folders = fs::read_to_string(folders_meta_path())
        .map(|m| m == folders)
        .unwrap_or(false);
    if same_folders {
        if let Ok(disk) = fs::read_to_string(disk_cache_path()) {
            if !disk.is_empty() {
                set_bytes(TREE_KEY, disk.as_bytes().to_vec(), 0);
                // Cold start: tree contents may have changed while closed; refresh in background.
                let s2 = folders.to_string();
                std::thread::spawn(move || {
                    let json = build_json(&s2);
                    store(&s2, &json);
                });
                return disk;
            }
        }
    }

    let json = build_json(folders);
    store(folders, &json);
    json
}

pub fn build_tree_from_folders(folders: &[String]) -> Option<String> {
    let joined = folders
        .iter()
        .filter(|s| !s.trim().is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    if joined.is_empty() {
        return None;
    }
    Some(build_tree(&joined))
}
