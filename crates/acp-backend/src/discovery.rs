#![forbid(unsafe_code)]

use std::env;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::preset::AcpPreset;

/// Result of probing `PATH` for a known ACP-compatible CLI binary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredCli {
    pub preset: AcpPreset,
    pub resolved_path: Option<PathBuf>,
    pub available: bool,
}

/// Known ACP CLI candidates ordered with Antigravity (`agy`) first.
fn candidate_presets() -> Vec<AcpPreset> {
    vec![
        AcpPreset::antigravity(),
        AcpPreset {
            key: "claude".to_owned(),
            display_name: "Claude Code".to_owned(),
            command: "claude".to_owned(),
            args: vec!["acp".to_owned()],
        },
        AcpPreset {
            key: "codex".to_owned(),
            display_name: "Codex CLI".to_owned(),
            command: "codex".to_owned(),
            args: vec!["acp".to_owned()],
        },
        AcpPreset {
            key: "goose".to_owned(),
            display_name: "Goose".to_owned(),
            command: "goose".to_owned(),
            args: vec!["acp".to_owned()],
        },
        AcpPreset {
            key: "opencode".to_owned(),
            display_name: "OpenCode".to_owned(),
            command: "opencode".to_owned(),
            args: vec!["acp".to_owned()],
        },
    ]
}

/// Scan the current process `PATH` read-only for known ACP CLIs.
///
/// Never spawns any subprocess and never reads credential files.
#[must_use]
pub fn discover_local_clis() -> Vec<DiscoveredCli> {
    match env::var_os("PATH") {
        Some(path_var) => discover_in_path(&path_var),
        None => candidate_presets()
            .into_iter()
            .map(|preset| DiscoveredCli {
                preset,
                resolved_path: None,
                available: false,
            })
            .collect(),
    }
}

/// Scan an explicit `PATH`-formatted value read-only for known ACP CLIs.
#[must_use]
pub fn discover_in_path(path_var: &OsStr) -> Vec<DiscoveredCli> {
    let dirs: Vec<PathBuf> = env::split_paths(path_var).collect();
    candidate_presets()
        .into_iter()
        .map(|preset| {
            let resolved_path = resolve_command_in_dirs(&preset.command, &dirs);
            let available = resolved_path.is_some();
            DiscoveredCli {
                preset,
                resolved_path,
                available,
            }
        })
        .collect()
}

/// Resolve an explicit command or executable name using the same rules as discovery.
///
/// If `command` contains a path separator, it is probed directly (with Windows
/// `.exe`/`.cmd`/`.bat` fallbacks). Otherwise `PATH` is scanned read-only.
#[must_use]
pub fn resolve_command_path(command: &str) -> Option<PathBuf> {
    if command.trim().is_empty() {
        return None;
    }
    let path = Path::new(command);
    if path.components().count() > 1 {
        return probe_explicit_path(path);
    }
    let path_var = env::var_os("PATH")?;
    let dirs: Vec<PathBuf> = env::split_paths(&path_var).collect();
    resolve_command_in_dirs(command, &dirs)
}

#[cfg(windows)]
fn probe_explicit_path(path: &Path) -> Option<PathBuf> {
    const EXTS: &[&str] = &[".exe", ".cmd", ".bat"];
    if path.is_file() {
        return Some(path.to_path_buf());
    }
    let raw = path.as_os_str();
    for ext in EXTS {
        let mut candidate = raw.to_os_string();
        candidate.push(ext);
        let candidate_path = PathBuf::from(candidate);
        if candidate_path.is_file() {
            return Some(candidate_path);
        }
    }
    None
}

#[cfg(not(windows))]
fn probe_explicit_path(path: &Path) -> Option<PathBuf> {
    if path.is_file() && is_executable_unix(path) {
        Some(path.to_path_buf())
    } else {
        None
    }
}

fn resolve_command_in_dirs(command: &str, dirs: &[PathBuf]) -> Option<PathBuf> {
    for dir in dirs {
        if dir.as_os_str().is_empty() {
            continue;
        }
        if let Some(found) = probe_in_dir(dir, command) {
            return Some(found);
        }
    }
    None
}

#[cfg(windows)]
fn probe_in_dir(dir: &Path, command: &str) -> Option<PathBuf> {
    const EXTS: &[&str] = &[".exe", ".cmd", ".bat"];
    let direct = dir.join(command);
    if direct.is_file() {
        return Some(direct);
    }
    for ext in EXTS {
        let candidate = dir.join(format!("{command}{ext}"));
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

#[cfg(not(windows))]
fn probe_in_dir(dir: &Path, command: &str) -> Option<PathBuf> {
    let candidate = dir.join(command);
    if candidate.is_file() && is_executable_unix(&candidate) {
        Some(candidate)
    } else {
        None
    }
}

#[cfg(unix)]
fn is_executable_unix(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|meta| meta.permissions().mode() & 0o111 != 0)
}

#[cfg(not(any(windows, unix)))]
fn is_executable_unix(path: &Path) -> bool {
    path.is_file()
}
