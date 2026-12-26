use std::collections::BTreeMap;

use serde::Deserialize;

use crate::plan::WAYLAND_FD;

/// The part of an app's `app.toml` that `albox-spawn` needs. The catalog checks
/// the rest.
#[derive(Deserialize)]
struct Manifest {
    #[serde(default)]
    env: BTreeMap<String, String>,
}

/// The `[env]` table of an `app.toml`, empty when there is none.
pub fn manifest_env(manifest: &[u8]) -> Result<BTreeMap<String, String>, String> {
    let text = std::str::from_utf8(manifest).map_err(|e| e.to_string())?;
    let env = toml::from_str::<Manifest>(text)
        .map_err(|e| e.to_string())?
        .env;
    check_env(&env)?;
    Ok(env)
}

/// Refuse a name that is not a plain identifier, a control character in a value,
/// and a `WAYLAND_SOCKET` that is not the fd the helper puts the socket on.
pub fn check_env(env: &BTreeMap<String, String>) -> Result<(), String> {
    for (name, value) in env {
        let plain = name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && name.bytes().next().is_some_and(|b| !b.is_ascii_digit());
        if !plain {
            return Err(format!("invalid env name {name:?}"));
        }
        if name == "WAYLAND_SOCKET" && *value != WAYLAND_FD.to_string() {
            return Err(format!("WAYLAND_SOCKET must be \"{WAYLAND_FD}\""));
        }
        if value.chars().any(char::is_control) {
            return Err(format!("control character in env {name}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_only_the_env_table() {
        let env =
            manifest_env(b"id='a'\nname='A'\n[env]\nWAYLAND_SOCKET='3'\nB_2='x=y $C'\n").unwrap();
        assert_eq!(env["WAYLAND_SOCKET"], "3");
        assert_eq!(env["B_2"], "x=y $C", "values are literal");
        assert_eq!(env.len(), 2);
        assert!(manifest_env(b"id='a'\n").unwrap().is_empty());
    }

    #[test]
    fn refuses_bad_entries() {
        for manifest in [
            "[env]\nWAYLAND_SOCKET='4'\n",
            "[env]\n''='x'\n",
            "[env]\n'A=B'='x'\n",
            "[env]\n1A='x'\n",
            "[env]\nA=1\n",
            "[env]\nA=\"x\\u0000\"\n",
            "[env]\nA=\"x\\n\"\n",
            "env='A=1'\n",
            "not toml",
        ] {
            assert!(manifest_env(manifest.as_bytes()).is_err(), "{manifest}");
        }
        assert!(manifest_env(b"\xff").is_err());
    }
}
