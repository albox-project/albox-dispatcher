use std::collections::{BTreeMap, BTreeSet};
use std::ffi::CString;

use crate::request::AppId;
use crate::table::MAX_TABLE_BYTES;

/// Lowest UID/GID assigned to apps. Leaves system/static accounts (0..=1502) untouched.
pub const APP_UID_BASE: u32 = 10_000;
/// Highest UID/GID assigned to apps. Leaves `nobody`/`nogroup` (65534..) untouched.
pub const APP_UID_MAX: u32 = 59_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    pub uid: u32,
    pub gid: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TargetError {
    Missing,
    /// uid 0 or gid 0 (or reserved): refusing to "drop" to root/owner/client.
    Root,
    /// No free UID remains or the persisted map would exceed `MAX_TABLE_BYTES`.
    Exhausted,
}

#[derive(Debug, PartialEq, Eq)]
pub enum UidMapError {
    TooLarge,
    Utf8,
    Format,
    BadId,
    OutOfRange,
    DuplicateId,
    DuplicateUid,
}

/// Persisted `app_id -> uid` map (`uid` is also used as `gid`).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct UidMap {
    entries: BTreeMap<String, u32>,
}

impl UidMap {
    pub fn parse(bytes: &[u8]) -> Result<Self, UidMapError> {
        if bytes.len() > MAX_TABLE_BYTES {
            return Err(UidMapError::TooLarge);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| UidMapError::Utf8)?;
        let mut entries = BTreeMap::new();
        let mut used = BTreeSet::new();
        for raw in text.lines() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut parts = line.split('\t');
            let (Some(id_s), Some(uid_s), None) = (parts.next(), parts.next(), parts.next()) else {
                return Err(UidMapError::Format);
            };
            let id = AppId::parse(id_s.as_bytes()).map_err(|_| UidMapError::BadId)?;
            let uid: u32 = uid_s.parse().map_err(|_| UidMapError::Format)?;
            if !(APP_UID_BASE..=APP_UID_MAX).contains(&uid) {
                return Err(UidMapError::OutOfRange);
            }
            if entries.contains_key(id.as_str()) {
                return Err(UidMapError::DuplicateId);
            }
            if !used.insert(uid) {
                return Err(UidMapError::DuplicateUid);
            }
            entries.insert(id.as_str().to_owned(), uid);
        }
        Ok(Self { entries })
    }

    pub fn encode(&self) -> Result<Vec<u8>, TargetError> {
        let mut out = String::new();
        for (id, uid) in &self.entries {
            out.push_str(id);
            out.push('\t');
            out.push_str(&uid.to_string());
            out.push('\n');
            if out.len() > MAX_TABLE_BYTES {
                return Err(TargetError::Exhausted);
            }
        }
        Ok(out.into_bytes())
    }

    pub fn get(&self, id: &AppId) -> Option<Target> {
        self.entries
            .get(id.as_str())
            .map(|&uid| Target { uid, gid: uid })
    }

    /// Return the existing target for `id`, or assign the lowest unused UID in
    /// `APP_UID_BASE..=APP_UID_MAX` not in `reserved`. Returns `(target, changed)`.
    pub fn assign(&mut self, id: &AppId, reserved: &[u32]) -> Result<(Target, bool), TargetError> {
        if let Some(&uid) = self.entries.get(id.as_str()) {
            if uid == 0 || reserved.contains(&uid) {
                return Err(TargetError::Root);
            }
            return Ok((Target { uid, gid: uid }, false));
        }
        let used: BTreeSet<u32> = self.entries.values().copied().collect();
        let uid = (APP_UID_BASE..=APP_UID_MAX)
            .find(|u| !used.contains(u) && !reserved.contains(u))
            .ok_or(TargetError::Exhausted)?;
        self.entries.insert(id.as_str().to_owned(), uid);
        if self.encode().is_err() {
            self.entries.remove(id.as_str());
            return Err(TargetError::Exhausted);
        }
        Ok((Target { uid, gid: uid }, true))
    }
}

/// `getpwnam_r` lookup for system accounts (e.g. `albox-sys`).
pub fn system_user(name: &str) -> Option<(u32, u32)> {
    let name = CString::new(name).ok()?;
    let mut buf = vec![0u8; 4096];
    loop {
        // SAFETY: zeroed passwd is a valid out-parameter for getpwnam_r.
        let mut pw: libc::passwd = unsafe { std::mem::zeroed() };
        let mut res: *mut libc::passwd = std::ptr::null_mut();
        // SAFETY: `name` is NUL-terminated; `pw`, `buf` and `res` outlive the
        // call and `buf.len()` is passed as the buffer size.
        let rc = unsafe {
            libc::getpwnam_r(
                name.as_ptr(),
                &mut pw,
                buf.as_mut_ptr().cast(),
                buf.len(),
                &mut res,
            )
        };
        if rc == libc::ERANGE && buf.len() < 1 << 20 {
            buf.resize(buf.len() * 2, 0);
            continue;
        }
        if rc != 0 || res.is_null() {
            return None;
        }
        return Some((pw.pw_uid, pw.pw_gid));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uid_map_parses_assigns_and_rejects_bad() {
        let mut map = UidMap::parse(b"# comment\n\ncom.example.a\t10000\n").unwrap();
        let a = AppId::parse(b"com.example.a").unwrap();
        let b = AppId::parse(b"com.example.b").unwrap();
        let c = AppId::parse(b"com.example.c").unwrap();
        assert_eq!(
            map.get(&a),
            Some(Target {
                uid: 10000,
                gid: 10000
            })
        );
        assert_eq!(
            map.assign(&a, &[0, 1501]),
            Ok((
                Target {
                    uid: 10000,
                    gid: 10000
                },
                false
            ))
        );
        // Reserved UID is skipped on new assignment.
        assert_eq!(
            map.assign(&b, &[0, 1501, 10001]),
            Ok((
                Target {
                    uid: 10002,
                    gid: 10002
                },
                true
            ))
        );
        // Lowest free gap (10001) is filled when not reserved.
        assert_eq!(
            map.assign(&c, &[0, 1501]),
            Ok((
                Target {
                    uid: 10001,
                    gid: 10001
                },
                true
            ))
        );
        // Existing entry matching reserved fails with Root.
        assert_eq!(map.assign(&a, &[10000]), Err(TargetError::Root));

        let encoded = map.encode().unwrap();
        assert_eq!(UidMap::parse(&encoded).unwrap(), map);

        assert_eq!(
            UidMap::parse(b"a\t9999\n"),
            Err(UidMapError::OutOfRange)
        );
        assert_eq!(
            UidMap::parse(b"a\t60000\n"),
            Err(UidMapError::OutOfRange)
        );
        assert_eq!(
            UidMap::parse(b"a\t10000\na\t10001\n"),
            Err(UidMapError::DuplicateId)
        );
        assert_eq!(
            UidMap::parse(b"a\t10000\nb\t10000\n"),
            Err(UidMapError::DuplicateUid)
        );
        assert_eq!(UidMap::parse(b"a\tnotanumber\n"), Err(UidMapError::Format));
        assert_eq!(system_user("albox-no-such-user-xyz"), None);
    }

    #[test]
    fn uid_map_refuses_exceeding_max_bytes() {
        let mut map = UidMap::default();
        let mut inserted = 0usize;
        for i in 0..2000u32 {
            let raw = format!("a{:062}", i);
            let id = AppId::parse(raw.as_bytes()).unwrap();
            match map.assign(&id, &[0]) {
                Ok((_, true)) => inserted += 1,
                Err(TargetError::Exhausted) => {
                    assert!(inserted > 0);
                    assert_eq!(map.get(&id), None, "rollback must leave map unchanged");
                    assert!(map.encode().unwrap().len() <= MAX_TABLE_BYTES);
                    return;
                }
                other => panic!("unexpected result: {other:?}"),
            }
        }
        panic!("expected UidMap to hit MAX_TABLE_BYTES before 2000 max-length entries");
    }
}
