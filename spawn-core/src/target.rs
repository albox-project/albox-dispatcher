use std::ffi::CString;

/// The only account apps ever run as. Not configurable, not caller-supplied.
pub const TARGET_USER: &str = "albox";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    pub uid: u32,
    pub gid: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TargetError {
    Missing,
    /// uid 0 or gid 0: refusing to "drop" to root.
    Root,
}

/// Resolve [`TARGET_USER`] through `lookup` (name -> `(uid, gid)`).
pub fn resolve_target(
    lookup: impl FnOnce(&str) -> Option<(u32, u32)>,
) -> Result<Target, TargetError> {
    let (uid, gid) = lookup(TARGET_USER).ok_or(TargetError::Missing)?;
    if uid == 0 || gid == 0 {
        return Err(TargetError::Root);
    }
    Ok(Target { uid, gid })
}

/// `getpwnam_r` lookup for [`resolve_target`].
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
    fn target_is_fixed() {
        let mut asked = String::new();
        let t = resolve_target(|n| {
            asked = n.to_owned();
            Some((1000, 1000))
        });
        assert_eq!(asked, "albox");
        assert_eq!(
            t,
            Ok(Target {
                uid: 1000,
                gid: 1000
            })
        );
        assert_eq!(resolve_target(|_| None), Err(TargetError::Missing));
        assert_eq!(resolve_target(|_| Some((0, 1000))), Err(TargetError::Root));
        assert_eq!(resolve_target(|_| Some((1000, 0))), Err(TargetError::Root));
        assert_eq!(system_user("albox-no-such-user-xyz"), None);
        println!("SPAWN_TARGET_FIXED PASS");
    }
}
