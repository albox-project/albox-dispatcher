/// Longest accepted app id, in bytes.
pub const MAX_ID_LEN: usize = 64;

#[derive(Debug, PartialEq, Eq)]
pub enum RequestError {
    Empty,
    TooLong,
    /// Anything outside `[a-z0-9._-]`, including NUL, spaces and `/`.
    BadByte,
    /// `.` and `..` are charset-legal but name directories.
    Dots,
}

/// A validated app id. The only way to get one is [`AppId::parse`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AppId(String);

impl AppId {
    /// Parse a whole request payload. The payload is the id and nothing else,
    /// so a command, argument or environment smuggled in fails the charset.
    pub fn parse(payload: &[u8]) -> Result<Self, RequestError> {
        if payload.is_empty() {
            return Err(RequestError::Empty);
        }
        if payload.len() > MAX_ID_LEN {
            return Err(RequestError::TooLong);
        }
        let ok = |b: &u8| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-');
        if !payload.iter().all(ok) {
            return Err(RequestError::BadByte);
        }
        if payload.iter().all(|&b| b == b'.') {
            return Err(RequestError::Dots);
        }
        // Charset is ASCII, so this cannot fail.
        let s = String::from_utf8(payload.to_vec()).map_err(|_| RequestError::BadByte)?;
        Ok(AppId(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_plain_ids() {
        for id in ["launcher", "a", "my-app_1.2", &"a".repeat(MAX_ID_LEN)] {
            assert_eq!(AppId::parse(id.as_bytes()).unwrap().as_str(), id);
        }
    }

    #[test]
    fn request_is_id_only() {
        let bad: &[&[u8]] = &[
            b"",
            b"app --flag",
            b"app\0",
            b"app\n",
            b"app env=1",
            b"/usr/bin/sh",
            b"../x",
            b"..",
            b".",
            b"App",
            b"app;ls",
            "é".as_bytes(),
        ];
        for b in bad {
            assert!(AppId::parse(b).is_err(), "accepted {b:?}");
        }
        assert_eq!(
            AppId::parse("a".repeat(MAX_ID_LEN + 1).as_bytes()),
            Err(RequestError::TooLong)
        );
        println!("SPAWN_REQUEST_ID_ONLY PASS");
    }
}
