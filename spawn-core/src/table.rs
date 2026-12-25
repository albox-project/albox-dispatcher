use crate::path::is_normal_abs;
use crate::request::{AppId, RequestError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Apps that are part of the image live below this directory.
pub const APPS_ROOT: &str = "/usr/apps";
/// Apps added by albox-install live below this directory.
pub const INSTALLED_APPS_ROOT: &str = "/opt/apps";
/// Refuse absurd tables before parsing.
pub const MAX_TABLE_BYTES: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum TableError {
    TooLarge,
    NotUtf8,
    /// 1-based line number.
    Line(usize, LineError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum LineError {
    MissingPath,
    BadId(RequestError),
    DuplicateId,
    /// Not absolute, not under the table's root, or contains `.`/`..`/empty parts.
    BadPath,
    /// Argument holds a control character (NUL, newline, ...).
    BadArg,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Entry {
    pub id: AppId,
    /// The apps directory of the table this entry comes from.
    pub root: &'static str,
    pub path: PathBuf,
    pub args: Vec<String>,
}

/// Parsed `/etc/albox-dispatch/spawn.table`, or the table that albox-install
/// writes for the apps in [`INSTALLED_APPS_ROOT`].
///
/// Entries name executable binaries only, not scripts: execveat uses an
/// `O_CLOEXEC` file descriptor, so a script's interpreter handoff fails with ENOENT.
///
/// Line format, fields separated by single TABs:
/// `id TAB /usr/apps/<...> [TAB arg]...`
/// Blank lines and lines starting with `#` are ignored. No quoting, no escapes.
#[derive(Debug, Default)]
pub struct Table {
    entries: HashMap<String, Entry>,
}

impl Table {
    /// Parse the image's table: every app is below [`APPS_ROOT`].
    pub fn parse(bytes: &[u8]) -> Result<Table, TableError> {
        Self::parse_under(bytes, APPS_ROOT)
    }

    /// Parse a table whose apps are all below `root`.
    pub fn parse_under(bytes: &[u8], root: &'static str) -> Result<Table, TableError> {
        if bytes.len() > MAX_TABLE_BYTES {
            return Err(TableError::TooLarge);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| TableError::NotUtf8)?;
        let mut entries = HashMap::new();
        for (i, line) in text.split('\n').enumerate() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let entry = parse_line(line, root).map_err(|e| TableError::Line(i + 1, e))?;
            if entries
                .insert(entry.id.as_str().to_owned(), entry)
                .is_some()
            {
                return Err(TableError::Line(i + 1, LineError::DuplicateId));
            }
        }
        Ok(Table { entries })
    }

    pub fn get(&self, id: &AppId) -> Option<&Entry> {
        self.entries.get(id.as_str())
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

fn parse_line(line: &str, root: &'static str) -> Result<Entry, LineError> {
    let mut f = line.split('\t');
    let id = AppId::parse(f.next().unwrap_or("").as_bytes()).map_err(LineError::BadId)?;
    let path = f.next().ok_or(LineError::MissingPath)?;
    if path.chars().any(char::is_control) {
        return Err(LineError::BadPath);
    }
    let path = lexical_apps_path(path, root).ok_or(LineError::BadPath)?;
    let mut args = Vec::new();
    for a in f {
        if a.chars().any(char::is_control) {
            return Err(LineError::BadArg);
        }
        args.push(a.to_owned());
    }
    Ok(Entry {
        id,
        root,
        path,
        args,
    })
}

/// Normal absolute path strictly below `root`.
fn lexical_apps_path(s: &str, root: &str) -> Option<PathBuf> {
    let p = Path::new(s);
    (is_normal_abs(p) && p.starts_with(root) && p != Path::new(root)).then(|| p.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(s: &str) -> AppId {
        AppId::parse(s.as_bytes()).unwrap()
    }

    #[test]
    fn parses_entries() {
        let t = Table::parse(
            b"# c\n\nlauncher\t/usr/apps/launcher/bin/run\nfx\t/usr/apps/fx/f\t--a\tb c\n",
        )
        .unwrap();
        assert_eq!(t.len(), 2);
        let e = t.get(&id("fx")).unwrap();
        assert_eq!(e.path, Path::new("/usr/apps/fx/f"));
        assert_eq!(e.args, ["--a", "b c"]);
    }

    #[test]
    fn a_table_accepts_only_its_own_root() {
        let image: &[u8] = b"a\t/usr/apps/a/run\n";
        let installed: &[u8] = b"a\t/opt/apps/a/run\n";
        assert!(Table::parse(installed).is_err());
        assert!(Table::parse_under(image, INSTALLED_APPS_ROOT).is_err());
        let t = Table::parse_under(installed, INSTALLED_APPS_ROOT).unwrap();
        assert_eq!(t.get(&id("a")).unwrap().root, INSTALLED_APPS_ROOT);
    }

    #[test]
    fn unknown_id_not_found() {
        let t = Table::parse(b"a\t/usr/apps/a/run\n").unwrap();
        assert!(t.get(&id("b")).is_none());
        assert!(Table::parse(b"").unwrap().get(&id("a")).is_none());
        println!("SPAWN_UNKNOWN_ID PASS");
    }

    #[test]
    fn rejects_bad_lines() {
        let cases: &[&[u8]] = &[
            b"a\n",
            b"A\t/usr/apps/a\n",
            b"a\tusr/apps/a/x\n",
            b"a\t/usr/bin/sh\n",
            b"a\t/usr/apps\n",
            b"a\t/usr/apps/\n",
            b"a\t/usr/apps/../bin/sh\n",
            b"a\t/usr/apps/./a\n",
            b"a\t/usr/apps//a\n",
            b"a\t/usr/appsx/a\n",
            b"a\t/usr/apps/a\targ\x01\n",
            b"a\t/usr/apps/a\r\n",
            b"a\t/usr/apps/a\nb\t/usr/apps/b\na\t/usr/apps/c\n",
            b"\xff\n",
        ];
        for c in cases {
            assert!(
                Table::parse(c).is_err(),
                "accepted {:?}",
                String::from_utf8_lossy(c)
            );
        }
        assert_eq!(
            Table::parse(&vec![b'#'; MAX_TABLE_BYTES + 1]).unwrap_err(),
            TableError::TooLarge
        );
    }
}
