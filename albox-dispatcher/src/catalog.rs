//! Catalog of trusted app manifests under `/usr/apps`.
use serde::{Deserialize, Serialize};
use spawn_core::{check_path_under, AppId, FileKind, PathError, PathStat, RealStat, APPS_ROOT};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AppManifest {
    pub id: String,
    pub name: String,
    pub icon: String,
    pub command: PathBuf,
    #[serde(default)]
    pub preferences: PreferenceAcl,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PreferenceAcl {
    #[serde(default)]
    pub read: Vec<String>,
    #[serde(default)]
    pub write: Vec<String>,
    #[serde(default)]
    pub subscribe: Vec<String>,
}

#[derive(Debug)]
pub enum CatalogError {
    Io(std::io::Error),
}

/// Immutable snapshot of valid manifests, keyed by app id.
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    apps: BTreeMap<String, AppManifest>,
}

impl Catalog {
    /// Scan a configurable directory (production uses [`Self::system`]).
    /// Invalid individual entries are ignored and logged.
    pub fn scan(root: &Path) -> Result<Self, CatalogError> {
        Self::scan_with_stat(root, &RealStat)
    }

    /// Scan with an injected metadata source, useful for host-independent tests.
    pub fn scan_with_stat(root: &Path, stat: &dyn PathStat) -> Result<Self, CatalogError> {
        let dirs = fs::read_dir(root).map_err(CatalogError::Io)?;
        let mut apps = BTreeMap::new();
        for entry in dirs {
            match entry {
                Ok(entry) => {
                    let Some(id) = entry.file_name().to_str().map(str::to_owned) else {
                        continue;
                    };
                    if AppId::parse(id.as_bytes()).is_err() {
                        continue;
                    }
                    let path = entry.path();
                    let manifest_path = path.join("app.toml");
                    let parsed = check_manifest_path(&manifest_path, root, stat)
                        .map_err(|e| format!("unsafe manifest: {e:?}"))
                        .and_then(|()| {
                            fs::read_to_string(&manifest_path).map_err(|e| e.to_string())
                        })
                        .and_then(|s| toml::from_str::<AppManifest>(&s).map_err(|e| e.to_string()))
                        .and_then(|manifest| {
                            validate_manifest(&id, &path, root, &manifest, stat)?;
                            Ok(manifest)
                        });
                    match parsed {
                        Ok(manifest) => {
                            apps.insert(id, manifest);
                        }
                        Err(error) => eprintln!(
                            "albox-dispatcher: skipping {}: {error}",
                            manifest_path.display()
                        ),
                    }
                }
                Err(error) => eprintln!("albox-dispatcher: skipping unreadable app entry: {error}"),
            }
        }
        Ok(Self { apps })
    }

    /// Scan only the production app root.
    pub fn system() -> Result<Self, CatalogError> {
        Self::scan(Path::new(APPS_ROOT))
    }

    pub fn list(&self) -> impl Iterator<Item = &AppManifest> {
        self.apps.values()
    }

    pub fn find(&self, id: &str) -> Option<&AppManifest> {
        self.apps.get(id)
    }
}

fn check_manifest_path(path: &Path, root: &Path, stat: &dyn PathStat) -> Result<(), PathError> {
    use std::os::unix::ffi::OsStrExt;

    if !path.starts_with(root) || path == root {
        return Err(PathError::NotUnderApps);
    }
    let normal_abs = |candidate: &Path| {
        let bytes = candidate.as_os_str().as_bytes();
        bytes.first() == Some(&b'/')
            && !bytes.contains(&0)
            && bytes[1..]
                .split(|&byte| byte == b'/')
                .all(|segment| !segment.is_empty() && segment != b"." && segment != b"..")
    };
    if !normal_abs(root) || !normal_abs(path) {
        return Err(PathError::NotNormal);
    }

    let last = path.components().count() - 1;
    let mut current = PathBuf::new();
    for (index, component) in path.components().enumerate() {
        current.push(component);
        let metadata = stat
            .lstat(&current)
            .map_err(|_| PathError::Stat(current.clone()))?;
        if metadata.kind == FileKind::Symlink {
            return Err(PathError::Symlink(current));
        }
        if metadata.uid != 0 {
            return Err(PathError::NotRoot(current));
        }
        if metadata.mode & 0o022 != 0 {
            return Err(PathError::Writable(current));
        }
        let expected = if index == last {
            FileKind::File
        } else {
            FileKind::Dir
        };
        if metadata.kind != expected {
            return Err(PathError::WrongKind(current));
        }
        if index == last && metadata.mode & 0o7000 != 0 {
            return Err(PathError::BadMode(current));
        }
    }
    Ok(())
}

fn validate_manifest(
    id: &str,
    dir: &Path,
    root: &Path,
    manifest: &AppManifest,
    stat: &dyn PathStat,
) -> Result<(), String> {
    if manifest.id != id {
        return Err("manifest id does not match directory".into());
    }
    if manifest.name.trim().is_empty() || manifest.icon.trim().is_empty() {
        return Err("name and icon must not be empty".into());
    }
    if !manifest.command.is_absolute() || !manifest.command.starts_with(dir) {
        return Err("command must be absolute and inside app directory".into());
    }
    check_path_under(&manifest.command, root, stat)
        .map_err(|e| format!("unsafe command: {e:?}"))?;
    for key in manifest
        .preferences
        .read
        .iter()
        .chain(&manifest.preferences.write)
        .chain(&manifest.preferences.subscribe)
    {
        if !valid_preference_key(key) {
            return Err(format!("invalid preference key {key:?}"));
        }
    }
    Ok(())
}

fn valid_preference_key(key: &str) -> bool {
    if key.len() > 64 {
        return false;
    }
    let Some((owner, name)) = key.split_once('.') else {
        return false;
    };
    if name.contains('.') {
        return false;
    }
    fn segment(value: &str) -> bool {
        let bytes = value.as_bytes();
        !bytes.is_empty()
            && bytes.len() <= 32
            && bytes[0].is_ascii_lowercase()
            && bytes[1..]
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
    }
    segment(owner) && segment(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use spawn_core::{FileKind, FileMeta};
    use std::collections::HashSet;
    use std::io;
    use std::os::unix::fs::PermissionsExt;

    struct TestStat {
        root: PathBuf,
        non_root: HashSet<PathBuf>,
    }

    impl TestStat {
        fn new(root: &Path) -> Self {
            Self {
                root: root.to_path_buf(),
                non_root: HashSet::new(),
            }
        }
    }

    impl PathStat for TestStat {
        fn lstat(&self, path: &Path) -> io::Result<FileMeta> {
            if path.starts_with(&self.root) {
                let mut meta = RealStat.lstat(path)?;
                meta.uid = if self.non_root.contains(path) {
                    u32::MAX
                } else {
                    0
                };
                Ok(meta)
            } else {
                Ok(FileMeta {
                    kind: FileKind::Dir,
                    uid: 0,
                    mode: 0o755,
                })
            }
        }
    }

    struct Fixture {
        root: PathBuf,
        app: PathBuf,
        manifest: PathBuf,
        command: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "dispatcher-catalog-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = fs::remove_dir_all(&root);
            let app = root.join("demo");
            fs::create_dir_all(&app).unwrap();
            let manifest = app.join("app.toml");
            let command = app.join("run");
            fs::write(&command, "#!/bin/sh\n").unwrap();
            fs::set_permissions(&command, fs::Permissions::from_mode(0o755)).unwrap();
            fs::write(
                &manifest,
                format!(
                    "id='demo'\nname='Demo'\nicon='demo.png'\ncommand='{}'\n",
                    command.display()
                ),
            )
            .unwrap();
            fs::set_permissions(&manifest, fs::Permissions::from_mode(0o644)).unwrap();
            fs::set_permissions(&app, fs::Permissions::from_mode(0o755)).unwrap();
            fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
            Self {
                root,
                app,
                manifest,
                command,
            }
        }
        fn scan(&self, stat: &TestStat) -> Catalog {
            Catalog::scan_with_stat(&self.root, stat).unwrap()
        }
    }

    #[test]
    fn typed_preference_acl_accepts_string_keys_and_rejects_invalid_keys() {
        let fixture = Fixture::new();
        let stat = TestStat::new(&fixture.root);
        fs::write(&fixture.manifest, format!("id='demo'\nname='Demo'\nicon='demo.png'\ncommand='{}'\n[preferences]\nread=['session.launcher_id']\nwrite=['app.volume']\nsubscribe=['app.volume']\n", fixture.command.display())).unwrap();
        assert!(fixture.scan(&stat).find("demo").is_some());
        for invalid_key in [
            "Invalid.key",
            "owner.name.extra",
            "owner.",
            "owner.abcdefghijklmnopqrstuvwxyz1234567",
        ] {
            fs::write(&fixture.manifest, format!("id='demo'\nname='Demo'\nicon='demo.png'\ncommand='{}'\n[preferences]\nread=['{}']\n", fixture.command.display(), invalid_key)).unwrap();
            assert!(
                fixture.scan(&stat).find("demo").is_none(),
                "accepted key {invalid_key}"
            );
        }
        println!("DISPATCHER_PREFERENCE_ACL PASS");
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn manifest_only_and_rescan_bad_manifest() {
        let fixture = Fixture::new();
        let stat = TestStat::new(&fixture.root);
        assert!(fixture.scan(&stat).find("demo").is_some());
        println!("MANIFEST_ONLY PASS");
        fs::write(
            &fixture.manifest,
            "id='wrong'\nname='Demo'\nicon='i'\ncommand='/bin/sh'\n",
        )
        .unwrap();
        assert!(fixture.scan(&stat).find("demo").is_none());
        println!("CATALOG_RESCAN_BAD_MANIFEST PASS");
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn catalog_refuses_untrusted_dir_manifest_and_command() {
        #[derive(Debug)]
        enum Change {
            DirectoryUid,
            DirectoryGroupWrite,
            DirectoryWorldWrite,
            DirectorySymlink,
            ManifestUid,
            ManifestGroupWrite,
            ManifestWorldWrite,
            ManifestSymlink,
            ManifestSpecial,
            CommandUid,
            CommandGroupWrite,
            CommandSymlink,
            CommandNonExecutable,
            CommandSpecial,
        }
        let changes = [
            Change::DirectoryUid,
            Change::DirectoryGroupWrite,
            Change::DirectoryWorldWrite,
            Change::DirectorySymlink,
            Change::ManifestUid,
            Change::ManifestGroupWrite,
            Change::ManifestWorldWrite,
            Change::ManifestSymlink,
            Change::ManifestSpecial,
            Change::CommandUid,
            Change::CommandGroupWrite,
            Change::CommandSymlink,
            Change::CommandNonExecutable,
            Change::CommandSpecial,
        ];
        for change in changes {
            let fixture = Fixture::new();
            let mut stat = TestStat::new(&fixture.root);
            match change {
                Change::DirectoryUid => {
                    stat.non_root.insert(fixture.app.clone());
                }
                Change::DirectoryGroupWrite => {
                    fs::set_permissions(&fixture.app, fs::Permissions::from_mode(0o775)).unwrap()
                }
                Change::DirectoryWorldWrite => {
                    fs::set_permissions(&fixture.app, fs::Permissions::from_mode(0o757)).unwrap()
                }
                Change::DirectorySymlink => {
                    let target = fixture.root.join("target");
                    fs::rename(&fixture.app, &target).unwrap();
                    std::os::unix::fs::symlink(&target, &fixture.app).unwrap();
                }
                Change::ManifestUid => {
                    stat.non_root.insert(fixture.manifest.clone());
                }
                Change::ManifestGroupWrite => {
                    fs::set_permissions(&fixture.manifest, fs::Permissions::from_mode(0o664))
                        .unwrap()
                }
                Change::ManifestWorldWrite => {
                    fs::set_permissions(&fixture.manifest, fs::Permissions::from_mode(0o646))
                        .unwrap()
                }
                Change::ManifestSymlink => {
                    let target = fixture.root.join("manifest-target");
                    fs::rename(&fixture.manifest, &target).unwrap();
                    std::os::unix::fs::symlink(&target, &fixture.manifest).unwrap();
                }
                Change::ManifestSpecial => {
                    fs::set_permissions(&fixture.manifest, fs::Permissions::from_mode(0o4644))
                        .unwrap()
                }
                Change::CommandUid => {
                    stat.non_root.insert(fixture.command.clone());
                }
                Change::CommandGroupWrite => {
                    fs::set_permissions(&fixture.command, fs::Permissions::from_mode(0o775))
                        .unwrap()
                }
                Change::CommandSymlink => {
                    let target = fixture.root.join("command-target");
                    fs::rename(&fixture.command, &target).unwrap();
                    std::os::unix::fs::symlink(&target, &fixture.command).unwrap();
                }
                Change::CommandNonExecutable => {
                    fs::set_permissions(&fixture.command, fs::Permissions::from_mode(0o644))
                        .unwrap()
                }
                Change::CommandSpecial => {
                    fs::set_permissions(&fixture.command, fs::Permissions::from_mode(0o4755))
                        .unwrap()
                }
            }
            assert!(
                fixture.scan(&stat).find("demo").is_none(),
                "accepted mutation {change:?}"
            );
            fs::remove_dir_all(fixture.root).unwrap();
        }
        println!("CATALOG_UNTRUSTED_MUTATIONS PASS");
    }
}
