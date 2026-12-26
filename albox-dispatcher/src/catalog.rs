//! Catalog of trusted app manifests under `/usr/apps` and `/opt/apps`.
use serde::Deserialize;
use spawn_core::{
    check_env, check_path_under, AppId, FileKind, PathError, PathStat, RealStat, APPS_ROOT,
    INSTALLED_APPS_ROOT,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AppManifest {
    pub id: String,
    pub name: String,
    pub icon: String,
    /// The program, a full path inside the app directory, and its arguments.
    pub command: Vec<String>,
    /// The complete environment of the app, set by `albox-spawn`.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug)]
pub enum CatalogError {
    Io(std::io::Error),
}

/// Immutable snapshot of valid manifests, keyed by app id.
#[derive(Debug, Clone, Default, PartialEq)]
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

    /// Scan the production app roots: the image's apps, then the installed ones.
    pub fn system() -> Result<Self, CatalogError> {
        let mut catalog = Self::scan(Path::new(APPS_ROOT))?;
        match Self::scan(Path::new(INSTALLED_APPS_ROOT)) {
            Ok(installed) => catalog.add_installed(installed),
            Err(error) => eprintln!("albox-dispatcher: no installed apps: {error:?}"),
        }
        Ok(catalog)
    }

    /// Add installed apps. An app of the image wins over one with the same id.
    fn add_installed(&mut self, installed: Self) {
        for (id, manifest) in installed.apps {
            self.apps.entry(id).or_insert(manifest);
        }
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
    let program = manifest.command.first().ok_or("command is empty")?;
    let program = Path::new(program);
    if !program.is_absolute() || !program.starts_with(dir) {
        return Err("command must be absolute and inside app directory".into());
    }
    if manifest
        .command
        .iter()
        .any(|arg| arg.chars().any(char::is_control))
    {
        return Err("control character in command".into());
    }
    check_path_under(program, root, stat).map_err(|e| format!("unsafe command: {e:?}"))?;
    if !valid_app_id(&manifest.id) {
        return Err("invalid app id".into());
    }
    check_env(&manifest.env)
}

/// Reverse domain name ids, such as `org.example.player`. Under `com.albox.`
/// only `com.albox.app.<name>`, the apps of the image, is an app.
fn valid_app_id(id: &str) -> bool {
    let label = |label: &str| {
        !label.is_empty()
            && label
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    id.len() <= 64
        && match id.strip_prefix("com.albox.") {
            Some(rest) => rest.strip_prefix("app.").is_some_and(label),
            None => id.contains('.') && id.split('.').all(label),
        }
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
            let app = root.join("com.albox.app.demo");
            fs::create_dir_all(&app).unwrap();
            let manifest = app.join("app.toml");
            let command = app.join("run");
            fs::write(&command, "#!/bin/sh\n").unwrap();
            fs::set_permissions(&command, fs::Permissions::from_mode(0o755)).unwrap();
            fs::write(
                &manifest,
                format!(
                    "id='com.albox.app.demo'\nname='Demo'\nicon='demo.png'\ncommand=['{}']\n",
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
    fn app_id_scheme_scans_every_invalid_case() {
        let mut invalid: Vec<String> = [
            "demo",
            "com.albox.system.demo",
            "com.albox.app.",
            "com.albox.app.Demo",
            "com.albox.app.de_mo",
            "com.albox.app.demo.more",
            "com.albox.demo",
            "org.example.",
            "org..demo",
            "org.example.Demo",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        invalid.push(format!("com.albox.app.{}", "a".repeat(51)));
        for (index, id) in invalid.into_iter().enumerate() {
            let root = std::env::temp_dir()
                .join(format!("dispatcher-id-scan-{}-{index}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            let app = root.join(&id);
            fs::create_dir_all(&app).unwrap();
            let command = app.join("run");
            fs::write(&command, "#!/bin/sh\n").unwrap();
            fs::set_permissions(&command, fs::Permissions::from_mode(0o755)).unwrap();
            let manifest = app.join("app.toml");
            fs::write(
                &manifest,
                format!(
                    "id='{id}'\nname='Demo'\nicon='i'\ncommand=['{}']\n",
                    command.display()
                ),
            )
            .unwrap();
            fs::set_permissions(&manifest, fs::Permissions::from_mode(0o644)).unwrap();
            fs::set_permissions(&app, fs::Permissions::from_mode(0o755)).unwrap();
            fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
            let stat = TestStat::new(&root);
            assert!(
                Catalog::scan_with_stat(&root, &stat)
                    .unwrap()
                    .find(&id)
                    .is_none(),
                "catalog accepted {id}"
            );
            fs::remove_dir_all(root).unwrap();
        }
        let f = Fixture::new();
        assert!(f
            .scan(&TestStat::new(&f.root))
            .find("com.albox.app.demo")
            .is_some());
        fs::remove_dir_all(f.root).unwrap();
        println!("APP_ID_SCHEME PASS");
    }

    #[test]
    fn vendor_ids_are_reverse_domain_names() {
        for id in ["org.example.demo", "io.demo", "org.example.demo-2"] {
            assert!(valid_app_id(id), "{id}");
        }
        assert!(!valid_app_id(&format!("org.{}", "a".repeat(61))));
    }

    #[test]
    fn installed_apps_are_added_but_never_replace_image_apps() {
        let manifest = |id: &str, name: &str| AppManifest {
            id: id.into(),
            name: name.into(),
            icon: "x".into(),
            command: vec!["/x".into()],
            env: BTreeMap::new(),
        };
        let catalog = |apps: &[(&str, &str)]| Catalog {
            apps: apps
                .iter()
                .map(|(id, name)| (id.to_string(), manifest(id, name)))
                .collect(),
        };
        let mut image = catalog(&[("a", "image")]);
        image.add_installed(catalog(&[("a", "installed"), ("b", "installed")]));
        assert_eq!(image.find("a").unwrap().name, "image");
        assert_eq!(image.find("b").unwrap().name, "installed");
    }

    #[test]
    fn command_is_a_list_of_the_program_and_its_arguments() {
        let fixture = Fixture::new();
        let stat = TestStat::new(&fixture.root);
        let run = fixture.command.display();
        let scan = |command: &str| {
            let head = "id='com.albox.app.demo'\nname='Demo'\nicon='i'\n";
            fs::write(&fixture.manifest, format!("{head}command={command}\n")).unwrap();
            let catalog = Catalog::scan_with_stat(&fixture.root, &stat).unwrap();
            catalog
                .find("com.albox.app.demo")
                .map(|app| app.command.clone())
        };
        let command = scan(&format!("['{run}', '--full screen', '']")).unwrap();
        assert_eq!(command[1..], ["--full screen", ""]);
        for refused in [
            format!("'{run}'"),
            "[]".into(),
            "['/bin/sh']".into(),
            format!("['{run}', 1]"),
            format!("['{run}', \"a\\tb\"]"),
        ] {
            assert_eq!(scan(&refused), None, "{refused}");
        }
    }

    #[test]
    fn manifest_env_is_optional_and_checked() {
        let fixture = Fixture::new();
        let stat = TestStat::new(&fixture.root);
        let base = fs::read_to_string(&fixture.manifest).unwrap();
        let scan = |env: &str| {
            fs::write(&fixture.manifest, format!("{base}{env}")).unwrap();
            Catalog::scan_with_stat(&fixture.root, &stat).unwrap()
        };
        assert!(scan("").find("com.albox.app.demo").unwrap().env.is_empty());
        let catalog = scan("[env]\nLD_LIBRARY_PATH='/x/lib'\n");
        let env = &catalog.find("com.albox.app.demo").unwrap().env;
        assert_eq!(env["LD_LIBRARY_PATH"], "/x/lib");
        assert!(scan("[env]\nWAYLAND_SOCKET='4'\n")
            .find("com.albox.app.demo")
            .is_none());
    }

    #[test]
    fn manifest_no_preferences() {
        let fixture = Fixture::new();
        let stat = TestStat::new(&fixture.root);
        fs::write(&fixture.manifest,format!("id='com.albox.app.demo'\nname='Demo'\nicon='demo.png'\ncommand=['{}']\n[preferences]\nread=['x.y']\n",fixture.command.display())).unwrap();
        assert!(fixture.scan(&stat).find("com.albox.app.demo").is_none());
        fs::write(
            &fixture.manifest,
            format!(
                "id='com.albox.app.demo'\nname='Demo'\nicon='demo.png'\ncommand=['{}']\n",
                fixture.command.display()
            ),
        )
        .unwrap();
        assert!(fixture.scan(&stat).find("com.albox.app.demo").is_some());
        println!("MANIFEST_NO_PREFERENCES PASS");
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn rejects_non_app_scheme_even_when_directory_matches() {
        let fixture = Fixture::new();
        let bad = fixture.root.join("demo");
        fs::rename(&fixture.app, &bad).unwrap();
        let command = bad.join("run");
        let manifest = bad.join("app.toml");
        fs::write(
            &manifest,
            format!(
                "id='demo'\nname='Demo'\nicon='i'\ncommand=['{}']\n",
                command.display()
            ),
        )
        .unwrap();
        let stat = TestStat::new(&fixture.root);
        assert!(fixture.scan(&stat).find("demo").is_none());
        println!("APP_ID_CATALOG_REJECT PASS");
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn manifest_only_and_rescan_bad_manifest() {
        let fixture = Fixture::new();
        let stat = TestStat::new(&fixture.root);
        assert!(fixture.scan(&stat).find("com.albox.app.demo").is_some());
        println!("MANIFEST_ONLY PASS");
        fs::write(
            &fixture.manifest,
            "id='wrong'\nname='Demo'\nicon='i'\ncommand=['/bin/sh']\n",
        )
        .unwrap();
        assert!(fixture.scan(&stat).find("com.albox.app.demo").is_none());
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
                fixture.scan(&stat).find("com.albox.app.demo").is_none(),
                "accepted mutation {change:?}"
            );
            fs::remove_dir_all(fixture.root).unwrap();
        }
        println!("CATALOG_UNTRUSTED_MUTATIONS PASS");
    }
}
