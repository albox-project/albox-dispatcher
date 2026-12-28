//! The identity manifest that the image installs for the broker.

#[test]
fn identity_manifest_names_the_installed_daemon() {
    let stem = "com.albox.system.dispatcher";
    let text = include_str!("../../files/albox-ipc/com.albox.system.dispatcher.toml");
    let identity: toml::Table = toml::from_str(text).unwrap();

    let mut keys: Vec<&str> = identity.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["exe", "id", "uid"]);
    assert_eq!(identity["id"].as_str(), Some(stem));
    assert_eq!(identity["uid"].as_integer(), Some(1501));
    assert_eq!(identity["exe"].as_str(), Some("/usr/bin/albox-dispatcher"));
}
