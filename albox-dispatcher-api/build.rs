use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let path = manifest_dir.join("files/albox-ipc/com.albox.system.dispatcher.interface.toml");
    println!("cargo:rerun-if-changed={}", path.display());
    albox_ipc_codegen::generate(&path).unwrap();
}
