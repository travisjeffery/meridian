use std::fs;
use std::path::{Path, PathBuf};

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let web_dist = manifest_dir.join("../../web/dist");
    let out_dir = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let embedded_dir = out_dir.join("web-dist");

    println!("cargo:rerun-if-changed=../../web/dist");
    println!("cargo:rerun-if-changed=../../web/dist/index.html");

    if embedded_dir.exists() {
        let _ = fs::remove_dir_all(&embedded_dir);
    }
    fs::create_dir_all(&embedded_dir).expect("create OUT_DIR/web-dist");

    if web_dist.join("index.html").exists() {
        copy_dir_recursive(&web_dist, &embedded_dir).expect("copy web/dist into OUT_DIR/web-dist");
    } else {
        println!(
            "cargo:warning=web/dist not found; embedding minimal placeholder (run `pnpm --dir web build` for full Svelte 5 PWA)"
        );
        fs::write(
            embedded_dir.join("index.html"),
            "<!doctype html><html><head><title>Meridian</title></head><body><h1>Meridian</h1><p>Build the frontend with <code>pnpm --dir web build</code>.</p></body></html>",
        )
        .expect("write placeholder index.html");
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let dst_path = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &dst_path)?;
        } else if ty.is_file() {
            fs::copy(entry.path(), dst_path)?;
        }
    }
    Ok(())
}
