use std::{
    env, fs,
    io::Write,
    path::{Path, PathBuf},
};

fn main() {
    let dist = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap()).join("console/dist");
    // Cargo treats a missing watched path as dirty on every build. Watch the
    // parent until the first console build, then only track its output.
    if dist.is_dir() {
        println!("cargo:rerun-if-changed=console/dist");
    } else {
        println!("cargo:rerun-if-changed=console");
    }

    let mut entries = Vec::new();
    if dist.join("index.html").is_file() {
        collect(&dist, &dist, &mut entries);
        entries.sort_by(|a, b| a.0.cmp(&b.0));
    }

    let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join("console_assets.rs");
    let mut f = fs::File::create(out).unwrap();
    writeln!(
        f,
        "pub struct EmbeddedAsset {{ pub path: &'static str, pub mime: &'static str, pub etag_raw: &'static str, pub etag_gzip: &'static str, pub raw: &'static [u8], pub gzip: Option<&'static [u8]> }}\npub const ASSETS: &[EmbeddedAsset] = &["
    )
    .unwrap();

    for (rel, abs) in entries {
        println!("cargo:rerun-if-changed={}", abs.display());
        let hash = fnv1a_64(&fs::read(&abs).unwrap());
        let (etag_raw, etag_gzip) = (format!("\"{hash:016x}\""), format!("\"{hash:016x}-gz\""));
        let abs_str = abs.to_str().unwrap();
        let gz = PathBuf::from(format!("{abs_str}.gz"));
        let gz_expr = if gz.is_file() {
            println!("cargo:rerun-if-changed={}", gz.display());
            format!("Some(include_bytes!({:?}))", gz.to_str().unwrap())
        } else {
            "None".into()
        };
        writeln!(
            f,
            "    EmbeddedAsset {{ path: {rel:?}, mime: {:?}, etag_raw: {etag_raw:?}, etag_gzip: {etag_gzip:?}, raw: include_bytes!({abs_str:?}), gzip: {gz_expr} }},",
            mime(&rel)
        )
        .unwrap();
    }
    writeln!(f, "];").unwrap();
}

fn collect(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            println!("cargo:rerun-if-changed={}", p.display());
            collect(root, &p, out);
        } else if p.is_file()
            && p.extension().and_then(|e| e.to_str()) != Some("gz")
            && let Ok(rel) = p.strip_prefix(root)
        {
            let norm = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push((norm, p));
        }
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    })
}

fn mime(path: &str) -> &'static str {
    match path
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "application/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json" | "map") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        Some("woff") => "font/woff",
        Some("ttf") => "font/ttf",
        Some("wasm") => "application/wasm",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
