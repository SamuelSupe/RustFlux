use super::*;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + (self.next() as usize % (hi - lo + 1))
    }
    fn bool(&mut self) -> bool {
        (self.next() & 1) == 1
    }
}

async fn spawn_router(app: Router) -> anyhow::Result<(String, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((base, srv))
}

fn raw_http() -> reqwest::Client {
    reqwest::Client::builder().build().unwrap()
}

fn random_valid_stream(rng: &mut Rng) -> String {
    const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-";
    loop {
        let len = rng.range(1, 24);
        let mut s: String = (0..len)
            .map(|_| CHARS[rng.range(0, CHARS.len() - 1)] as char)
            .collect();
        if rng.bool() {
            let ext = [".js", ".css", ".svg", ".wasm", ".json", ".map"][rng.range(0, 5)];
            s.push_str(ext);
        }
        if s != "." && s != ".." && s.len() <= 128 {
            return s;
        }
    }
}

#[tokio::test]
async fn console_serves_dir_assets_gzip_distinct_etags_304_and_spa_fallback() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    std::fs::create_dir_all(dir.path().join("assets"))?;
    let index_html = b"<!doctype html><html><body>RustFlux SPA</body></html>";
    let js_raw = "console.log('rustflux-console-bundle');\n".repeat(40);
    // Precompressed sidecar bytes served verbatim when client sends Accept-Encoding: gzip
    let js_gz = b"\x1f\x8b\x08\x00precompressed-gzip-payload-bytes".to_vec();
    std::fs::write(dir.path().join("index.html"), index_html)?;
    std::fs::write(dir.path().join("assets/app-abc.js"), js_raw.as_bytes())?;
    std::fs::write(dir.path().join("assets/app-abc.js.gz"), &js_gz)?;

    let (base, srv) = spawn_router(router_with_dir(Some(dir.path().to_path_buf()))).await?;
    let http = raw_http();

    // Identity request -> raw ETag, Vary: Accept-Encoding, security headers
    let raw_resp = http
        .get(format!("{base}/console/assets/app-abc.js"))
        .header(header::ACCEPT_ENCODING, "identity")
        .send()
        .await?;
    assert_eq!(raw_resp.status(), StatusCode::OK);
    assert!(raw_resp.headers().get(header::CONTENT_ENCODING).is_none());
    assert_eq!(
        raw_resp.headers().get(header::VARY).unwrap(),
        "Accept-Encoding"
    );
    assert_eq!(
        raw_resp.headers().get(header::X_FRAME_OPTIONS).unwrap(),
        "DENY"
    );
    assert_eq!(
        raw_resp
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .unwrap(),
        "nosniff"
    );
    let etag_raw = raw_resp
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()?
        .to_owned();
    assert_eq!(raw_resp.bytes().await?, js_raw.as_bytes());

    // Gzip request -> distinct strong ETag (RFC 9110 §8.8.3.3)
    let gz_resp = http
        .get(format!("{base}/console/assets/app-abc.js"))
        .header(header::ACCEPT_ENCODING, "br, gzip;q=0.8")
        .send()
        .await?;
    assert_eq!(gz_resp.status(), StatusCode::OK);
    assert_eq!(
        gz_resp.headers().get(header::CONTENT_ENCODING).unwrap(),
        "gzip"
    );
    let etag_gz = gz_resp
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()?
        .to_owned();
    assert_ne!(
        etag_raw, etag_gz,
        "raw and gzip representations must have distinct strong ETags"
    );
    assert_eq!(gz_resp.bytes().await?, js_gz.as_slice());

    // Sending raw ETag with Accept-Encoding: gzip must NOT return 304 (encoding mismatch!)
    let mismatch = http
        .get(format!("{base}/console/assets/app-abc.js"))
        .header(header::ACCEPT_ENCODING, "gzip")
        .header(header::IF_NONE_MATCH, &etag_raw)
        .send()
        .await?;
    assert_eq!(mismatch.status(), StatusCode::OK);

    // Matching gzip ETag returns 304 Not Modified
    let not_mod = http
        .get(format!("{base}/console/assets/app-abc.js"))
        .header(header::ACCEPT_ENCODING, "gzip")
        .header(header::IF_NONE_MATCH, &etag_gz)
        .send()
        .await?;
    assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);

    // Missing static asset still returns 404
    let missing_js = http
        .get(format!("{base}/console/assets/missing.js"))
        .send()
        .await?;
    assert_eq!(missing_js.status(), StatusCode::NOT_FOUND);
    srv.abort();
    Ok(())
}

#[tokio::test]
async fn prop_i1_spa_routes_always_serve_index_for_all_valid_stream_names() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let index_html = b"<!doctype html><html><body>SPA</body></html>";
    std::fs::write(dir.path().join("index.html"), index_html)?;
    let (base, srv) = spawn_router(router_with_dir(Some(dir.path().to_path_buf()))).await?;
    let http = raw_http();

    let mut rng = Rng(0x00C0_FFEE_0001);
    let edge_cases = [
        "frontend.js",
        "styles.css",
        "logo.svg",
        "module.wasm",
        "bundle.js.map",
        "prod.orders-v2",
        "123metrics",
    ];
    for i in 0..120 {
        let name = if i < edge_cases.len() {
            edge_cases[i].to_owned()
        } else {
            random_valid_stream(&mut rng)
        };
        for path in [
            format!("/console/streams/{name}"),
            format!("/console/pipelines/{name}/edit"),
        ] {
            let resp = http.get(format!("{base}{path}")).send().await?;
            assert_eq!(resp.status(), StatusCode::OK, "SPA route failed for {path}");
            assert_eq!(
                resp.headers().get(header::CONTENT_TYPE).unwrap(),
                "text/html; charset=utf-8"
            );
            assert_eq!(resp.bytes().await?, &index_html[..]);
        }
    }
    srv.abort();
    Ok(())
}

#[tokio::test]
async fn prop_i2_path_containment_blocks_all_traversal_and_symlink_escapes() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let outside = tempfile::tempdir()?;
    let secret = b"TOP_SECRET_OUTSIDE_ROOT";
    let secret_path = outside.path().join("secret.txt");
    std::fs::write(&secret_path, secret)?;
    std::fs::write(root.path().join("index.html"), b"<html>ok</html>")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&secret_path, root.path().join("escape.js"))?;

    let (base, srv) = spawn_router(router_with_dir(Some(root.path().to_path_buf()))).await?;
    let http = raw_http();
    let mut rng = Rng(0x00C0_FFEE_0002);

    // Direct symlink escape must be 404 and never leak secret
    #[cfg(unix)]
    {
        let resp = http.get(format!("{base}/console/escape.js")).send().await?;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_ne!(resp.bytes().await?.as_ref(), secret);
    }

    // 200 randomized adversarial relative paths
    let tokens = [
        "..",
        ".",
        "assets",
        "secret.txt",
        "%2e%2e",
        "\\",
        "a\\..\\b",
        "foo\0bar",
    ];
    for _ in 0..200 {
        let parts = rng.range(1, 5);
        let rel = (0..parts)
            .map(|_| tokens[rng.range(0, tokens.len() - 1)])
            .collect::<Vec<_>>()
            .join("/");
        if rel.contains("..") || rel.contains('\\') || rel.contains('\0') {
            assert!(!is_safe_rel_path(&rel), "unsafe path accepted: {rel:?}");
        }
        if !rel.contains('\0') && !rel.contains('\\') {
            let resp = http.get(format!("{base}/console/{rel}")).send().await?;
            assert_ne!(
                resp.bytes().await?.as_ref(),
                secret,
                "secret leaked for {rel}"
            );
        }
    }
    srv.abort();
    Ok(())
}

#[test]
fn prop_i3_accepts_gzip_rfc9110_q_values() {
    let mut rng = Rng(0x00C0_FFEE_0003);
    let check = |val: &str| {
        let mut h = HeaderMap::new();
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_str(val).unwrap());
        accepts_gzip(&h)
    };
    assert!(!check("gzip;q=0"));
    assert!(!check("gzip;q=0.000"));
    assert!(!check("gzip;q=-0.5"));
    assert!(!check("gzip;q=1.5"));
    assert!(!check("gzip;q=NaN"));
    assert!(!check("gzip;q=inf"));
    assert!(!check("gzip;q=abc"));
    assert!(!check("gzip;q="));
    assert!(!check("br, deflate"));
    assert!(check("gzip"));
    assert!(check("GZIP"));
    assert!(check("br, gzip;q=0.5"));
    assert!(check("gzip;q=1.0"));

    for _ in 0..500 {
        let raw_q = rng.range(0, 2000) as i32 - 500;
        let q = raw_q as f32 / 1000.0;
        let hdr = format!("deflate, gzip;q={q:.3}, br");
        let expected = q > 0.0 && q <= 1.0;
        assert_eq!(check(&hdr), expected, "mismatch for header {hdr}");
    }
}

#[test]
fn prop_i4_cors_allowlist_canonical_exact_and_no_wildcard() {
    let mut rng = Rng(0x00C0_FFEE_0004);
    let bad_list = CorsAllowlist::new(vec![
        "*".into(),
        "ftp://example.com".into(),
        "https://user:pass@example.com".into(),
        "https://example.com/path".into(),
        "https://example.com?q=1".into(),
    ]);
    assert!(bad_list.is_empty());

    let cors = CorsAllowlist::new(vec![
        "HTTPS://Console.Example.COM:443/".into(),
        "http://127.0.0.1:5173".into(),
    ]);
    assert_eq!(
        cors.allowed_origin("https://console.example.com").unwrap(),
        "https://console.example.com"
    );
    assert_eq!(
        cors.allowed_origin("HTTPS://CONSOLE.EXAMPLE.COM:443")
            .unwrap(),
        "https://console.example.com"
    );
    assert_eq!(
        cors.allowed_origin("http://127.0.0.1:5173").unwrap(),
        "http://127.0.0.1:5173"
    );

    let spoofs = [
        "https://console.example.com.evil.com",
        "https://evilconsole.example.com",
        "http://console.example.com",
        "https://console.example.com:8443",
        "https://console.example.com/extra",
        "http://127.0.0.1:51730",
        "null",
        "*",
    ];
    for i in 0..500 {
        let candidate = if i < spoofs.len() {
            spoofs[i].to_owned()
        } else {
            let port = rng.range(1000, 9999);
            format!(
                "https://sub{}.console.example.com:{port}",
                rng.range(1, 999)
            )
        };
        assert!(
            cors.allowed_origin(&candidate).is_none(),
            "spoof origin unexpectedly allowed: {candidate}"
        );
    }
}

#[tokio::test]
async fn cors_middleware_preserves_vary_and_exposes_etag_and_retry_after() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("index.html"), b"<html>ok</html>")?;
    let cors = CorsAllowlist::new(vec!["http://localhost:5173".into()]);
    let app = router_with_dir(Some(dir.path().to_path_buf()))
        .layer(axum::middleware::from_fn_with_state(cors, cors_middleware));
    let (base, srv) = spawn_router(app).await?;
    let http = raw_http();

    let resp = http
        .get(format!("{base}/console/"))
        .header(header::ORIGIN, "HTTP://LOCALHOST:5173")
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "http://localhost:5173"
    );
    assert_eq!(
        resp.headers()
            .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .unwrap(),
        "ETag, Retry-After"
    );
    let varies: Vec<&str> = resp
        .headers()
        .get_all(header::VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    assert!(
        varies.iter().any(|v| v.contains("Accept-Encoding")),
        "Vary lost Accept-Encoding: {varies:?}"
    );
    assert!(
        varies.iter().any(|v| v.contains("Origin")),
        "Vary missing Origin: {varies:?}"
    );
    srv.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "benchmark"]
async fn bench_console_dir_asset_serving_uncached_vs_cached() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    std::fs::create_dir_all(dir.path().join("assets"))?;
    let payload = "export const chunk = '0123456789abcdef';\n".repeat(10_000); // ~410 KiB
    let gz = vec![0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02, 0x03, 0x04];
    std::fs::write(dir.path().join("assets/bundle.js"), payload.as_bytes())?;
    std::fs::write(dir.path().join("assets/bundle.js.gz"), &gz)?;

    let iters = 1_000usize;
    let root = dir.path().to_path_buf();

    // Baseline: uncached canonicalize + disk read + FNV-1a hash per request (previous implementation)
    let t_uncached = std::time::Instant::now();
    for _ in 0..iters {
        let canon_root = std::fs::canonicalize(&root)?;
        let canon = std::fs::canonicalize(canon_root.join("assets/bundle.js"))?;
        let raw = std::fs::read(&canon)?;
        let _etag = fnv1a_64(&raw);
        let _gz = std::fs::read(canon_root.join("assets/bundle.js.gz"))?;
    }
    let dt_uncached = t_uncached.elapsed();

    // Optimized: CachedDirAsset direct hit (what try_load_asset calls on every request)
    let state = ConsoleState {
        dir: Some(root),
        cache: Arc::new(RwLock::new(HashMap::new())),
    };
    let mut gz_hdrs = HeaderMap::new();
    gz_hdrs.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
    let warm = try_load_asset(&state, "assets/bundle.js", &gz_hdrs)
        .await
        .unwrap();
    let etag = warm.headers().get(header::ETAG).unwrap().clone();
    let mut inm_hdrs = gz_hdrs.clone();
    inm_hdrs.insert(header::IF_NONE_MATCH, etag);

    let t_cached_200 = std::time::Instant::now();
    for _ in 0..iters {
        let resp = try_load_asset(&state, "assets/bundle.js", &gz_hdrs)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
    let dt_cached_200 = t_cached_200.elapsed();

    let t_cached_304 = std::time::Instant::now();
    for _ in 0..iters {
        let resp = try_load_asset(&state, "assets/bundle.js", &inm_hdrs)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
    }
    let dt_cached_304 = t_cached_304.elapsed();

    eprintln!(
        "BENCH console_dir_asset (410 KiB x {}): uncached={:.2?} ({:.1} us/op), cached_200={:.2?} ({:.1} us/op, {:.1}x), cached_304={:.2?} ({:.1} us/op, {:.1}x)",
        iters,
        dt_uncached,
        dt_uncached.as_secs_f64() * 1e6 / iters as f64,
        dt_cached_200,
        dt_cached_200.as_secs_f64() * 1e6 / iters as f64,
        dt_uncached.as_secs_f64() / dt_cached_200.as_secs_f64(),
        dt_cached_304,
        dt_cached_304.as_secs_f64() * 1e6 / iters as f64,
        dt_uncached.as_secs_f64() / dt_cached_304.as_secs_f64(),
    );
    Ok(())
}
