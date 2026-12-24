//! MusicBrainz downloader module tests.

use super::*;
use std::io::{Read, Write};
use tempfile::TempDir;

#[tokio::test]
async fn test_download_latest_already_current() {
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;

    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    // Create existing version directory with all entity files
    let version_dir = dir.path().join("20260325-001001");
    std::fs::create_dir(&version_dir).unwrap();
    std::fs::write(version_dir.join("artist.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("label.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("release-group.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("release.jsonl"), b"data").unwrap();

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await.unwrap();

    assert!(matches!(result, MbDownloadResult::AlreadyCurrent(v) if v == "20260325-001001"));
}

#[tokio::test]
async fn test_download_latest_new_version() {
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    // Build a tiny tar.xz for each entity
    let mut tar_bodies: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    let mut sha256_lines = String::new();

    for entity in &["artist", "label", "release-group", "release"] {
        let content = format!("{{\"id\":\"test-{}\"}}\n", entity);
        let mut tar_data = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_data);
            let bytes = content.as_bytes();
            let mut header = tar::Header::new_gnu();
            header.set_path(format!("{}/mbdump/{}", entity, entity)).unwrap();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, bytes).unwrap();
            builder.finish().unwrap();
        }
        let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
        encoder.write_all(&tar_data).unwrap();
        let compressed = encoder.finish().unwrap();

        let hash = hex::encode(sha2::Sha256::digest(&compressed));
        sha256_lines.push_str(&format!("{} *{}.tar.xz\n", hash, entity));
        tar_bodies.insert(entity.to_string(), compressed);
    }

    let _sha_mock = server.mock("GET", "/20260325-001001/SHA256SUMS").with_status(200).with_body(&sha256_lines).create_async().await;

    let _artist_mock = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("artist").unwrap().clone())
        .create_async()
        .await;
    let _label_mock = server
        .mock("GET", "/20260325-001001/label.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("label").unwrap().clone())
        .create_async()
        .await;
    let _release_group_mock = server
        .mock("GET", "/20260325-001001/release-group.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("release-group").unwrap().clone())
        .create_async()
        .await;
    let _release_mock = server
        .mock("GET", "/20260325-001001/release.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("release").unwrap().clone())
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await.unwrap();

    assert!(matches!(&result, MbDownloadResult::Downloaded(v, _) if v == "20260325-001001"));

    let version_dir = dir.path().join("20260325-001001");
    assert!(version_dir.join("artist.jsonl.xz").exists());
    assert!(version_dir.join("label.jsonl.xz").exists());
    assert!(version_dir.join("release-group.jsonl.xz").exists());
    assert!(version_dir.join("release.jsonl.xz").exists());

    // Verify temp files and source tarballs are cleaned up after extraction
    assert!(!version_dir.join("artist.tar.xz.tmp").exists());
    assert!(!version_dir.join("artist.tar.xz").exists());
    assert!(!version_dir.join("label.tar.xz").exists());
    assert!(!version_dir.join("release-group.tar.xz").exists());
    assert!(!version_dir.join("release.tar.xz").exists());

    // Verify content via decompression round-trip
    let file = std::fs::File::open(version_dir.join("artist.jsonl.xz")).unwrap();
    let mut decoder = xz2::read::XzDecoder::new(file);
    let mut artist_content = String::new();
    decoder.read_to_string(&mut artist_content).unwrap();
    assert!(artist_content.contains("test-artist"));

    // Every file written is reported with the SHA-256 and size of the bytes now on disk: the
    // checksum later runs verify the local file against.
    let fetched = result.fetched();
    let mut names: Vec<&str> = fetched.iter().map(|f| f.file_name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["artist.jsonl.xz", "label.jsonl.xz", "release-group.jsonl.xz", "release.jsonl.xz"]);
    for file in fetched {
        let on_disk = std::fs::read(version_dir.join(&file.file_name)).unwrap();
        assert_eq!(file.sha256, hex::encode(Sha256::digest(&on_disk)), "{}", file.file_name);
        assert_eq!(file.bytes, on_disk.len() as u64, "{}", file.file_name);
        let (sha256, bytes) = sha256_file(&version_dir.join(&file.file_name), &CancellationToken::new()).unwrap();
        assert_eq!((sha256.as_str(), bytes), (file.sha256.as_str(), file.bytes), "{}", file.file_name);
    }
}

#[tokio::test]
async fn test_download_latest_sha256_mismatch() {
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    let _sha_mock = server
        .mock("GET", "/20260325-001001/SHA256SUMS")
        .with_status(200)
        .with_body("0000000000000000000000000000000000000000000000000000000000000000 *artist.tar.xz\n")
        .create_async()
        .await;

    // Serve some data that won't match the wrong hash
    let tar_data = vec![0u8; 10];
    let _artist_mock = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(200)
        .with_body(tar_data)
        .expect_at_least(1)
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await;

    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    // With streaming, invalid data fails at the xz/tar decoder or at SHA256 verification.
    assert!(
        err_msg.contains("SHA256")
            || err_msg.contains("checksum")
            || err_msg.contains("mismatch")
            || err_msg.contains("tar")
            || err_msg.contains("failed"),
        "Error should indicate corrupt data or checksum mismatch: {}",
        err_msg,
    );
}

#[test]
fn test_discover_mb_dump_files_exact_patterns() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("artist.jsonl.xz"), b"fake").unwrap();
    std::fs::write(dir.path().join("label.jsonl.xz"), b"fake").unwrap();
    std::fs::write(dir.path().join("release.jsonl.xz"), b"fake").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert_eq!(found.len(), 3);
    assert!(found.contains_key(&DataType::Artists));
    assert!(found.contains_key(&DataType::Labels));
    assert!(found.contains_key(&DataType::Releases));
}

#[test]
fn test_discover_mb_dump_files_mbdump_prefix() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("mbdump-artist.jsonl.xz"), b"fake").unwrap();
    std::fs::write(dir.path().join("mbdump-label.jsonl.xz"), b"fake").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert_eq!(found.len(), 2);
    assert!(found.contains_key(&DataType::Artists));
    assert!(found.contains_key(&DataType::Labels));
}

#[test]
fn test_discover_mb_dump_files_fuzzy_match() {
    let dir = TempDir::new().unwrap();
    // Non-standard name containing "artist" and ending in .jsonl.xz
    std::fs::write(dir.path().join("my-custom-artist-dump.jsonl.xz"), b"fake").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert_eq!(found.len(), 1);
    assert!(found.contains_key(&DataType::Artists));
}

#[test]
fn test_discover_mb_dump_files_empty_dir() {
    let dir = TempDir::new().unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert!(found.is_empty());
}

#[test]
fn test_discover_mb_dump_files_nonexistent_dir() {
    let found = discover_mb_dump_files(Path::new("/nonexistent/path/to/mb/dumps")).unwrap();

    assert!(found.is_empty());
}

#[test]
fn test_discover_mb_dump_files_ignores_non_jsonl_xz() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("artist.json"), b"fake").unwrap();
    std::fs::write(dir.path().join("artist.xml.gz"), b"fake").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert!(found.is_empty());
}

#[test]
fn test_discover_mb_dump_files_bare_jsonl() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("artist.jsonl"), b"fake").unwrap();
    std::fs::write(dir.path().join("label.jsonl"), b"fake").unwrap();
    std::fs::write(dir.path().join("release.jsonl"), b"fake").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert_eq!(found.len(), 3);
    assert!(found.contains_key(&DataType::Artists));
    assert!(found.contains_key(&DataType::Labels));
    assert!(found.contains_key(&DataType::Releases));
}

#[test]
fn test_detect_mb_dump_version_from_date_dir() {
    let version = detect_mb_dump_version(Path::new("/data/20260322"));
    assert_eq!(version, "20260322");
}

#[test]
fn test_detect_mb_dump_version_from_prefixed_dir() {
    let version = detect_mb_dump_version(Path::new("/data/mbdump-20260315"));
    assert_eq!(version, "20260315");
}

#[test]
fn test_detect_mb_dump_version_fallback_to_current_date() {
    let version = detect_mb_dump_version(Path::new("/data/musicbrainz"));
    // Should be today's date in YYYYMMDD format
    let today = chrono::Utc::now().format("%Y%m%d").to_string();
    assert_eq!(version, today);
}

#[test]
fn test_detect_mb_dump_version_root_path() {
    // Edge case: root path "/"
    let version = detect_mb_dump_version(Path::new("/"));
    let today = chrono::Utc::now().format("%Y%m%d").to_string();
    assert_eq!(version, today);
}

#[test]
fn test_discover_mb_dump_files_exact_preferred_over_fuzzy() {
    let dir = TempDir::new().unwrap();
    // Both exact and fuzzy match exist; exact should win
    std::fs::write(dir.path().join("artist.jsonl.xz"), b"exact").unwrap();
    std::fs::write(dir.path().join("custom-artist-v2.jsonl.xz"), b"fuzzy").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert_eq!(found.len(), 1);
    let artist_path = found.get(&DataType::Artists).unwrap();
    assert!(artist_path.ends_with("artist.jsonl.xz"));
}

#[test]
fn test_find_latest_mb_directory_single() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("20260325-001001")).unwrap();

    let result = find_latest_mb_directory(dir.path());
    assert_eq!(result, Some(dir.path().join("20260325-001001")));
}

#[test]
fn test_find_latest_mb_directory_multiple() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("20260321-001002")).unwrap();
    std::fs::create_dir(dir.path().join("20260325-001001")).unwrap();

    let result = find_latest_mb_directory(dir.path());
    assert_eq!(result, Some(dir.path().join("20260325-001001")));
}

#[test]
fn test_find_latest_mb_directory_empty() {
    let dir = TempDir::new().unwrap();

    let result = find_latest_mb_directory(dir.path());
    assert_eq!(result, None);
}

#[test]
fn test_find_latest_mb_directory_ignores_non_version_dirs() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("some-random-dir")).unwrap();
    std::fs::create_dir(dir.path().join("20260325-001001")).unwrap();

    let result = find_latest_mb_directory(dir.path());
    assert_eq!(result, Some(dir.path().join("20260325-001001")));
}

#[test]
fn test_parse_version_directories_from_html() {
    let html = r#"<html><body>
        <a href="20260321-001002/">20260321-001002/</a>
        <a href="20260325-001001/">20260325-001001/</a>
        <a href="LATEST">LATEST</a>
        <a href="latest-is-20260325-001001">latest-is-20260325-001001</a>
        <a href="../">../</a>
    </body></html>"#;

    let versions = parse_version_directories(html);
    assert_eq!(versions, vec!["20260325-001001".to_string(), "20260321-001002".to_string()]);
}

#[test]
fn test_parse_version_directories_empty() {
    let html = r#"<html><body><a href="../">../</a></body></html>"#;
    let versions = parse_version_directories(html);
    assert!(versions.is_empty());
}

#[test]
fn test_parse_sha256sums() {
    let content = "dacfc4327ad44074d043c4184b77bebbcb4b41e926cc8f57742e6b2572d33624 *artist.tar.xz\n\
                   92952108bdae756d9c75cad1c82a2c1dfdc50fcd60d5405f622b93a7a7793007 *label.tar.xz\n\
                   48aec88150f56a51f685f585854c92e56711a4bd867a6ada48a93f60f5a73682 *release.tar.xz\n";

    let checksums = parse_sha256sums(content);
    assert_eq!(checksums.len(), 3);
    assert_eq!(checksums.get("artist.tar.xz").unwrap(), "dacfc4327ad44074d043c4184b77bebbcb4b41e926cc8f57742e6b2572d33624");
    assert_eq!(checksums.get("label.tar.xz").unwrap(), "92952108bdae756d9c75cad1c82a2c1dfdc50fcd60d5405f622b93a7a7793007");
    assert_eq!(checksums.get("release.tar.xz").unwrap(), "48aec88150f56a51f685f585854c92e56711a4bd867a6ada48a93f60f5a73682");
}

#[test]
fn test_extract_entity_from_tarball() {
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("label.tar.xz");
    let out_path = dir.path().join("label.jsonl.xz");

    let original_content = "{\"id\":\"abc-123\",\"name\":\"Test Label\"}\n{\"id\":\"def-456\",\"name\":\"Another Label\"}\n";

    // Build tar archive in memory
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let content = original_content.as_bytes();
        let mut header = tar::Header::new_gnu();
        header.set_path("label/mbdump/label").unwrap();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, content).unwrap();

        // Add a decoy file that should be ignored
        let decoy = b"This is the README";
        let mut decoy_header = tar::Header::new_gnu();
        decoy_header.set_path("label/README").unwrap();
        decoy_header.set_size(decoy.len() as u64);
        decoy_header.set_mode(0o644);
        decoy_header.set_cksum();
        builder.append(&decoy_header, &decoy[..]).unwrap();

        builder.finish().unwrap();
    }

    // XZ-compress the tar data
    let mut xz_file = std::fs::File::create(&tar_path).unwrap();
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    let compressed = encoder.finish().unwrap();
    xz_file.write_all(&compressed).unwrap();
    drop(xz_file);

    extract_entity_from_tarball(&tar_path, "label", &out_path).unwrap();

    assert!(out_path.exists());
    assert!(tar_path.exists()); // original tarball preserved

    // Decompress the output and verify round-trip integrity
    let file = std::fs::File::open(&out_path).unwrap();
    let mut decoder = xz2::read::XzDecoder::new(file);
    let mut decompressed = String::new();
    decoder.read_to_string(&mut decompressed).unwrap();
    assert_eq!(decompressed, original_content);
}

#[test]
fn test_extract_entity_from_tarball_missing_entity() {
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("artist.tar.xz");
    let out_path = dir.path().join("artist.jsonl.xz");

    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let content = b"readme content";
        let mut header = tar::Header::new_gnu();
        header.set_path("artist/README").unwrap();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, &content[..]).unwrap();
        builder.finish().unwrap();
    }

    let mut xz_file = std::fs::File::create(&tar_path).unwrap();
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    let compressed = encoder.finish().unwrap();
    xz_file.write_all(&compressed).unwrap();
    drop(xz_file);

    let result = extract_entity_from_tarball(&tar_path, "artist", &out_path);
    assert!(result.is_err());
    assert!(!out_path.exists()); // partial file cleaned up on failure
}

#[tokio::test]
async fn test_download_latest_retry_on_failure() {
    use std::io::Write;

    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    // Build valid tar.xz for all entities
    let mut tar_bodies: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    let mut sha256_lines = String::new();

    for entity in &["artist", "label", "release-group", "release"] {
        let content = format!("{{\"id\":\"{}\"}}\n", entity);
        let mut tar_data = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_data);
            let bytes = content.as_bytes();
            let mut header = tar::Header::new_gnu();
            header.set_path(format!("{}/mbdump/{}", entity, entity)).unwrap();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, bytes).unwrap();
            builder.finish().unwrap();
        }
        let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
        encoder.write_all(&tar_data).unwrap();
        let compressed = encoder.finish().unwrap();
        let hash = hex::encode(sha2::Sha256::digest(&compressed));
        sha256_lines.push_str(&format!("{} *{}.tar.xz\n", hash, entity));
        tar_bodies.insert(entity.to_string(), compressed);
    }

    let _sha_mock = server.mock("GET", "/20260325-001001/SHA256SUMS").with_status(200).with_body(&sha256_lines).create_async().await;

    // artist: first request fails (500), second succeeds
    let _artist_fail = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(500)
        .with_body("Internal Server Error")
        .expect(1)
        .create_async()
        .await;
    let _artist_ok = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("artist").unwrap().clone())
        .expect(1)
        .create_async()
        .await;

    // label, release-group, and release succeed immediately
    let _label_mock = server
        .mock("GET", "/20260325-001001/label.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("label").unwrap().clone())
        .create_async()
        .await;
    let _release_group_mock = server
        .mock("GET", "/20260325-001001/release-group.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("release-group").unwrap().clone())
        .create_async()
        .await;
    let _release_mock = server
        .mock("GET", "/20260325-001001/release.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("release").unwrap().clone())
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await.unwrap();

    assert!(matches!(result, MbDownloadResult::Downloaded(..)));
    assert!(dir.path().join("20260325-001001/artist.jsonl.xz").exists());
    // Source tarball is deleted after successful extraction to reclaim disk space
    assert!(!dir.path().join("20260325-001001/artist.tar.xz").exists());
}

// ── is_version_complete ─────────────────────────────────────────────────

#[test]
fn test_is_version_complete_true() {
    let dir = TempDir::new().unwrap();
    let version_dir = dir.path().join("20260325-001001");
    std::fs::create_dir(&version_dir).unwrap();
    std::fs::write(version_dir.join("artist.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("label.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("release-group.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("release.jsonl"), b"data").unwrap();

    let downloader = MbDownloader::new(dir.path().to_path_buf(), "http://unused".to_string());
    assert!(downloader.is_version_complete(&version_dir));
}

#[test]
fn test_is_version_complete_missing_one_file() {
    let dir = TempDir::new().unwrap();
    let version_dir = dir.path().join("20260325-001001");
    std::fs::create_dir(&version_dir).unwrap();
    std::fs::write(version_dir.join("artist.jsonl"), b"data").unwrap();
    std::fs::write(version_dir.join("label.jsonl"), b"data").unwrap();
    // release.jsonl is missing

    let downloader = MbDownloader::new(dir.path().to_path_buf(), "http://unused".to_string());
    assert!(!downloader.is_version_complete(&version_dir));
}

#[test]
fn test_is_version_complete_nonexistent_dir() {
    let dir = TempDir::new().unwrap();
    let version_dir = dir.path().join("nonexistent");

    let downloader = MbDownloader::new(dir.path().to_path_buf(), "http://unused".to_string());
    assert!(!downloader.is_version_complete(&version_dir));
}

// ── MbDownloadResult::version ───────────────────────────────────────────

#[test]
fn test_mb_download_result_version_already_current() {
    let result = MbDownloadResult::AlreadyCurrent("20260325-001001".to_string());
    assert_eq!(result.version(), "20260325-001001");
}

#[test]
fn test_mb_download_result_version_downloaded() {
    let result = MbDownloadResult::Downloaded("20260325-001001".to_string(), Vec::new());
    assert_eq!(result.version(), "20260325-001001");
}

// ── download_latest error paths ─────────────────────────────────────────

#[tokio::test]
async fn test_download_latest_no_versions_found() {
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    // Empty HTML with no version directories
    let index_html = r#"<html><body><a href="../">Parent</a></body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await;

    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    assert!(err_msg.contains("No version directories found"), "Unexpected error: {}", err_msg);
}

#[tokio::test]
async fn test_download_latest_sha256sums_missing_entry() {
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    // SHA256SUMS missing the artist entry
    let _sha_mock = server
        .mock("GET", "/20260325-001001/SHA256SUMS")
        .with_status(200)
        .with_body("abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *label.tar.xz\n")
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await;

    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    assert!(err_msg.contains("No SHA256 checksum found for artist.tar.xz"), "Unexpected error: {}", err_msg);
}

#[tokio::test]
async fn test_download_latest_connection_error_exhausts_retries() {
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    let sha_content = "abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *artist.tar.xz\n\
                        abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *label.tar.xz\n\
                        abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *release-group.tar.xz\n\
                        abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *release.tar.xz\n";
    let _sha_mock = server.mock("GET", "/20260325-001001/SHA256SUMS").with_status(200).with_body(sha_content).create_async().await;

    // All attempts return 500 — exhausts retries on the first entity
    let _artist_mock = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(500)
        .with_body("Server Error")
        .expect_at_least(1)
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await;

    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    assert!(err_msg.contains("HTTP error") || err_msg.contains("failed"), "Unexpected error: {}", err_msg);
}

// ── find_latest_mb_directory edge cases ─────────────────────────────────

#[test]
fn test_find_latest_mb_directory_nonexistent_root() {
    let result = find_latest_mb_directory(Path::new("/nonexistent/root/path"));
    assert_eq!(result, None);
}

#[test]
fn test_find_latest_mb_directory_files_only_no_dirs() {
    let dir = TempDir::new().unwrap();
    // Create files with version-like names (not directories)
    std::fs::write(dir.path().join("20260325-001001"), b"file").unwrap();

    let result = find_latest_mb_directory(dir.path());
    assert_eq!(result, None);
}

// ── parse_sha256sums edge cases ─────────────────────────────────────────

#[test]
fn test_parse_sha256sums_empty() {
    let checksums = parse_sha256sums("");
    assert!(checksums.is_empty());
}

#[test]
fn test_parse_sha256sums_blank_lines() {
    let content = "\n  \nabcd1234 *file.tar.xz\n\n";
    let checksums = parse_sha256sums(content);
    assert_eq!(checksums.len(), 1);
    assert_eq!(checksums.get("file.tar.xz").unwrap(), "abcd1234");
}

// ── entity_keyword coverage ─────────────────────────────────────────────

#[test]
fn test_entity_keyword_release_groups() {
    assert_eq!(entity_keyword(DataType::ReleaseGroups), "release-group");
}

// ── discover_mb_dump_files: fuzzy .jsonl (no .xz) ───────────────────────

#[test]
fn test_discover_mb_dump_files_fuzzy_match_bare_jsonl() {
    let dir = TempDir::new().unwrap();
    // Non-standard name containing "release" and ending in .jsonl (not .xz)
    std::fs::write(dir.path().join("custom-release-v3.jsonl"), b"fake").unwrap();

    let found = discover_mb_dump_files(dir.path()).unwrap();

    assert_eq!(found.len(), 1);
    assert!(found.contains_key(&DataType::Releases));
}

#[tokio::test]
async fn test_download_latest_retry_cleans_up_dest_file() {
    // When a download attempt fails (e.g., checksum mismatch), the next retry
    // should clean up any leftover dest file from the previous attempt (line 264).
    use std::io::Write;

    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    // Build a valid tar.xz for all entities
    let mut tar_bodies: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    let mut sha256_lines = String::new();

    for entity in &["artist", "label", "release-group", "release"] {
        let content = format!("{{\"id\":\"{}\"}}\n", entity);
        let mut tar_data = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_data);
            let bytes = content.as_bytes();
            let mut header = tar::Header::new_gnu();
            header.set_path(format!("{}/mbdump/{}", entity, entity)).unwrap();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, bytes).unwrap();
            builder.finish().unwrap();
        }
        let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
        encoder.write_all(&tar_data).unwrap();
        let compressed = encoder.finish().unwrap();
        let hash = hex::encode(sha2::Sha256::digest(&compressed));
        sha256_lines.push_str(&format!("{} *{}.tar.xz\n", hash, entity));
        tar_bodies.insert(entity.to_string(), compressed);
    }

    let _sha_mock = server.mock("GET", "/20260325-001001/SHA256SUMS").with_status(200).with_body(&sha256_lines).create_async().await;

    // artist: first request returns wrong data (checksum mismatch triggers retry with dest cleanup),
    // second request returns correct data
    let _artist_fail = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(200)
        .with_body("this is wrong data that will fail checksum")
        .expect(1)
        .create_async()
        .await;
    let _artist_ok = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("artist").unwrap().clone())
        .expect(1)
        .create_async()
        .await;

    // label, release-group, and release succeed immediately
    let _label_mock = server
        .mock("GET", "/20260325-001001/label.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("label").unwrap().clone())
        .create_async()
        .await;
    let _release_group_mock = server
        .mock("GET", "/20260325-001001/release-group.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("release-group").unwrap().clone())
        .create_async()
        .await;
    let _release_mock = server
        .mock("GET", "/20260325-001001/release.tar.xz")
        .with_status(200)
        .with_body(tar_bodies.get("release").unwrap().clone())
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await.unwrap();

    assert!(matches!(result, MbDownloadResult::Downloaded(..)));
    // Verify the files exist and the dest file was cleaned up between retries
    assert!(dir.path().join("20260325-001001/artist.jsonl.xz").exists());
    assert!(dir.path().join("20260325-001001/label.jsonl.xz").exists());
    assert!(dir.path().join("20260325-001001/release.jsonl.xz").exists());
}

#[tokio::test]
async fn test_download_latest_empty_response_stream_error() {
    // When the server closes the connection after sending a response with content-length
    // but no body (or truncated body), the stream may yield an error.
    // Here we test with a 200 response that has empty body — download succeeds but
    // checksum mismatch triggers retry and cleanup logic.
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    let sha_content = "abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *artist.tar.xz\n\
                        abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *label.tar.xz\n\
                        abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *release-group.tar.xz\n\
                        abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *release.tar.xz\n";
    let _sha_mock = server.mock("GET", "/20260325-001001/SHA256SUMS").with_status(200).with_body(sha_content).create_async().await;

    // Return empty body — checksum will never match, exhausting all retries
    let _artist_mock = server
        .mock("GET", "/20260325-001001/artist.tar.xz")
        .with_status(200)
        .with_body(Vec::<u8>::new())
        .expect_at_least(1)
        .create_async()
        .await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await;

    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    // With streaming, empty body fails at the xz/tar decoder or at SHA256 verification.
    assert!(
        err_msg.contains("SHA256") || err_msg.contains("mismatch") || err_msg.contains("tar") || err_msg.contains("failed"),
        "Expected corrupt data or checksum error, got: {}",
        err_msg,
    );
}

#[test]
fn test_discover_finds_compressed_files() {
    let dir = TempDir::new().unwrap();

    // Create .jsonl.xz files (as if previously compressed)
    for name in &["artist.jsonl.xz", "label.jsonl.xz", "release.jsonl.xz", "release-group.jsonl.xz"] {
        let path = dir.path().join(name);
        // Write a minimal valid XZ file
        let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 6);
        encoder.write_all(b"{}\n").unwrap();
        let compressed = encoder.finish().unwrap();
        std::fs::write(&path, compressed).unwrap();
    }

    let found = discover_mb_dump_files(dir.path()).unwrap();
    assert_eq!(found.len(), 4, "Should discover all 4 entity types from .xz files");
    assert!(found.contains_key(&DataType::Artists));
    assert!(found.contains_key(&DataType::Labels));
    assert!(found.contains_key(&DataType::Releases));
    assert!(found.contains_key(&DataType::ReleaseGroups));
}

#[test]
fn test_extract_entity_from_tarball_multiline_round_trip() {
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("release.tar.xz");
    let out_path = dir.path().join("release.jsonl.xz");

    // Build many lines to exercise the read/write loop more thoroughly
    let mut content = String::new();
    for i in 0..1000 {
        content.push_str(&format!("{{\"id\":\"{}\",\"name\":\"Release {}\",\"relations\":[]}}\n", i, i));
    }

    // Build tar archive
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let bytes = content.as_bytes();
        let mut header = tar::Header::new_gnu();
        header.set_path("release/mbdump/release").unwrap();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, bytes).unwrap();
        builder.finish().unwrap();
    }

    let mut xz_file = std::fs::File::create(&tar_path).unwrap();
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    let compressed = encoder.finish().unwrap();
    xz_file.write_all(&compressed).unwrap();
    drop(xz_file);

    extract_entity_from_tarball(&tar_path, "release", &out_path).unwrap();

    // Verify round-trip decompression
    let file = std::fs::File::open(&out_path).unwrap();
    let mut decoder = xz2::read::XzDecoder::new(file);
    let mut decompressed = String::new();
    decoder.read_to_string(&mut decompressed).unwrap();
    assert_eq!(decompressed, content);

    // Output should be smaller than uncompressed content
    let compressed_size = std::fs::metadata(&out_path).unwrap().len();
    assert!(compressed_size < content.len() as u64, "Compressed output should be smaller than original");
}

#[test]
fn test_extract_entity_from_tarball_cleans_up_on_failure() {
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("artist.tar.xz");

    // Build a valid tar.xz
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let content = b"{\"id\":\"1\"}\n";
        let mut header = tar::Header::new_gnu();
        header.set_path("artist/mbdump/artist").unwrap();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, &content[..]).unwrap();
        builder.finish().unwrap();
    }

    let mut xz_file = std::fs::File::create(&tar_path).unwrap();
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    std::fs::File::write_all(&mut xz_file, &encoder.finish().unwrap()).unwrap();
    drop(xz_file);

    // Create a subdirectory where the output file should go — prevents File::create from succeeding
    let out_path = dir.path().join("subdir").join("artist.jsonl.xz");
    // subdir doesn't exist, so File::create should fail
    let result = extract_entity_from_tarball(&tar_path, "artist", &out_path);
    assert!(result.is_err(), "Should fail when output directory doesn't exist");
    assert!(!out_path.exists(), "No partial file should remain on failure");
}

#[test]
fn test_is_version_complete_with_xz_files() {
    let dir = TempDir::new().unwrap();

    // Create only .xz files (no .jsonl)
    for name in &["artist", "label", "release-group", "release"] {
        let xz_path = dir.path().join(format!("{}.jsonl.xz", name));
        std::fs::write(&xz_path, b"compressed content").unwrap();
    }

    // is_version_complete should recognize .xz files
    let downloader = MbDownloader::new(dir.path().to_path_buf(), "https://example.com".to_string());
    assert!(downloader.is_version_complete(dir.path()), "Should be complete with all .xz files");
}

#[test]
fn test_is_version_complete_with_mixed_files() {
    let dir = TempDir::new().unwrap();

    // Mix of .jsonl and .jsonl.xz files
    std::fs::write(dir.path().join("artist.jsonl"), b"").unwrap();
    std::fs::write(dir.path().join("label.jsonl.xz"), b"").unwrap();
    std::fs::write(dir.path().join("release-group.jsonl"), b"").unwrap();
    std::fs::write(dir.path().join("release.jsonl.xz"), b"").unwrap();

    let downloader = MbDownloader::new(dir.path().to_path_buf(), "https://example.com".to_string());
    assert!(downloader.is_version_complete(dir.path()), "Should be complete with mixed .jsonl and .xz files");
}

#[test]
fn test_is_version_complete_missing_entity() {
    let dir = TempDir::new().unwrap();

    // Missing release-group (neither .jsonl nor .xz)
    std::fs::write(dir.path().join("artist.jsonl"), b"").unwrap();
    std::fs::write(dir.path().join("label.jsonl.xz"), b"").unwrap();
    std::fs::write(dir.path().join("release.jsonl"), b"").unwrap();

    let downloader = MbDownloader::new(dir.path().to_path_buf(), "https://example.com".to_string());
    assert!(!downloader.is_version_complete(dir.path()), "Should be incomplete with missing entity");
}

// ── HTTP-error branches added by polite-client wiring ─────────────────

#[tokio::test]
async fn test_download_latest_index_non_success_returns_error() {
    // A non-2xx (and non-throttle) response on the index page must surface
    // as a clear error — the prior code would silently parse an error body
    // as HTML and fail later with a confusing "no version directories found".
    // Using 500 (not 503) so the polite client doesn't intercept this for
    // a multi-minute retry loop; we just want the status-guard branch covered.
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let _idx = server.mock("GET", "/").with_status(500).with_body("upstream broke").create_async().await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let err = downloader.download_latest().await.expect_err("expected error from 500 response");
    let msg = format!("{:#}", err);
    assert!(msg.contains("500") || msg.contains("MusicBrainz index returned"), "unexpected error: {}", msg);
}

#[tokio::test]
async fn test_download_latest_sha256sums_non_success_returns_error() {
    // The index works but SHA256SUMS returns 404 (e.g., a partially-published
    // dump). We should surface that as an error rather than racing to the
    // entity download with empty checksums.
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body><a href="20260322-000000/">20260322-000000/</a></body></html>"#;
    let _idx = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;
    let _sha = server.mock("GET", "/20260322-000000/SHA256SUMS").with_status(404).with_body("not found").create_async().await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let err = downloader.download_latest().await.expect_err("expected error from 404 SHA256SUMS");
    let msg = format!("{:#}", err);
    assert!(msg.contains("404") || msg.contains("MusicBrainz SHA256SUMS returned"), "unexpected error: {}", msg);
}

// ── Atomic tmp+rename so a crash never leaves a truncated final file ──────

/// A crash mid-extraction leaves a `{entity}.jsonl.xz.tmp`, NOT a truncated
/// `{entity}.jsonl.xz`. is_version_complete keys on the final name only, so the
/// partial `.tmp` is correctly treated as incomplete and the version is re-downloaded
/// instead of being trusted forever.
#[test]
fn test_is_version_complete_ignores_partial_tmp_file() {
    let dir = TempDir::new().unwrap();
    let version_dir = dir.path().join("20260322-001001");
    std::fs::create_dir(&version_dir).unwrap();
    // Three entities completed (final files), release crashed mid-write (only a .tmp).
    std::fs::write(version_dir.join("artist.jsonl.xz"), b"data").unwrap();
    std::fs::write(version_dir.join("label.jsonl.xz"), b"data").unwrap();
    std::fs::write(version_dir.join("release-group.jsonl.xz"), b"data").unwrap();
    std::fs::write(version_dir.join("release.jsonl.xz.tmp"), b"truncated-partial").unwrap();

    let downloader = MbDownloader::new(dir.path().to_path_buf(), "http://unused".to_string());
    // The partial `.tmp` must NOT satisfy completeness — otherwise the truncated dump
    // would be accepted as AlreadyCurrent and never re-downloaded.
    assert!(!downloader.is_version_complete(&version_dir));

    // Once the release extraction finishes and atomically renames into place, it's complete.
    std::fs::rename(version_dir.join("release.jsonl.xz.tmp"), version_dir.join("release.jsonl.xz")).unwrap();
    assert!(downloader.is_version_complete(&version_dir));
}

/// A failed extraction must leave NEITHER a final file NOR a leftover `.tmp` at the
/// destination — so is_version_complete cannot later be fooled by a partial artifact.
#[test]
fn test_extract_entity_from_tarball_failure_leaves_no_final_or_tmp() {
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("artist.tar.xz");
    let out_path = dir.path().join("artist.jsonl.xz");
    let tmp_path = dir.path().join("artist.jsonl.xz.tmp");

    // Tarball without the requested entity → extraction fails after (possibly) creating tmp.
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let content = b"readme only";
        let mut header = tar::Header::new_gnu();
        header.set_path("artist/README").unwrap();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, &content[..]).unwrap();
        builder.finish().unwrap();
    }
    let mut xz_file = std::fs::File::create(&tar_path).unwrap();
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    let compressed = encoder.finish().unwrap();
    xz_file.write_all(&compressed).unwrap();
    drop(xz_file);

    let result = extract_entity_from_tarball(&tar_path, "artist", &out_path);
    assert!(result.is_err());
    // Neither the final nor the staging file may survive a failed extraction.
    assert!(!out_path.exists(), "final path must not exist after a failed extraction");
    assert!(!tmp_path.exists(), "staging .tmp must be cleaned up after a failed extraction");
}

/// A successful extraction publishes the final file and leaves no `.tmp` behind.
#[test]
fn test_extract_entity_from_tarball_success_leaves_no_tmp() {
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("label.tar.xz");
    let out_path = dir.path().join("label.jsonl.xz");
    let tmp_path = dir.path().join("label.jsonl.xz.tmp");

    let original_content = "{\"id\":\"abc-123\",\"name\":\"Test Label\"}\n";
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let content = original_content.as_bytes();
        let mut header = tar::Header::new_gnu();
        header.set_path("label/mbdump/label").unwrap();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, content).unwrap();
        builder.finish().unwrap();
    }
    let mut xz_file = std::fs::File::create(&tar_path).unwrap();
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    let compressed = encoder.finish().unwrap();
    xz_file.write_all(&compressed).unwrap();
    drop(xz_file);

    extract_entity_from_tarball(&tar_path, "label", &out_path).unwrap();
    assert!(out_path.exists(), "final file must exist after success");
    assert!(!tmp_path.exists(), "staging .tmp must be renamed away on success");

    // Round-trip integrity of the atomically-published file.
    let file = std::fs::File::open(&out_path).unwrap();
    let mut decoder = xz2::read::XzDecoder::new(file);
    let mut decompressed = String::new();
    decoder.read_to_string(&mut decompressed).unwrap();
    assert_eq!(decompressed, original_content);
}

/// Make `dir` traversable but not listable and return false when the process can still
/// list it anyway (i.e. running as root), so the caller can skip the assertion.
#[cfg(unix)]
fn make_unlistable(dir: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o111)).unwrap();
    std::fs::read_dir(dir).is_err()
}

#[cfg(unix)]
fn restore_listable(dir: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755));
}

#[cfg(unix)]
#[test]
fn test_discover_unlistable_dir_errors() {
    // A real I/O failure (EACCES/EIO/EMFILE) must NOT be flattened into Ok(empty):
    // process_musicbrainz_data reads an empty map as a benign run and reports
    // Completed/success, wedging the service in a silent no-op loop for the whole
    // periodic-check window.
    let dir = TempDir::new().unwrap();
    if !make_unlistable(dir.path()) {
        return; // running as root — the permission bit is not enforced
    }

    let result = discover_mb_dump_files(dir.path());
    restore_listable(dir.path());

    let err = result.expect_err("an unreadable dump directory must surface as an error, not Ok(empty)");
    assert!(format!("{err:#}").contains("Failed to read MusicBrainz dump directory"), "unexpected error: {err:#}");
}

#[cfg(unix)]
#[test]
fn test_discover_unlistable_dir_probes_exact_names() {
    // Traversable-but-not-listable (x without r) still supports exact-name probing, so
    // discovery must fall through to it instead of bailing out of the whole function.
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("artist.jsonl.xz"), b"fake").unwrap();
    std::fs::write(dir.path().join("label.jsonl.xz"), b"fake").unwrap();
    if !make_unlistable(dir.path()) {
        return; // running as root — the permission bit is not enforced
    }

    let result = discover_mb_dump_files(dir.path());
    restore_listable(dir.path());

    let found = result.expect("exact-name probing needs no directory listing and must still succeed");
    assert_eq!(found.len(), 2);
    assert!(found.contains_key(&DataType::Artists));
    assert!(found.contains_key(&DataType::Labels));
}

/// Build a tiny `{entity}.tar.xz` body containing one JSONL record.
fn build_entity_tarball(entity: &str) -> Vec<u8> {
    let content = format!("{{\"id\":\"test-{}\"}}\n", entity);
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let bytes = content.as_bytes();
        let mut header = tar::Header::new_gnu();
        header.set_path(format!("{}/mbdump/{}", entity, entity)).unwrap();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, bytes).unwrap();
        builder.finish().unwrap();
    }
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    encoder.finish().unwrap()
}

#[tokio::test]
async fn test_download_latest_resumes_per_entity() {
    // Regression: a run that died partway through the entity loop must
    // not re-download and re-extract the entities it already materialized. Only `release`
    // is missing here, so only `release.tar.xz` may be fetched.
    let dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    let index_html = r#"<html><body>
        <a href="20260325-001001/">20260325-001001/</a>
    </body></html>"#;
    let _index_mock = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;

    // Three entities already on disk from the previous run — one bare `.jsonl`, to prove the
    // skip honors both variants that is_version_complete accepts.
    let version_dir = dir.path().join("20260325-001001");
    std::fs::create_dir(&version_dir).unwrap();
    std::fs::write(version_dir.join("artist.jsonl.xz"), b"previous-run-artist").unwrap();
    std::fs::write(version_dir.join("label.jsonl"), b"previous-run-label").unwrap();
    std::fs::write(version_dir.join("release-group.jsonl.xz"), b"previous-run-release-group").unwrap();

    let release_body = build_entity_tarball("release");
    // SHA256SUMS deliberately carries ONLY the missing entity's line: an already-materialized
    // entity must not fail the run on an absent checksum line either.
    let sha256_lines = format!("{} *release.tar.xz\n", hex::encode(sha2::Sha256::digest(&release_body)));
    let _sha_mock = server.mock("GET", "/20260325-001001/SHA256SUMS").with_status(200).with_body(&sha256_lines).create_async().await;

    let release_mock = server
        .mock("GET", "/20260325-001001/release.tar.xz")
        .with_status(200)
        .with_body(release_body)
        .expect(1)
        .create_async()
        .await;
    let artist_mock = server.mock("GET", "/20260325-001001/artist.tar.xz").with_status(200).expect(0).create_async().await;
    let label_mock = server.mock("GET", "/20260325-001001/label.tar.xz").with_status(200).expect(0).create_async().await;
    let rg_mock = server.mock("GET", "/20260325-001001/release-group.tar.xz").with_status(200).expect(0).create_async().await;

    let downloader = MbDownloader::new(dir.path().to_path_buf(), base_url);
    let result = downloader.download_latest().await.unwrap();

    assert!(matches!(result, MbDownloadResult::Downloaded(v, _) if v == "20260325-001001"));

    release_mock.assert_async().await;
    artist_mock.assert_async().await;
    label_mock.assert_async().await;
    rg_mock.assert_async().await;

    // Already-present outputs must be left byte-for-byte alone.
    assert_eq!(std::fs::read(version_dir.join("artist.jsonl.xz")).unwrap(), b"previous-run-artist");
    assert_eq!(std::fs::read(version_dir.join("label.jsonl")).unwrap(), b"previous-run-label");
    assert_eq!(std::fs::read(version_dir.join("release-group.jsonl.xz")).unwrap(), b"previous-run-release-group");
    assert!(version_dir.join("release.jsonl.xz").exists(), "the missing entity must still be downloaded");
}

#[test]
fn test_sync_parent_dir_on_existing_file() {
    // The durability helper must succeed quietly for a normal file in a real directory.
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("artist.jsonl.xz");
    std::fs::write(&file, b"payload").unwrap();

    sync_parent_dir(&file);

    assert_eq!(std::fs::read(&file).unwrap(), b"payload");
}

#[test]
fn test_sync_parent_dir_missing_parent_is_best_effort() {
    // A missing/unopenable parent must warn rather than panic — a durability nicety must
    // never fail an otherwise complete, checksum-verified download.
    sync_parent_dir(Path::new("/nonexistent/path/to/mb/dumps/artist.jsonl.xz"));
    sync_parent_dir(Path::new("artist.jsonl.xz"));
}

#[test]
fn test_extract_entity_from_tarball_output_is_durable() {
    // Regression: the output must be fsynced before it is renamed into
    // place, so a power loss cannot leave a truncated file at the final path that
    // is_version_complete then trusts forever. The observable surface is that the published
    // file is complete and decompresses fully.
    let dir = TempDir::new().unwrap();
    let tar_path = dir.path().join("artist.tar.xz");
    let out_path = dir.path().join("artist.jsonl.xz");

    let payload: String = (0..500).map(|i| format!("{{\"id\":\"artist-{i}\"}}\n")).collect();
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let bytes = payload.as_bytes();
        let mut header = tar::Header::new_gnu();
        header.set_path("artist/mbdump/artist").unwrap();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, bytes).unwrap();
        builder.finish().unwrap();
    }
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    std::fs::write(&tar_path, encoder.finish().unwrap()).unwrap();

    extract_entity_from_tarball(&tar_path, "artist", &out_path).unwrap();

    assert!(out_path.exists());
    assert!(!tmp_download_path(&out_path).exists(), "the .tmp staging file must be gone after the rename");

    let mut round_tripped = String::new();
    xz2::read::XzDecoder::new(std::fs::File::open(&out_path).unwrap()).read_to_string(&mut round_tripped).unwrap();
    assert_eq!(round_tripped, payload, "the published file must contain the complete XZ stream");
}

// ─── multi-threaded xz re-encode ────────────────────────────────────────────

fn artist_lines(count: usize) -> String {
    // Hex noise keeps the data poorly compressible so the output spans many xz blocks.
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut out = String::new();
    for i in 0..count {
        let mut noise = String::new();
        for _ in 0..8 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            noise.push_str(&format!("{state:016x}"));
        }
        out.push_str(&format!(
            r#"{{"id":"00000000-0000-4000-8000-{i:012}","name":"Artist {noise}","sort-name":"Artist {i}","type":"Person","relations":[]}}"#
        ));
        out.push('\n');
    }
    out
}

fn tar_xz_file(dir: &Path, entity: &str, content: &[u8]) -> PathBuf {
    let mut tar_data = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_data);
        let mut header = tar::Header::new_gnu();
        header.set_path(format!("{entity}/mbdump/{entity}")).unwrap();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, content).unwrap();
        builder.finish().unwrap();
    }
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(&tar_data).unwrap();
    let path = dir.join(format!("{entity}.tar.xz"));
    std::fs::write(&path, encoder.finish().unwrap()).unwrap();
    path
}

fn parse_count(path: &Path) -> u64 {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1024);
    let drain = std::thread::spawn(move || {
        let mut n = 0u64;
        while receiver.blocking_recv().is_some() {
            n += 1;
        }
        n
    });
    let count = crate::musicbrainz::jsonl_parser::parse_mb_jsonl_file(
        path,
        crate::types::DataType::Artists,
        sender,
        None,
        "20260101-000000",
        crate::config::DEFAULT_PROGRESS_LOG_INTERVAL as u64,
    )
    .unwrap()
    .records;
    assert_eq!(drain.join().unwrap(), count);
    count
}

#[test]
fn xz_thread_count_defaults_capped_and_env_overrides() {
    assert_eq!(resolve_xz_threads(None, 14), 6);
    assert_eq!(resolve_xz_threads(None, 4), 4);
    assert_eq!(resolve_xz_threads(None, 0), 1);
    assert_eq!(resolve_xz_threads(Some("2"), 14), 2);
    assert_eq!(resolve_xz_threads(Some(" 12 "), 4), 12);
    // Invalid or zero overrides fall back to the capped default.
    assert_eq!(resolve_xz_threads(Some("0"), 14), 6);
    assert_eq!(resolve_xz_threads(Some("many"), 14), 6);
    assert_eq!(resolve_xz_threads(Some("64"), 14), 64);
    assert_eq!(resolve_xz_threads(Some("65"), 14), 6);
    assert_eq!(resolve_xz_threads(Some("600"), 4), 4);
}

#[test]
fn mt_reencode_is_multi_block_and_round_trips_through_the_real_parser() {
    let dir = TempDir::new().unwrap();
    let content = artist_lines(60_000); // ~16 MB: several xz blocks at the chosen preset
    let tar_path = tar_xz_file(dir.path(), "artist", content.as_bytes());
    let out = dir.path().join("artist.jsonl.xz");

    extract_entity_from_tarball(&tar_path, "artist", &out).unwrap();

    // Byte-exact round trip through a plain single-stream decoder.
    let mut decoded = Vec::new();
    xz2::read::XzDecoder::new(std::fs::File::open(&out).unwrap()).read_to_end(&mut decoded).unwrap();
    assert_eq!(decoded, content.as_bytes());

    // The output really is multi-block: the stream index (before the 12-byte footer) lists >1 record.
    let bytes = std::fs::read(&out).unwrap();
    let footer = &bytes[bytes.len() - 12..];
    let backward = (u32::from_le_bytes(footer[4..8].try_into().unwrap()) as usize + 1) * 4;
    let index = &bytes[bytes.len() - 12 - backward..bytes.len() - 12];
    assert_eq!(index[0], 0x00, "xz index indicator");
    assert!(index[1] > 1, "expected a multi-block stream, index record count byte = {}", index[1]);

    // Every line is parsed by the production parser.
    assert_eq!(parse_count(&out), 60_000);
    assert!(!tmp_download_path(&out).exists());
}

#[test]
fn legacy_single_threaded_output_is_still_accepted_skipped_and_read() {
    let dir = TempDir::new().unwrap();
    let version_dir = dir.path().join("20260101-000000");
    std::fs::create_dir(&version_dir).unwrap();
    let content = artist_lines(500);

    // Exactly what the old code wrote: preset 6, single thread.
    let legacy = version_dir.join("artist.jsonl.xz");
    let mut encoder = xz2::write::XzEncoder::new(std::fs::File::create(&legacy).unwrap(), 6);
    encoder.write_all(content.as_bytes()).unwrap();
    encoder.finish().unwrap();

    assert!(entity_is_complete(&version_dir, "artist"));
    assert_eq!(discover_mb_dump_files(&version_dir).unwrap().get(&crate::types::DataType::Artists), Some(&legacy));
    assert_eq!(parse_count(&legacy), 500);
}

#[test]
fn truncated_input_leaves_neither_final_nor_tmp_file() {
    let dir = TempDir::new().unwrap();
    let content = artist_lines(20_000);
    let tar_path = tar_xz_file(dir.path(), "artist", content.as_bytes());
    let full = std::fs::read(&tar_path).unwrap();
    std::fs::write(&tar_path, &full[..full.len() / 2]).unwrap();
    let out = dir.path().join("artist.jsonl.xz");

    assert!(extract_entity_from_tarball(&tar_path, "artist", &out).is_err());
    assert!(!out.exists());
    assert!(!tmp_download_path(&out).exists());
}

// ─── manual throughput measurement (ignored; needs a real-shaped .tar.xz) ───
//
//   MB_BENCH_TARBALL=/path/artist.tar.xz MB_BENCH_ENTITY=artist \
//     cargo test --release --lib bench_ -- --ignored --nocapture
//
// `MB_BENCH_LIMIT_MB` bounds the sweep/legacy runs so each has a hard deadline.

fn bench_inputs() -> Option<(PathBuf, String, u64)> {
    let tarball = PathBuf::from(std::env::var("MB_BENCH_TARBALL").ok()?);
    let entity = std::env::var("MB_BENCH_ENTITY").unwrap_or_else(|_| "artist".into());
    let limit_mb = std::env::var("MB_BENCH_LIMIT_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(200u64);
    Some((tarball, entity, limit_mb * 1024 * 1024))
}

/// Encode up to `limit` bytes of the entity with the given encoder; returns (MB/s, out bytes, in bytes).
fn bench_encode(tarball: &Path, entity: &str, limit: u64, make: impl FnOnce(Vec<u8>) -> xz2::write::XzEncoder<Vec<u8>>) -> (f64, u64, u64) {
    let xz = xz2::read::XzDecoder::new(std::fs::File::open(tarball).unwrap());
    let mut archive = tar::Archive::new(xz);
    let suffix = format!("mbdump/{entity}");
    let mut entry = archive.entries().unwrap().map(|e| e.unwrap()).find(|e| e.path().unwrap().ends_with(&suffix)).unwrap();
    let mut encoder = make(Vec::new());
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    let start = std::time::Instant::now();
    while total < limit {
        let n = entry.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        encoder.write_all(&buf[..n]).unwrap();
        total += n as u64;
    }
    let out = encoder.finish().unwrap().len() as u64;
    (total as f64 / 1_048_576.0 / start.elapsed().as_secs_f64(), out, total)
}

#[test]
#[ignore]
fn bench_encoder_sweep() {
    let Some((tarball, entity, limit)) = bench_inputs() else { return };
    // Decode-only ceiling: the tar.xz input decode is single-threaded and bounds any encoder.
    let xz = xz2::read::XzDecoder::new(std::fs::File::open(&tarball).unwrap());
    let mut archive = tar::Archive::new(xz);
    let suffix = format!("mbdump/{entity}");
    let mut entry = archive.entries().unwrap().map(|e| e.unwrap()).find(|e| e.path().unwrap().ends_with(&suffix)).unwrap();
    let mut buf = vec![0u8; 256 * 1024];
    let (mut total, start) = (0u64, std::time::Instant::now());
    while total < limit {
        let n = entry.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        total += n as u64;
    }
    println!("decode-only ceiling: {:.1} MB/s", total as f64 / 1_048_576.0 / start.elapsed().as_secs_f64());
    drop(entry);

    let (rate, out, inp) = bench_encode(&tarball, &entity, limit, |w| xz2::write::XzEncoder::new(w, 6));
    println!("legacy preset6 x1: {rate:.1} MB/s, ratio {:.2}x ({inp} -> {out})", inp as f64 / out as f64);
    for preset in [0u32, 1, 2, 3, 6] {
        for threads in [2u32, 4, 6, 8] {
            let (rate, out, inp) = bench_encode(&tarball, &entity, limit, |w| {
                let s = xz2::stream::MtStreamBuilder::new().threads(threads).preset(preset).check(xz2::stream::Check::Crc64).encoder().unwrap();
                xz2::write::XzEncoder::new_stream(w, s)
            });
            println!("mt preset{preset} x{threads}: {rate:.1} MB/s, ratio {:.2}x ({inp} -> {out})", inp as f64 / out as f64);
        }
    }
}

#[test]
#[ignore]
fn bench_extract_end_to_end() {
    let Some((tarball, entity, _)) = bench_inputs() else { return };
    let dir = TempDir::new().unwrap();
    let out = dir.path().join(format!("{entity}.jsonl.xz"));
    let start = std::time::Instant::now();
    extract_entity_from_tarball(&tarball, &entity, &out).unwrap();
    let secs = start.elapsed().as_secs_f64();
    let compressed = std::fs::metadata(&out).unwrap().len();
    let mut decoded_bytes = 0u64;
    let mut decoder = xz2::read::XzDecoder::new(std::fs::File::open(&out).unwrap());
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = decoder.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        decoded_bytes += n as u64;
    }
    println!(
        "end-to-end: {:.1} MB uncompressed in {secs:.1}s = {:.1} MB/s, output {:.1} MB (threads={})",
        decoded_bytes as f64 / 1_048_576.0,
        decoded_bytes as f64 / 1_048_576.0 / secs,
        compressed as f64 / 1_048_576.0,
        xz_threads()
    );
    println!("lines parsed by real parser: {}", parse_count(&out));
}

#[test]
fn test_prune_old_versions_keeps_the_newest_and_the_current() {
    let root = tempfile::TempDir::new().unwrap();
    for v in ["20251101-000001", "20251201-000001", "20260101-000001", "20260201-000001"] {
        std::fs::create_dir_all(root.path().join(v)).unwrap();
    }
    std::fs::create_dir_all(root.path().join("notes")).unwrap();
    std::fs::write(root.path().join("20250101-000001"), b"a file, not a version directory").unwrap();

    // keep 3 newest with the second newest current: the newer one is left alone.
    let removed = prune_old_versions(root.path(), "20260101-000001", 3);

    assert_eq!(removed, vec!["20251101-000001".to_string()]);
    for stays in ["20251201-000001", "20260101-000001", "20260201-000001", "notes", "20250101-000001"] {
        assert!(root.path().join(stays).exists(), "{stays} stays");
    }
}

#[test]
fn test_prune_old_versions_with_keep_one_leaves_only_the_current() {
    let root = tempfile::TempDir::new().unwrap();
    for v in ["20251201-000001", "20260101-000001"] {
        std::fs::create_dir_all(root.path().join(v)).unwrap();
    }
    assert_eq!(prune_old_versions(root.path(), "20260101-000001", 1), vec!["20251201-000001".to_string()]);
    assert!(root.path().join("20260101-000001").is_dir());
    // 0 never deletes the current version.
    assert!(prune_old_versions(root.path(), "20260101-000001", 0).is_empty());
    assert!(root.path().join("20260101-000001").is_dir());
}

// ── fallback to the newest complete version ─────────────────────────────

/// Mock the four tarballs and the SHA256SUMS of `version`; returns the mocks to keep alive.
async fn mock_complete_version(server: &mut mockito::ServerGuard, version: &str) -> Vec<mockito::Mock> {
    mock_complete_version_under(server, "", version).await
}

/// As [`mock_complete_version`], with every path under `prefix` (e.g. `/json-dumps`).
async fn mock_complete_version_under(server: &mut mockito::ServerGuard, prefix: &str, version: &str) -> Vec<mockito::Mock> {
    let mut mocks = Vec::new();
    let mut sha256_lines = String::new();
    for entity in &["artist", "label", "release-group", "release"] {
        let content = format!("{{\"id\":\"test-{entity}\"}}\n");
        let mut tar_data = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_data);
            let mut header = tar::Header::new_gnu();
            header.set_path(format!("{entity}/mbdump/{entity}")).unwrap();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, content.as_bytes()).unwrap();
            builder.finish().unwrap();
        }
        let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
        encoder.write_all(&tar_data).unwrap();
        let compressed = encoder.finish().unwrap();
        sha256_lines.push_str(&format!("{} *{entity}.tar.xz\n", hex::encode(sha2::Sha256::digest(&compressed))));
        mocks.push(
            server
                .mock("GET", format!("{prefix}/{version}/{entity}.tar.xz").as_str())
                .with_status(200)
                .with_body(compressed)
                .create_async()
                .await,
        );
    }
    mocks.push(
        server
            .mock("GET", format!("{prefix}/{version}/SHA256SUMS").as_str())
            .with_status(200)
            .with_body(sha256_lines)
            .create_async()
            .await,
    );
    mocks
}

#[tokio::test]
async fn test_download_latest_falls_back_when_newest_sha256sums_404() {
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());
    let index_html = r#"<a href="20260101-000001/">x</a><a href="20260105-000001/">x</a>"#;
    let _index = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;
    let _newer = server.mock("GET", "/20260105-000001/SHA256SUMS").with_status(404).create_async().await;
    let _older = mock_complete_version(&mut server, "20260101-000001").await;

    let result = MbDownloader::new(dir.path().to_path_buf(), base_url).download_latest().await.unwrap();

    assert!(matches!(&result, MbDownloadResult::Downloaded(v, _) if v == "20260101-000001"));
    assert!(dir.path().join("20260101-000001").join("artist.jsonl.xz").exists());
    assert!(!dir.path().join("20260105-000001").exists(), "the incomplete newer directory must not be created");
}

#[tokio::test]
async fn test_download_latest_falls_back_when_newest_lacks_a_tarball() {
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());
    let index_html = r#"<a href="20260101-000001/">x</a><a href="20260105-000001/">x</a>"#;
    let _index = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;
    let _newer = server
        .mock("GET", "/20260105-000001/SHA256SUMS")
        .with_status(200)
        .with_body("abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234 *label.tar.xz\n")
        .create_async()
        .await;
    let _older = mock_complete_version(&mut server, "20260101-000001").await;

    let result = MbDownloader::new(dir.path().to_path_buf(), base_url).download_latest().await.unwrap();

    assert_eq!(result.version(), "20260101-000001");
}

#[tokio::test]
async fn test_download_latest_fails_when_no_version_is_complete() {
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());
    let index_html = r#"<a href="20260101-000001/">x</a><a href="20260105-000001/">x</a>"#;
    let _index = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;
    let _a = server.mock("GET", "/20260105-000001/SHA256SUMS").with_status(404).create_async().await;
    let _b = server.mock("GET", "/20260101-000001/SHA256SUMS").with_status(404).create_async().await;

    let err = MbDownloader::new(dir.path().to_path_buf(), base_url).download_latest().await.unwrap_err().to_string();

    assert!(err.contains("No complete MusicBrainz dump version"), "{err}");
    assert!(err.contains("20260105-000001") && err.contains("20260101-000001"), "every skipped version is named: {err}");
}

#[tokio::test]
async fn test_download_latest_server_error_on_newest_does_not_fall_back() {
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());
    let index_html = r#"<a href="20260101-000001/">x</a><a href="20260105-000001/">x</a>"#;
    let _index = server.mock("GET", "/").with_status(200).with_body(index_html).create_async().await;
    let _newer = server.mock("GET", "/20260105-000001/SHA256SUMS").with_status(503).expect_at_least(1).create_async().await;
    // The older version is complete: reaching it would be the bug.
    let older = server.mock("GET", "/20260101-000001/SHA256SUMS").with_status(200).expect(0).create_async().await;

    let cfg = PoliteConfig {
        min_gap: std::time::Duration::from_millis(1),
        max_retry_after: std::time::Duration::from_millis(1),
        max_throttle_retries: 1,
        request_timeout: std::time::Duration::from_secs(5),
        read_timeout: std::time::Duration::from_secs(5),
    };
    let result = MbDownloader::new(dir.path().to_path_buf(), base_url).with_polite_config(cfg).download_latest().await;

    assert!(result.is_err(), "a 503 on the newest SHA256SUMS says nothing about the version and must fail the run");
    older.assert_async().await;
    assert!(!dir.path().join("20260101-000001").exists());
}

// ── dump base URL: the trailing slash is optional ───────────────────────

#[test]
fn test_dump_url_is_the_same_with_or_without_a_trailing_slash() {
    let dir = PathBuf::from("/unused");
    let bases = ["http://127.0.0.1:54224/json-dumps", "http://127.0.0.1:54224/json-dumps/", "http://127.0.0.1:54224/json-dumps//"];
    for base in bases {
        let downloader = MbDownloader::new(dir.clone(), base.to_string());
        assert_eq!(
            downloader.dump_url("20260101-000001/SHA256SUMS").unwrap(),
            "http://127.0.0.1:54224/json-dumps/20260101-000001/SHA256SUMS",
            "base {base:?}"
        );
        assert_eq!(
            downloader.dump_url("20260101-000001/artist.tar.xz").unwrap(),
            "http://127.0.0.1:54224/json-dumps/20260101-000001/artist.tar.xz",
            "base {base:?}"
        );
    }
}

#[test]
fn test_dump_url_keeps_a_bare_host_root() {
    let downloader = MbDownloader::new(PathBuf::from("/unused"), "http://127.0.0.1:54224".to_string());
    assert_eq!(downloader.dump_url("20260101-000001/SHA256SUMS").unwrap(), "http://127.0.0.1:54224/20260101-000001/SHA256SUMS");
}

#[tokio::test]
async fn test_download_latest_without_trailing_slash_requests_the_dump_paths() {
    // The reported scenario: MUSICBRAINZ_DUMP_URL=<host>/json-dumps. The index and every dump file
    // must be requested under /json-dumps/, never as /json-dumps20260101-000001/....
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/json-dumps", server.url());
    let index_html = r#"<a href="20260101-000001/">x</a>"#;
    let _index = server.mock("GET", "/json-dumps/").with_status(200).with_body(index_html).create_async().await;
    let mocks = mock_complete_version_under(&mut server, "/json-dumps", "20260101-000001").await;
    let misrouted = server.mock("GET", mockito::Matcher::Regex("^/json-dumps[0-9]".into())).with_status(404).expect(0).create_async().await;

    let result = MbDownloader::new(dir.path().to_path_buf(), base_url).download_latest().await.unwrap();

    assert!(matches!(&result, MbDownloadResult::Downloaded(v, _) if v == "20260101-000001"));
    assert!(dir.path().join("20260101-000001").join("artist.jsonl.xz").exists());
    misrouted.assert_async().await;
    drop(mocks);
}

#[tokio::test]
async fn test_download_latest_with_double_trailing_slash_requests_the_same_paths() {
    let dir = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/json-dumps//", server.url());
    let index_html = r#"<a href="20260101-000001/">x</a>"#;
    let _index = server.mock("GET", "/json-dumps/").with_status(200).with_body(index_html).create_async().await;
    let _mocks = mock_complete_version_under(&mut server, "/json-dumps", "20260101-000001").await;

    let result = MbDownloader::new(dir.path().to_path_buf(), base_url).download_latest().await.unwrap();

    assert_eq!(result.version(), "20260101-000001");
}
