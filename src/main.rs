use anyhow::{Context, Result, anyhow};
use chad_ops::kcp::KCP;
use chad_ops::protocol::{
    MAX_ATTACHMENT_BYTES, MAX_ATTACHMENTS, MAX_FEEDBACK_BODY_BYTES, ReleaseFile, ReleaseManifest,
    ReleaseTarget, Request, Response, hex_lower, is_png, is_safe_rel_path, is_safe_segment,
    read_frame, sha256_file, write_frame,
};
use chad_ops::{Connection, Transport};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_DATA_DIR: &str = "/var/lib/chad-ops";
const DEFAULT_LISTEN: &str = "100.91.37.121:47780";
const DEFAULT_MAX_ATTACHMENT_MB: u64 = 2048;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StoredFeedback {
    id: String,
    app: String,
    version: String,
    platform: String,
    created_at: u64,
    #[serde(default)]
    resolved: bool,
    #[serde(default)]
    attachments_pruned: bool,
    body: String,
    #[serde(default)]
    attachments: Vec<StoredAttachment>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StoredAttachment {
    filename: String,
    stored_file: String,
    size: u64,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("serve") => cmd_serve(&args[1..]),
        Some("publish") => cmd_publish(&args[1..]),
        Some("feedback") => cmd_feedback(&args[1..]),
        _ => {
            eprintln!(
                "Usage:\n  \
                 chad-ops serve [--listen HOST:PORT] [--data DIR] [--max-attachment-mb N]\n  \
                 chad-ops publish --app APP --version VER --target TARGET --entrypoint PATH [--data DIR] <SOURCE>\n  \
                 chad-ops feedback list [--data DIR] [--app APP] [--all]\n  \
                 chad-ops feedback resolve <ID> [--data DIR]"
            );
            std::process::exit(2);
        }
    }
}

fn cmd_serve(args: &[String]) -> Result<()> {
    let mut listen = DEFAULT_LISTEN.to_owned();
    let mut data_dir = PathBuf::from(DEFAULT_DATA_DIR);
    let mut max_attachment_mb = DEFAULT_MAX_ATTACHMENT_MB;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--listen" if i + 1 < args.len() => {
                listen = args[i + 1].clone();
                i += 2;
            }
            "--data" if i + 1 < args.len() => {
                data_dir = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--max-attachment-mb" if i + 1 < args.len() => {
                max_attachment_mb = args[i + 1].parse().context("invalid --max-attachment-mb")?;
                i += 2;
            }
            other => return Err(anyhow!("unknown flag: {other}")),
        }
    }
    fs::create_dir_all(data_dir.join("releases"))?;
    fs::create_dir_all(data_dir.join("feedback"))?;
    let data = Arc::new(data_dir);
    let max_attachment_bytes = max_attachment_mb * 1024 * 1024;

    // Minimal TCP HTTP GET listener on the same port so Android browsers can download APKs.
    let http_listener = TcpListener::bind(&listen)
        .with_context(|| format!("bind HTTP TCP listener on {listen}"))?;
    let http_data = data.clone();
    thread::Builder::new()
        .name("chad-ops-http".into())
        .spawn(move || {
            for stream in http_listener.incoming().flatten() {
                let d = http_data.clone();
                thread::spawn(move || {
                    let _ = handle_http_get(stream, &d);
                });
            }
        })?;

    let incoming = KCP
        .incoming(&listen)
        .with_context(|| format!("bind KCP UDP listener on {listen}"))?;
    eprintln!(
        "chad-ops listening on {listen} (UDP KCP+FEC + TCP HTTP), data={}",
        data.display()
    );
    for conn in incoming {
        match conn {
            Ok(conn) => {
                let d = data.clone();
                thread::spawn(move || {
                    if let Err(err) = handle_kcp_connection(conn, &d, max_attachment_bytes) {
                        eprintln!("kcp session error: {err:#}");
                    }
                });
            }
            Err(err) => eprintln!("kcp accept error: {err:#}"),
        }
    }
    Ok(())
}

fn handle_kcp_connection(
    Connection {
        mut reader,
        mut writer,
    }: Connection,
    data_dir: &Path,
    max_attachment_bytes: u64,
) -> Result<()> {
    let request: Request = read_frame(&mut reader)?;
    match request {
        Request::CheckLatest { app } => {
            if !is_safe_segment(&app) {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: "invalid app name".into(),
                    },
                );
            }
            let manifest_path = data_dir.join("releases").join(&app).join("latest.json");
            match fs::read_to_string(&manifest_path)
                .ok()
                .and_then(|s| serde_json::from_str::<ReleaseManifest>(&s).ok())
            {
                Some(manifest) => write_frame(&mut writer, &Response::Latest { manifest }),
                None => write_frame(
                    &mut writer,
                    &Response::Error {
                        message: format!("no releases published for {app}"),
                    },
                ),
            }
        }
        Request::FetchFile {
            app,
            target,
            path,
            offset,
            gzip,
        } => {
            if !is_safe_segment(&app) || !is_safe_segment(&target) || !is_safe_rel_path(&path) {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: "invalid release file path".into(),
                    },
                );
            }
            let raw_path = data_dir.join("releases").join(&app).join(&target).join(&path);
            let gz_path = PathBuf::from(format!("{}.gz", raw_path.display()));
            let (serve_path, serving_gzip) = if gzip && gz_path.exists() {
                (gz_path, true)
            } else if raw_path.exists() {
                (raw_path, false)
            } else {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: format!("file not found: {path}"),
                    },
                );
            };
            let mut file = fs::File::open(&serve_path)?;
            let total_size = file.metadata()?.len();
            if offset > total_size {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: "offset past EOF".into(),
                    },
                );
            }
            file.seek(SeekFrom::Start(offset))?;
            write_frame(
                &mut writer,
                &Response::FileStream {
                    total_size,
                    offset,
                    gzip: serving_gzip,
                },
            )?;
            let mut buf = [0u8; 64 * 1024];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                writer.write_all(&buf[..n])?;
            }
            writer.flush()?;
            Ok(())
        }
        Request::SubmitFeedback {
            app,
            version,
            platform,
            body,
            attachments,
        } => {
            if !is_safe_segment(&app) {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: "invalid app name".into(),
                    },
                );
            }
            let trimmed = body.trim();
            if trimmed.is_empty() && attachments.is_empty() {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: "feedback cannot be empty".into(),
                    },
                );
            }
            if body.len() > MAX_FEEDBACK_BODY_BYTES {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: "feedback text exceeds 16 KiB".into(),
                    },
                );
            }
            if attachments.len() > MAX_ATTACHMENTS {
                return write_frame(
                    &mut writer,
                    &Response::Error {
                        message: format!("at most {MAX_ATTACHMENTS} attachments allowed"),
                    },
                );
            }
            for att in &attachments {
                if att.size == 0 || att.size as usize > MAX_ATTACHMENT_BYTES {
                    return write_frame(
                        &mut writer,
                        &Response::Error {
                            message: "attachment size out of bounds".into(),
                        },
                    );
                }
            }

            let mut raw_attachments = Vec::with_capacity(attachments.len());
            for att in &attachments {
                let mut bytes = vec![0u8; att.size as usize];
                reader.read_exact(&mut bytes)?;
                if !is_png(&bytes) {
                    return write_frame(
                        &mut writer,
                        &Response::Error {
                            message: format!("attachment {} is not a valid PNG", att.filename),
                        },
                    );
                }
                raw_attachments.push((att.filename.clone(), bytes));
            }

            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let mut rand_bytes = [0u8; 4];
            let _ = getrandom::fill(&mut rand_bytes);
            let id = format!("{now}-{}", hex_lower(&rand_bytes));
            let app_dir = data_dir.join("feedback").join(&app);
            fs::create_dir_all(&app_dir)?;

            let mut stored_attachments = Vec::with_capacity(raw_attachments.len());
            for (idx, (filename, bytes)) in raw_attachments.into_iter().enumerate() {
                let stored_file = format!("{id}-{idx}.png");
                fs::write(app_dir.join(&stored_file), &bytes)?;
                stored_attachments.push(StoredAttachment {
                    filename,
                    stored_file,
                    size: bytes.len() as u64,
                });
            }

            let entry = StoredFeedback {
                id: id.clone(),
                app: app.clone(),
                version,
                platform,
                created_at: now,
                resolved: false,
                attachments_pruned: false,
                body: body.clone(),
                attachments: stored_attachments,
            };
            let json_path = app_dir.join(format!("{id}.json"));
            let tmp_path = app_dir.join(format!("{id}.json.tmp"));
            fs::write(&tmp_path, serde_json::to_vec_pretty(&entry)?)?;
            fs::rename(&tmp_path, &json_path)?;

            let _ = prune_resolved_attachments(&data_dir.join("feedback"), max_attachment_bytes);
            eprintln!(
                "[feedback] app={app} id={id} attachments={} body={:?}",
                entry.attachments.len(),
                trimmed
            );
            write_frame(&mut writer, &Response::FeedbackSaved { id })
        }
    }
}

/// Never deletes unresolved feedback. Only if total attachment storage exceeds
/// `max_bytes`, removes `.png` files belonging to the oldest resolved items first.
fn prune_resolved_attachments(feedback_root: &Path, max_bytes: u64) -> Result<()> {
    let mut items: Vec<(PathBuf, StoredFeedback)> = Vec::new();
    let mut total_attachment_bytes: u64 = 0;

    if let Ok(apps) = fs::read_dir(feedback_root) {
        for app_entry in apps.flatten() {
            if !app_entry.path().is_dir() {
                continue;
            }
            if let Ok(files) = fs::read_dir(app_entry.path()) {
                for f in files.flatten() {
                    let path = f.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("json")
                        && let Ok(raw) = fs::read_to_string(&path)
                        && let Ok(entry) = serde_json::from_str::<StoredFeedback>(&raw)
                    {
                        if !entry.attachments_pruned {
                            for att in &entry.attachments {
                                let att_path = app_entry.path().join(&att.stored_file);
                                if let Ok(meta) = fs::metadata(&att_path) {
                                    total_attachment_bytes =
                                        total_attachment_bytes.saturating_add(meta.len());
                                }
                            }
                        }
                        items.push((path, entry));
                    }
                }
            }
        }
    }

    if total_attachment_bytes <= max_bytes {
        return Ok(());
    }

    let mut resolved: Vec<(PathBuf, StoredFeedback)> = items
        .into_iter()
        .filter(|(_, e)| e.resolved && !e.attachments_pruned && !e.attachments.is_empty())
        .collect();
    resolved.sort_by_key(|(_, e)| e.created_at);

    for (json_path, mut entry) in resolved {
        if total_attachment_bytes <= max_bytes {
            break;
        }
        let dir = json_path.parent().unwrap_or(feedback_root);
        for att in &entry.attachments {
            let att_path = dir.join(&att.stored_file);
            if let Ok(meta) = fs::metadata(&att_path) {
                let len = meta.len();
                if fs::remove_file(&att_path).is_ok() {
                    total_attachment_bytes = total_attachment_bytes.saturating_sub(len);
                }
            }
        }
        entry.attachments_pruned = true;
        let tmp = json_path.with_extension("json.tmp");
        if fs::write(&tmp, serde_json::to_vec_pretty(&entry)?).is_ok() {
            let _ = fs::rename(&tmp, &json_path);
        }
    }
    Ok(())
}

fn handle_http_get(mut stream: std::net::TcpStream, data_dir: &Path) -> Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line)? == 0 {
        return Ok(());
    }
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("");
    // Drain request headers
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }
    if method != "GET" {
        stream.write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")?;
        return Ok(());
    }
    let path_only = raw_target.split('?').next().unwrap_or("");
    let Some(rest) = path_only.strip_prefix("/releases/") else {
        stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
        return Ok(());
    };
    let mut segs = rest.splitn(3, '/');
    let (Some(app), Some(target), Some(rel)) = (segs.next(), segs.next(), segs.next()) else {
        stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
        return Ok(());
    };
    if !is_safe_segment(app) || !is_safe_segment(target) || !is_safe_rel_path(rel) {
        stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")?;
        return Ok(());
    }
    let file_path = data_dir.join("releases").join(app).join(target).join(rel);
    let Ok(mut file) = fs::File::open(&file_path) else {
        stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
        return Ok(());
    };
    let len = file.metadata()?.len();
    let content_type = if rel.ends_with(".apk") {
        "application/vnd.android.package-archive"
    } else if rel.ends_with(".json") {
        "application/json"
    } else {
        "application/octet-stream"
    };
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
    )?;
    std::io::copy(&mut file, &mut stream)?;
    stream.flush()?;
    Ok(())
}

fn cmd_publish(args: &[String]) -> Result<()> {
    let mut data_dir = PathBuf::from(DEFAULT_DATA_DIR);
    let mut app = String::new();
    let mut version = String::new();
    let mut target = String::new();
    let mut entrypoint = String::new();
    let mut source: Option<PathBuf> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data" if i + 1 < args.len() => {
                data_dir = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--app" if i + 1 < args.len() => {
                app = args[i + 1].clone();
                i += 2;
            }
            "--version" if i + 1 < args.len() => {
                version = args[i + 1].clone();
                i += 2;
            }
            "--target" if i + 1 < args.len() => {
                target = args[i + 1].clone();
                i += 2;
            }
            "--entrypoint" if i + 1 < args.len() => {
                entrypoint = args[i + 1].clone();
                i += 2;
            }
            other if !other.starts_with("--") && source.is_none() => {
                source = Some(PathBuf::from(other));
                i += 1;
            }
            other => return Err(anyhow!("unexpected argument: {other}")),
        }
    }
    let source = source.ok_or_else(|| anyhow!("missing <SOURCE> file or directory"))?;
    if !is_safe_segment(&app) || !is_safe_segment(&target) || !is_safe_rel_path(&entrypoint) {
        return Err(anyhow!("invalid --app, --target, or --entrypoint"));
    }
    if version.trim().is_empty() {
        return Err(anyhow!("--version is required"));
    }

    let app_dir = data_dir.join("releases").join(&app);
    let target_dir = app_dir.join(&target);
    let staging_dir = app_dir.join(format!(".{target}.staging"));
    let _ = fs::remove_dir_all(&staging_dir);
    fs::create_dir_all(&staging_dir)?;

    let mut files = Vec::new();
    if source.is_file() {
        let dest = staging_dir.join(&entrypoint);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(&source, &dest)?;
        files.push(finalize_release_file(&staging_dir, &entrypoint, true)?);
    } else if source.is_dir() {
        collect_dir_files(&source, &source, &staging_dir, &entrypoint, &mut files)?;
        files.sort_by(|a, b| a.path.cmp(&b.path));
        if !files.iter().any(|f| f.path == entrypoint) {
            let _ = fs::remove_dir_all(&staging_dir);
            return Err(anyhow!(
                "entrypoint {entrypoint} not found inside {}",
                source.display()
            ));
        }
    } else {
        return Err(anyhow!("source does not exist: {}", source.display()));
    }

    let old_dir = app_dir.join(format!(".{target}.old"));
    let _ = fs::remove_dir_all(&old_dir);
    if target_dir.exists() {
        fs::rename(&target_dir, &old_dir)?;
    }
    fs::rename(&staging_dir, &target_dir)?;
    let _ = fs::remove_dir_all(&old_dir);

    let manifest_path = app_dir.join("latest.json");
    let mut manifest = fs::read_to_string(&manifest_path)
        .ok()
        .and_then(|s| serde_json::from_str::<ReleaseManifest>(&s).ok())
        .filter(|m| m.version == version)
        .unwrap_or_else(|| ReleaseManifest {
            version: version.clone(),
            targets: BTreeMap::new(),
        });
    manifest.version = version.clone();
    manifest.targets.insert(
        target.clone(),
        ReleaseTarget {
            entrypoint: entrypoint.clone(),
            files: files.clone(),
        },
    );
    let tmp = app_dir.join("latest.json.tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(&manifest)?)?;
    fs::rename(&tmp, &manifest_path)?;

    println!(
        "Published {app} v{version} [{target}]: {} file(s) -> {}",
        files.len(),
        target_dir.display()
    );
    Ok(())
}

fn collect_dir_files(
    root: &Path,
    dir: &Path,
    staging: &Path,
    entrypoint: &str,
    out: &mut Vec<ReleaseFile>,
) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_dir_files(root, &path, staging, entrypoint, out)?;
        } else if path.is_file() {
            let rel = path
                .strip_prefix(root)?
                .to_str()
                .ok_or_else(|| anyhow!("non-utf8 path: {}", path.display()))?
                .replace('\\', "/");
            if !is_safe_rel_path(&rel) {
                return Err(anyhow!("unsafe path in release dir: {rel}"));
            }
            let dest = staging.join(&rel);
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(&path, &dest)?;
            #[cfg(unix)]
            let is_exec = {
                use std::os::unix::fs::PermissionsExt;
                (fs::metadata(&path)?.permissions().mode() & 0o111) != 0 || rel == entrypoint
            };
            #[cfg(not(unix))]
            let is_exec = rel == entrypoint;
            out.push(finalize_release_file(staging, &rel, is_exec)?);
        }
    }
    Ok(())
}

fn finalize_release_file(root: &Path, rel: &str, executable: bool) -> Result<ReleaseFile> {
    let path = root.join(rel);
    let size = fs::metadata(&path)?.len();
    let sha256 = sha256_file(&path)?;

    let already_compressed = matches!(
        path.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase).as_deref(),
        Some("apk" | "png" | "jpg" | "jpeg" | "webp" | "ogg" | "mp3" | "zip" | "gz" | "zst")
    );
    let gz_size = if !already_compressed && size >= 1024 {
        let gz_path = PathBuf::from(format!("{}.gz", path.display()));
        let mut src = fs::File::open(&path)?;
        let gz_file = fs::File::create(&gz_path)?;
        let mut enc = GzEncoder::new(gz_file, Compression::default());
        std::io::copy(&mut src, &mut enc)?;
        enc.finish()?;
        let gz_len = fs::metadata(&gz_path)?.len();
        if gz_len * 100 < size * 95 {
            gz_len
        } else {
            let _ = fs::remove_file(&gz_path);
            0
        }
    } else {
        0
    };

    Ok(ReleaseFile {
        path: rel.to_owned(),
        sha256,
        size,
        gz_size,
        executable,
    })
}

fn cmd_feedback(args: &[String]) -> Result<()> {
    match args.first().map(String::as_str) {
        Some("list") => {
            let mut data_dir = PathBuf::from(DEFAULT_DATA_DIR);
            let mut filter_app: Option<String> = None;
            let mut show_all = false;
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--data" if i + 1 < args.len() => {
                        data_dir = PathBuf::from(&args[i + 1]);
                        i += 2;
                    }
                    "--app" if i + 1 < args.len() => {
                        filter_app = Some(args[i + 1].clone());
                        i += 2;
                    }
                    "--all" => {
                        show_all = true;
                        i += 1;
                    }
                    other => return Err(anyhow!("unknown flag: {other}")),
                }
            }
            let fb_root = data_dir.join("feedback");
            let mut entries = Vec::new();
            if let Ok(apps) = fs::read_dir(&fb_root) {
                for app_dir in apps.flatten() {
                    let app_name = app_dir.file_name().to_string_lossy().to_string();
                    if filter_app.as_deref().is_some_and(|a| a != app_name) {
                        continue;
                    }
                    if let Ok(files) = fs::read_dir(app_dir.path()) {
                        for f in files.flatten() {
                            let p = f.path();
                            if p.extension().and_then(|e| e.to_str()) == Some("json")
                                && let Ok(raw) = fs::read_to_string(&p)
                                && let Ok(entry) = serde_json::from_str::<StoredFeedback>(&raw)
                                && (show_all || !entry.resolved)
                            {
                                entries.push((app_dir.path(), entry));
                            }
                        }
                    }
                }
            }
            entries.sort_by_key(|(_, e)| std::cmp::Reverse(e.created_at));
            if entries.is_empty() {
                println!("No feedback items.");
            }
            for (dir, e) in entries {
                let status = if e.resolved { "RESOLVED" } else { "OPEN" };
                println!(
                    "[{status}] {}  app={} v{} ({})  attachments={}{}",
                    e.id,
                    e.app,
                    e.version,
                    e.platform,
                    e.attachments.len(),
                    if e.attachments_pruned { " (pruned)" } else { "" }
                );
                if !e.body.trim().is_empty() {
                    println!("  {}", e.body.trim().replace('\n', "\n  "));
                }
                if !e.attachments_pruned {
                    for att in &e.attachments {
                        println!("  file: {}", dir.join(&att.stored_file).display());
                    }
                }
            }
            Ok(())
        }
        Some("resolve") => {
            let id = args
                .get(1)
                .ok_or_else(|| anyhow!("missing feedback <ID>"))?;
            let mut data_dir = PathBuf::from(DEFAULT_DATA_DIR);
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--data" if i + 1 < args.len() => {
                        data_dir = PathBuf::from(&args[i + 1]);
                        i += 2;
                    }
                    other => return Err(anyhow!("unknown flag: {other}")),
                }
            }
            let fb_root = data_dir.join("feedback");
            let target_file = format!("{id}.json");
            if let Ok(apps) = fs::read_dir(&fb_root) {
                for app_dir in apps.flatten() {
                    let path = app_dir.path().join(&target_file);
                    if path.exists() {
                        let mut entry: StoredFeedback =
                            serde_json::from_str(&fs::read_to_string(&path)?)?;
                        entry.resolved = true;
                        let tmp = path.with_extension("json.tmp");
                        fs::write(&tmp, serde_json::to_vec_pretty(&entry)?)?;
                        fs::rename(&tmp, &path)?;
                        println!("Resolved {} ({})", entry.id, entry.app);
                        return Ok(());
                    }
                }
            }
            Err(anyhow!("feedback id not found: {id}"))
        }
        _ => Err(anyhow!("expected 'feedback list' or 'feedback resolve <ID>'")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chad_ops::feedback::{FeedbackAttachment, send_feedback_blocking};
    use chad_ops::protocol::current_target_key;
    use chad_ops::updater::{fetch_file_resumable, fetch_update};
    use std::net::UdpSocket;

    fn sample_png() -> Vec<u8> {
        let mut bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
        bytes.extend_from_slice(&13u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&16u32.to_be_bytes());
        bytes.extend_from_slice(&16u32.to_be_bytes());
        bytes.extend_from_slice(&[8, 6, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend(vec![0xABu8; 256]);
        bytes
    }

    #[test]
    fn kcp_multifile_publish_resumable_download_and_feedback_prune() {
        let root = std::env::temp_dir().join(format!(
            "chad-ops-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let src = root.join("src_bundle");
        fs::create_dir_all(src.join("assets")).unwrap();
        let exe_bytes = vec![0x42u8; 80_000];
        let asset_bytes = b"hello multi-file asset payload\n".repeat(400);
        fs::write(src.join("my-app"), &exe_bytes).unwrap();
        fs::write(src.join("assets/data.txt"), &asset_bytes).unwrap();

        let data_dir = root.join("data");
        let target = current_target_key().to_owned();
        cmd_publish(&[
            "--data".into(),
            data_dir.to_string_lossy().into(),
            "--app".into(),
            "demo".into(),
            "--version".into(),
            "0.2.0".into(),
            "--target".into(),
            target.clone(),
            "--entrypoint".into(),
            "my-app".into(),
            src.to_string_lossy().into(),
        ])
        .unwrap();

        let probe = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);

        let incoming = KCP.incoming(&addr).unwrap();
        let server_data = data_dir.clone();
        let _server = thread::spawn(move || {
            for conn in incoming.flatten() {
                let d = server_data.clone();
                thread::spawn(move || {
                    let _ = handle_kcp_connection(conn, &d, 500);
                });
            }
        });

        let avail = fetch_update(&addr, "demo", "0.1.0").expect("update available");
        assert_eq!(avail.version, "0.2.0");
        assert_eq!(avail.files.len(), 2);
        assert!(fetch_update(&addr, "demo", "0.2.0").is_none());

        // Pre-populate first 20 bytes of gzipped file to verify resumable offset download.
        let file_meta = avail.files.iter().find(|f| f.path == "my-app").unwrap();
        assert!(file_meta.gz_size > 0);
        let gz_src = fs::read(data_dir.join("releases/demo").join(&target).join("my-app.gz")).unwrap();
        let part = root.join("my-app.gz.part");
        fs::write(&part, &gz_src[..20]).unwrap();
        let mut progressed = 0u64;
        fetch_file_resumable(
            &addr,
            "demo",
            &target,
            "my-app",
            &part,
            file_meta.gz_size,
            true,
            &mut |n| progressed += n,
        )
        .unwrap();
        assert_eq!(progressed, file_meta.gz_size);
        assert_eq!(fs::read(&part).unwrap(), gz_src);

        // Submit two feedbacks with PNG attachments; resolve only the first; verify pruning
        // deletes only the resolved item's PNG and NEVER drops the unresolved item.
        let png = sample_png();
        let id1 = send_feedback_blocking(
            &addr,
            "demo",
            "0.2.0",
            "first bug",
            &[FeedbackAttachment {
                filename: "shot1.png".into(),
                png: png.clone(),
                width: 16,
                height: 16,
            }],
        )
        .unwrap();
        cmd_feedback(&[
            "resolve".into(),
            id1.clone(),
            "--data".into(),
            data_dir.to_string_lossy().into(),
        ])
        .unwrap();
        let id2 = send_feedback_blocking(
            &addr,
            "demo",
            "0.2.0",
            "second bug",
            &[FeedbackAttachment {
                filename: "shot2.png".into(),
                png: png.clone(),
                width: 16,
                height: 16,
            }],
        )
        .unwrap();

        let fb_dir = data_dir.join("feedback/demo");
        assert!(!fb_dir.join(format!("{id1}-0.png")).exists(), "resolved attachment pruned");
        assert!(fb_dir.join(format!("{id2}-0.png")).exists(), "unresolved attachment kept");

        let _ = fs::remove_dir_all(root);
    }
}
