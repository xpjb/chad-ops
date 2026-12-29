use crate::Transport;
use crate::kcp::KCP;
#[cfg(not(target_os = "android"))]
use crate::protocol::{hex_lower, sha256_file};
use crate::protocol::{
    ReleaseFile, Request, Response, current_target_key, is_newer_version, is_safe_rel_path,
    read_frame, write_frame,
};
#[cfg(not(target_os = "android"))]
use flate2::read::GzDecoder;
#[cfg(not(target_os = "android"))]
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
#[cfg(not(target_os = "android"))]
use std::path::PathBuf;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

pub type Wake = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Debug)]
pub struct UpdateAvailable {
    pub version: String,
    pub target: String,
    pub entrypoint: String,
    pub files: Vec<ReleaseFile>,
    pub can_self_replace: bool,
    pub http_url: String,
}

#[derive(Clone, Debug, Default)]
pub enum UpdateState {
    #[default]
    Idle,
    Available(UpdateAvailable),
    Downloading {
        version: String,
        pct: u8,
    },
}

enum UpdateEvent {
    CheckDone {
        found: Option<UpdateAvailable>,
        manual: bool,
    },
    #[cfg(not(target_os = "android"))]
    Progress {
        version: String,
        pct: u8,
    },
    #[cfg(not(target_os = "android"))]
    Failed {
        info: UpdateAvailable,
        message: String,
    },
}

#[cfg(not(target_os = "android"))]
fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_else(|| std::ffi::OsString::from("app"));
    name.push(suffix);
    path.with_file_name(name)
}

#[cfg(not(target_os = "android"))]
pub fn cleanup_old_binaries() {
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    for suffix in [".old", ".new", ".new.part", ".new.gz.part"] {
        let _ = std::fs::remove_file(sidecar_path(&exe, suffix));
    }
}

#[cfg(target_os = "android")]
pub fn cleanup_old_binaries() {}

pub fn fetch_update(
    server: &str,
    app: &str,
    current_version: &str,
) -> Option<UpdateAvailable> {
    let mut conn = KCP.connect(server).ok()?;
    write_frame(
        &mut conn.writer,
        &Request::CheckLatest {
            app: app.to_owned(),
        },
    )
    .ok()?;
    let Response::Latest { manifest } = read_frame::<Response>(&mut conn.reader).ok()? else {
        return None;
    };
    if !is_newer_version(current_version, &manifest.version) {
        return None;
    }
    let target_key = current_target_key().to_owned();
    let target = manifest.targets.get(&target_key)?;
    if target.files.is_empty()
        || !target.files.iter().all(|f| is_safe_rel_path(&f.path))
    {
        return None;
    }

    #[cfg(not(target_os = "android"))]
    let can_self_replace = std::env::current_exe().ok().is_some_and(|exe| {
        let probe = sidecar_path(&exe, ".probe");
        let ok = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&probe)
            .is_ok();
        let _ = std::fs::remove_file(&probe);
        ok
    });
    #[cfg(target_os = "android")]
    let can_self_replace = false;

    let http_url = format!(
        "http://{server}/releases/{app}/{target_key}/{}",
        target.entrypoint
    );

    Some(UpdateAvailable {
        version: manifest.version,
        target: target_key,
        entrypoint: target.entrypoint.clone(),
        files: target.files.clone(),
        can_self_replace,
        http_url,
    })
}

pub struct Updater {
    server: String,
    app: String,
    current_version: String,
    wake: Wake,
    state: UpdateState,
    checking: bool,
    last_check: Option<Instant>,
    ev_tx: mpsc::Sender<UpdateEvent>,
    ev_rx: mpsc::Receiver<UpdateEvent>,
}

impl Updater {
    pub fn new(
        server: impl Into<String>,
        app: impl Into<String>,
        current_version: impl Into<String>,
        wake: Wake,
    ) -> Self {
        let server = server.into();
        let app = app.into();
        let current_version = current_version.into();
        let (ev_tx, ev_rx) = mpsc::channel();
        #[cfg(not(target_os = "android"))]
        if !server.is_empty() {
            let bg_server = server.clone();
            let bg_app = app.clone();
            let bg_ver = current_version.clone();
            let bg_tx = ev_tx.clone();
            let bg_wake = wake.clone();
            let _ = std::thread::Builder::new()
                .name("chad-ops-update-watch".into())
                .spawn(move || loop {
                    std::thread::sleep(Duration::from_secs(300));
                    if let Some(info) = fetch_update(&bg_server, &bg_app, &bg_ver) {
                        let _ = bg_tx.send(UpdateEvent::CheckDone {
                            found: Some(info),
                            manual: false,
                        });
                        bg_wake();
                        break;
                    }
                });
        }
        Self {
            server,
            app,
            current_version,
            wake,
            state: UpdateState::Idle,
            checking: false,
            last_check: None,
            ev_tx,
            ev_rx,
        }
    }

    pub fn state(&self) -> &UpdateState {
        &self.state
    }

    pub fn check_now(&mut self) {
        self.start_check(false);
    }

    pub fn check_manual(&mut self) {
        self.start_check(true);
    }

    pub fn check_if_stale(&mut self, min_age_secs: u64) {
        if self
            .last_check
            .is_some_and(|t| t.elapsed() < Duration::from_secs(min_age_secs))
        {
            return;
        }
        self.start_check(false);
    }

    fn start_check(&mut self, manual: bool) {
        if self.server.is_empty() || self.checking || !matches!(self.state, UpdateState::Idle) {
            return;
        }
        self.checking = true;
        self.last_check = Some(Instant::now());
        let server = self.server.clone();
        let app = self.app.clone();
        let current_version = self.current_version.clone();
        let tx = self.ev_tx.clone();
        let wake = self.wake.clone();
        let _ = std::thread::Builder::new()
            .name("chad-ops-update-check".into())
            .spawn(move || {
                let found = fetch_update(&server, &app, &current_version);
                let _ = tx.send(UpdateEvent::CheckDone { found, manual });
                wake();
            });
    }

    pub fn trigger(&mut self) -> Option<String> {
        let UpdateState::Available(info) = self.state.clone() else {
            return None;
        };
        #[cfg(target_os = "android")]
        {
            return Some(format!("Update v{}: {}", info.version, info.http_url));
        }
        #[cfg(not(target_os = "android"))]
        {
            if !info.can_self_replace {
                return Some(format!("App folder read-only — fetch {}", info.http_url));
            }
            self.state = UpdateState::Downloading {
                version: info.version.clone(),
                pct: 0,
            };
            let server = self.server.clone();
            let app = self.app.clone();
            let tx = self.ev_tx.clone();
            let wake = self.wake.clone();
            let _ = std::thread::Builder::new()
                .name("chad-ops-update-install".into())
                .spawn(move || {
                    let run = || -> Result<(), String> {
                        let exe = std::env::current_exe()
                            .map_err(|e| format!("locate executable: {e}"))?;
                        let install_dir = exe
                            .parent()
                            .ok_or_else(|| "executable has no parent directory".to_owned())?
                            .to_path_buf();

                        let mut pending: Vec<(ReleaseFile, PathBuf, bool)> = Vec::new();
                        let mut total_wire: u64 = 0;
                        let single_file = info.files.len() == 1;
                        for file in &info.files {
                            if !is_safe_rel_path(&file.path) {
                                return Err(format!("unsafe manifest path: {}", file.path));
                            }
                            let is_entry = single_file || file.path == info.entrypoint;
                            let dest = if is_entry {
                                exe.clone()
                            } else {
                                install_dir.join(&file.path)
                            };
                            if sha256_file(&dest)
                                .ok()
                                .is_some_and(|got| got.eq_ignore_ascii_case(&file.sha256))
                            {
                                continue;
                            }
                            let wire = if file.gz_size > 0 {
                                file.gz_size
                            } else {
                                file.size
                            };
                            total_wire = total_wire.saturating_add(wire);
                            pending.push((file.clone(), dest, is_entry));
                        }

                        let mut staged: Vec<(PathBuf, PathBuf, bool, bool)> = Vec::new();
                        let mut received_total: u64 = 0;
                        let mut last_pct: u8 = 0;

                        for (file, dest, is_entry) in pending {
                            if let Some(parent) = dest.parent() {
                                std::fs::create_dir_all(parent)
                                    .map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
                            }
                            let staged_path = sidecar_path(&dest, ".new");
                            let use_gzip = file.gz_size > 0;
                            let wire_size = if use_gzip { file.gz_size } else { file.size };
                            let part_path = sidecar_path(
                                &dest,
                                if use_gzip { ".new.gz.part" } else { ".new.part" },
                            );

                            let mut on_bytes = |delta: u64| {
                                received_total = received_total.saturating_add(delta);
                                if total_wire > 0 {
                                    let pct = ((received_total * 100) / total_wire).min(99) as u8;
                                    if pct >= last_pct.saturating_add(2) {
                                        last_pct = pct;
                                        let _ = tx.send(UpdateEvent::Progress {
                                            version: info.version.clone(),
                                            pct,
                                        });
                                        wake();
                                    }
                                }
                            };

                            if let Err(err) = fetch_file_resumable(
                                &server,
                                &app,
                                &info.target,
                                &file.path,
                                &part_path,
                                wire_size,
                                use_gzip,
                                &mut on_bytes,
                            ) {
                                for (s, _, _, _) in &staged {
                                    let _ = std::fs::remove_file(s);
                                }
                                return Err(err);
                            }

                            let verify_res = if use_gzip {
                                let gz_file = std::fs::File::open(&part_path)
                                    .map_err(|e| format!("open {}: {e}", part_path.display()))?;
                                let mut dec = GzDecoder::new(gz_file);
                                let mut out = std::fs::File::create(&staged_path)
                                    .map_err(|e| format!("create {}: {e}", staged_path.display()))?;
                                let mut hasher = Sha256::new();
                                let mut buf = [0u8; 64 * 1024];
                                loop {
                                    let n = dec
                                        .read(&mut buf)
                                        .map_err(|e| format!("gunzip {}: {e}", file.path))?;
                                    if n == 0 {
                                        break;
                                    }
                                    out.write_all(&buf[..n])
                                        .map_err(|e| format!("write {}: {e}", staged_path.display()))?;
                                    hasher.update(&buf[..n]);
                                }
                                out.flush().map_err(|e| format!("flush: {e}"))?;
                                drop(out);
                                let _ = std::fs::remove_file(&part_path);
                                Ok(hex_lower(&hasher.finalize()))
                            } else {
                                let got = sha256_file(&part_path)
                                    .map_err(|e| format!("hash {}: {e}", part_path.display()))?;
                                std::fs::rename(&part_path, &staged_path)
                                    .map_err(|e| format!("stage {}: {e}", staged_path.display()))?;
                                Ok(got)
                            };

                            match verify_res {
                                Ok(got) if got.eq_ignore_ascii_case(&file.sha256) => {
                                    staged.push((staged_path, dest, is_entry, file.executable));
                                }
                                Ok(_) => {
                                    let _ = std::fs::remove_file(&staged_path);
                                    for (s, _, _, _) in &staged {
                                        let _ = std::fs::remove_file(s);
                                    }
                                    return Err(format!("checksum mismatch on {}", file.path));
                                }
                                Err(err) => {
                                    let _ = std::fs::remove_file(&part_path);
                                    let _ = std::fs::remove_file(&staged_path);
                                    for (s, _, _, _) in &staged {
                                        let _ = std::fs::remove_file(s);
                                    }
                                    return Err(err);
                                }
                            }
                        }

                        // Apply non-entrypoint files first, then swap the running executable last.
                        for (staged_path, dest, is_entry, executable) in &staged {
                            if *is_entry {
                                continue;
                            }
                            #[cfg(unix)]
                            if *executable {
                                use std::os::unix::fs::PermissionsExt;
                                let _ = std::fs::set_permissions(
                                    staged_path,
                                    std::fs::Permissions::from_mode(0o755),
                                );
                            }
                            #[cfg(not(unix))]
                            let _ = executable;
                            std::fs::rename(staged_path, dest)
                                .map_err(|e| format!("replace {}: {e}", dest.display()))?;
                        }

                        for (staged_path, dest, is_entry, _) in &staged {
                            if !*is_entry {
                                continue;
                            }
                            #[cfg(unix)]
                            {
                                use std::os::unix::fs::PermissionsExt;
                                let _ = std::fs::set_permissions(
                                    staged_path,
                                    std::fs::Permissions::from_mode(0o755),
                                );
                                std::fs::rename(staged_path, dest)
                                    .map_err(|e| format!("replace executable: {e}"))?;
                            }
                            #[cfg(windows)]
                            {
                                let old_path = sidecar_path(dest, ".old");
                                let _ = std::fs::remove_file(&old_path);
                                std::fs::rename(dest, &old_path)
                                    .map_err(|e| format!("stage old executable: {e}"))?;
                                if let Err(e) = std::fs::rename(staged_path, dest) {
                                    let _ = std::fs::rename(&old_path, dest);
                                    return Err(format!("install new executable: {e}"));
                                }
                            }
                        }

                        std::process::Command::new(&exe)
                            .spawn()
                            .map_err(|e| format!("updated, but relaunch failed: {e}"))?;
                        std::process::exit(0);
                    };

                    if let Err(message) = run() {
                        let _ = tx.send(UpdateEvent::Failed { info, message });
                        wake();
                    }
                });
            None
        }
    }

    pub fn poll(&mut self) -> (bool, Option<String>) {
        let mut changed = false;
        let mut toast = None;
        while let Ok(ev) = self.ev_rx.try_recv() {
            changed = true;
            match ev {
                UpdateEvent::CheckDone { found, manual } => {
                    self.checking = false;
                    if let Some(info) = found {
                        self.state = UpdateState::Available(info);
                    } else if manual {
                        toast = Some(format!("up to date (v{})", self.current_version));
                    }
                }
                #[cfg(not(target_os = "android"))]
                UpdateEvent::Progress { version, pct } => {
                    self.state = UpdateState::Downloading { version, pct };
                }
                #[cfg(not(target_os = "android"))]
                UpdateEvent::Failed { info, message } => {
                    self.state = UpdateState::Available(info);
                    toast = Some(message);
                }
            }
        }
        (changed, toast)
    }
}

pub fn fetch_file_resumable(
    server: &str,
    app: &str,
    target: &str,
    rel_path: &str,
    part_path: &Path,
    expected_wire_size: u64,
    gzip: bool,
    on_bytes: &mut dyn FnMut(u64),
) -> Result<(), String> {
    let mut offset = std::fs::metadata(part_path).map(|m| m.len()).unwrap_or(0);
    if offset > expected_wire_size {
        let _ = std::fs::remove_file(part_path);
        offset = 0;
    } else if offset > 0 {
        on_bytes(offset);
    }

    let mut attempts = 0u32;
    while offset < expected_wire_size {
        attempts += 1;
        let mut conn = KCP
            .connect(server)
            .map_err(|e| format!("connect {server}: {e}"))?;
        write_frame(
            &mut conn.writer,
            &Request::FetchFile {
                app: app.to_owned(),
                target: target.to_owned(),
                path: rel_path.to_owned(),
                offset,
                gzip,
            },
        )
        .map_err(|e| format!("request {rel_path}: {e}"))?;

        let response = read_frame::<Response>(&mut conn.reader)
            .map_err(|e| format!("response {rel_path}: {e}"))?;
        let (total_size, stream_offset) = match response {
            Response::FileStream {
                total_size,
                offset: off,
                ..
            } => (total_size, off),
            Response::Error { message } => return Err(message),
            _ => return Err("unexpected server response".into()),
        };
        if total_size != expected_wire_size || stream_offset != offset {
            let _ = std::fs::remove_file(part_path);
            return Err("file size changed during download — retry".into());
        }

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .append(offset > 0)
            .truncate(offset == 0)
            .open(part_path)
            .map_err(|e| format!("open {}: {e}", part_path.display()))?;

        let mut buf = [0u8; 64 * 1024];
        let mut stalled = false;
        while offset < expected_wire_size {
            let want = ((expected_wire_size - offset) as usize).min(buf.len());
            match conn.reader.read(&mut buf[..want]) {
                Ok(0) => {
                    stalled = true;
                    break;
                }
                Ok(n) => {
                    file.write_all(&buf[..n])
                        .map_err(|e| format!("write {}: {e}", part_path.display()))?;
                    offset += n as u64;
                    on_bytes(n as u64);
                }
                Err(_) => {
                    stalled = true;
                    break;
                }
            }
        }
        let _ = file.flush();
        if !stalled {
            break;
        }
        if attempts >= 5 {
            return Err(format!("download of {rel_path} interrupted after {attempts} attempts"));
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    Ok(())
}
