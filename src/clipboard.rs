use crate::protocol::png_dimensions;

/// Read a PNG screenshot from the system clipboard if an image is present.
/// Returns `(png_bytes, width, height)`.
pub fn read_clipboard_png() -> Option<(Vec<u8>, u32, u32)> {
    #[cfg(target_os = "windows")]
    {
        if let Some(png) = read_windows_png_format()
            && let Some((w, h)) = png_dimensions(&png)
        {
            return Some((png, w, h));
        }
    }

    #[cfg(not(target_os = "android"))]
    {
        if let Ok(mut cb) = arboard::Clipboard::new()
            && let Ok(img) = cb.get_image()
            && img.width > 0
            && img.height > 0
            && let Some(png) = encode_rgba_png(img.width as u32, img.height as u32, &img.bytes)
        {
            return Some((png, img.width as u32, img.height as u32));
        }
    }

    #[cfg(all(unix, not(any(target_os = "macos", target_os = "android"))))]
    {
        let try_cmd = |prog: &str, args: &[&str]| -> Option<(Vec<u8>, u32, u32)> {
            let out = std::process::Command::new(prog).args(args).output().ok()?;
            if !out.status.success() {
                return None;
            }
            let (w, h) = png_dimensions(&out.stdout)?;
            Some((out.stdout, w, h))
        };
        if std::env::var_os("WAYLAND_DISPLAY").is_some()
            && let Some(img) = try_cmd("wl-paste", &["--type", "image/png"])
        {
            return Some(img);
        }
        if let Some(img) = try_cmd("xclip", &["-o", "-selection", "clipboard", "-t", "image/png"]) {
            return Some(img);
        }
    }

    let _ = png_dimensions;
    None
}

#[cfg(not(target_os = "android"))]
fn encode_rgba_png(width: u32, height: u32, rgba: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut enc = png::Encoder::new(&mut out, width, height);
    enc.set_color(png::ColorType::Rgba);
    enc.set_depth(png::BitDepth::Eight);
    let mut writer = enc.write_header().ok()?;
    writer.write_image_data(rgba).ok()?;
    drop(writer);
    Some(out)
}

#[cfg(target_os = "windows")]
fn read_windows_png_format() -> Option<Vec<u8>> {
    use windows_sys::Win32::System::DataExchange::{
        CloseClipboard, GetClipboardData, OpenClipboard, RegisterClipboardFormatW,
    };
    use windows_sys::Win32::System::Memory::{GlobalLock, GlobalSize, GlobalUnlock};

    unsafe {
        if OpenClipboard(std::ptr::null_mut()) == 0 {
            return None;
        }
        let png_name: [u16; 4] = [b'P' as u16, b'N' as u16, b'G' as u16, 0];
        let fmt = RegisterClipboardFormatW(png_name.as_ptr());
        let mut result = None;
        if fmt != 0 {
            let handle = GetClipboardData(fmt);
            if !handle.is_null() {
                let size = GlobalSize(handle);
                let ptr = GlobalLock(handle) as *const u8;
                if !ptr.is_null() && size > 24 {
                    result = Some(std::slice::from_raw_parts(ptr, size).to_vec());
                }
                if !ptr.is_null() {
                    GlobalUnlock(handle);
                }
            }
        }
        CloseClipboard();
        result
    }
}
