use crate::Transport;
use crate::kcp::KCP;
use crate::protocol::{
    AttachmentHeader, Request, Response, current_target_key, read_frame, write_frame,
};
use crate::updater::Wake;
use std::io::Write;
use std::sync::mpsc;

#[derive(Clone, Debug)]
pub struct FeedbackAttachment {
    pub filename: String,
    pub png: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

pub fn send_feedback_blocking(
    server: &str,
    app: &str,
    version: &str,
    body: &str,
    attachments: &[FeedbackAttachment],
) -> Result<String, String> {
    let mut conn = KCP
        .connect(server)
        .map_err(|e| format!("connect {server}: {e}"))?;
    let headers = attachments
        .iter()
        .map(|a| AttachmentHeader {
            filename: a.filename.clone(),
            size: a.png.len() as u64,
        })
        .collect();
    write_frame(
        &mut conn.writer,
        &Request::SubmitFeedback {
            app: app.to_owned(),
            version: version.to_owned(),
            platform: current_target_key().to_owned(),
            body: body.to_owned(),
            attachments: headers,
        },
    )
    .map_err(|e| format!("send feedback header: {e}"))?;

    for att in attachments {
        conn.writer
            .write_all(&att.png)
            .map_err(|e| format!("send attachment {}: {e}", att.filename))?;
    }
    conn.writer
        .flush()
        .map_err(|e| format!("flush feedback: {e}"))?;

    match read_frame::<Response>(&mut conn.reader)
        .map_err(|e| format!("feedback response: {e}"))?
    {
        Response::FeedbackSaved { id } => Ok(id),
        Response::Error { message } => Err(message),
        _ => Err("unexpected feedback response".into()),
    }
}

pub struct FeedbackSender {
    busy: bool,
    tx: mpsc::Sender<Result<String, String>>,
    rx: mpsc::Receiver<Result<String, String>>,
}

impl FeedbackSender {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel();
        Self { busy: false, tx, rx }
    }

    pub fn is_busy(&self) -> bool {
        self.busy
    }

    pub fn submit(
        &mut self,
        server: String,
        app: String,
        version: String,
        body: String,
        attachments: Vec<FeedbackAttachment>,
        wake: Wake,
    ) {
        if self.busy {
            return;
        }
        self.busy = true;
        let tx = self.tx.clone();
        let _ = std::thread::Builder::new()
            .name("chad-ops-feedback".into())
            .spawn(move || {
                let res = send_feedback_blocking(&server, &app, &version, &body, &attachments);
                let _ = tx.send(res);
                wake();
            });
    }

    pub fn poll(&mut self) -> Option<Result<String, String>> {
        let res = self.rx.try_recv().ok()?;
        self.busy = false;
        Some(res)
    }
}

impl Default for FeedbackSender {
    fn default() -> Self {
        Self::new()
    }
}
