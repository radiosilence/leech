//! `leech serve --stdio`: the far end of a transfer, speaking the control
//! protocol on stdin and stdout. It stops whatever it was doing when stdin
//! closes, which is how a dropped SSH connection reaches it; part files stay
//! behind for the next attempt to resume from.

use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::proto::{ClientMsg, HELLO, PROTOCOL, ServerMsg};
use crate::worker::Worker;

/// The first line written, before any protocol message.
pub fn hello_line() -> String {
    format!(
        "{HELLO} {PROTOCOL} {} {} {}",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH
    )
}

pub async fn stdio() -> anyhow::Result<()> {
    let (events_tx, mut events) = mpsc::unbounded_channel();
    let worker = Arc::new(Worker::new(events_tx)?);
    let (out_tx, mut out) = mpsc::unbounded_channel::<ServerMsg>();

    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        let mut buf = format!("{}\n", hello_line()).into_bytes();
        loop {
            stdout.write_all(&buf).await?;
            stdout.flush().await?;
            buf.clear();
            let first = tokio::select! {
                m = out.recv() => m,
                Some(e) = events.recv() => Some(ServerMsg { event: Some(e), ..ServerMsg::default() }),
            };
            let Some(first) = first else { break };
            serde_json::to_writer(&mut buf, &first)?;
            buf.push(b'\n');
            // Whatever else is ready goes in the same write.
            while buf.len() < 1 << 16 {
                let next = match out.try_recv() {
                    Ok(m) => m,
                    Err(_) => match events.try_recv() {
                        Ok(e) => ServerMsg {
                            event: Some(e),
                            ..ServerMsg::default()
                        },
                        Err(_) => break,
                    },
                };
                serde_json::to_writer(&mut buf, &next)?;
                buf.push(b'\n');
            }
        }
        anyhow::Ok(())
    });

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let msg: ClientMsg = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(e) => {
                let id = serde_json::from_str::<serde_json::Value>(&line)
                    .ok()
                    .and_then(|v| v.get("id")?.as_u64());
                let _ = out_tx.send(ServerMsg {
                    id,
                    err: Some(format!("bad request: {e}")),
                    ..ServerMsg::default()
                });
                continue;
            }
        };
        let (worker, out) = (worker.clone(), out_tx.clone());
        tokio::spawn(async move {
            let reply = match worker.handle(msg.req).await {
                Ok(v) => ServerMsg {
                    id: Some(msg.id),
                    ok: Some(v),
                    ..ServerMsg::default()
                },
                Err(e) => ServerMsg {
                    id: Some(msg.id),
                    err: Some(format!("{e:#}")),
                    ..ServerMsg::default()
                },
            };
            let _ = out.send(reply);
        });
    }
    worker.stop().await;
    drop(out_tx);
    writer.abort();
    Ok(())
}
