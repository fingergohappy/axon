//! Moves large texts without getting in the way of the terminals. These share
//! the two threads of the runtime with every request, so nothing is read, hashed
//! or checked there, and all texts together have a fixed amount of memory.
use std::time::Duration;

use anyhow::{Context, Result};
use axum::{
    body::{Body, BodyDataStream, Bytes},
    http::{HeaderMap, header},
};
use futures_util::{Stream, StreamExt, stream};
use tokio::{
    sync::{Semaphore, SemaphorePermit, mpsc, oneshot},
    time::timeout,
};

use super::{bad, too_large};
use crate::rest::error;
use axon_proto::v1::ERR_BUSY;

const MIB: usize = 1 << 20;
/// Of all requests together, in MiB. The largest one takes 102.
static MEMORY: Semaphore = Semaphore::const_new(128);
/// How long a request waits for its turn.
const PATIENCE: Duration = Duration::from_secs(10);
/// Whoever does not go on for so long is gone.
pub(super) const STALL: Duration = Duration::from_secs(60);
/// Copied in some 50 µs.
const PIECE: usize = 256 << 10;

pub(super) type Permit = SemaphorePermit<'static>;

pub(super) async fn turn(line: &'static Semaphore, share: usize) -> Result<Permit> {
    match timeout(PATIENCE, line.acquire_many(share as u32)).await {
        Ok(permit) => Ok(permit?),
        Err(_) => Err(error(ERR_BUSY, "too many files at once, try again")),
    }
}

/// Memory for so many bytes, for as long as the permit lives.
pub(super) async fn room(bytes: usize) -> Result<Permit> {
    turn(&MEMORY, bytes.div_ceil(MIB).max(1)).await
}

/// Runs it on a thread of its own. Those of the runtime have a short slice of
/// the CPU, as the terminals use them.
pub(super) async fn apart<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    let (tell, told) = oneshot::channel();
    let run = move || {
        step_back();
        let _ = tell.send(f());
    };
    std::thread::Builder::new()
        .name("files".into())
        .spawn(run)?;
    told.await
        .map_err(|_| std::io::Error::other("the thread ended"))
        .context("cannot work on the file")
}

/// Everything that the user waits for goes first.
fn step_back() {
    #[cfg(target_os = "linux")]
    // SAFETY: 0 is this thread, and only its priority changes.
    unsafe {
        libc::setpriority(libc::PRIO_PROCESS, 0, 10);
    }
    #[cfg(target_os = "macos")]
    // SAFETY: only the class of this thread changes.
    unsafe {
        libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0);
    }
}

/// The whole body, and the memory for it. `share` tells how much its use takes
/// for a body of some length. What does not fit is not kept.
pub(super) async fn receive(
    headers: &HeaderMap,
    body: Body,
    limit: usize,
    share: impl Fn(usize) -> usize,
) -> Result<(Vec<u8>, Permit)> {
    let mut body = body.into_data_stream();
    let received = collect(headers, &mut body, limit, share).await;
    if received.is_err() {
        // Most clients only look at the answer after they have sent all.
        let _ = timeout(STALL, discard(body)).await;
    }
    received
}

async fn collect(
    headers: &HeaderMap,
    body: &mut BodyDataStream,
    limit: usize,
    share: impl Fn(usize) -> usize,
) -> Result<(Vec<u8>, Permit)> {
    let length = headers.get(header::CONTENT_LENGTH);
    let length = length.and_then(|v| v.to_str().ok()?.parse::<usize>().ok());
    if length.is_some_and(|length| length > limit) {
        return Err(too_large());
    }
    let permit = room(share(length.unwrap_or(limit))).await?;
    // Only what is filled takes memory.
    let mut text = Vec::with_capacity(length.unwrap_or(0));
    loop {
        let part = timeout(STALL, body.next()).await;
        let broken = || bad("the body is not complete");
        let Some(part) = part.map_err(|_| broken())? else {
            return Ok((text, permit));
        };
        let part = part.map_err(|_| broken())?;
        if text.len() + part.len() > limit {
            return Err(too_large());
        }
        text.extend_from_slice(&part);
    }
}

async fn discard(mut body: BodyDataStream) {
    let mut left = 64 * MIB;
    while let Some(Ok(part)) = body.next().await {
        let Some(rest) = left.checked_sub(part.len()) else {
            return;
        };
        left = rest;
    }
}

pub(super) fn pieces(mut text: Bytes) -> impl Stream<Item = Bytes> {
    stream::iter(std::iter::from_fn(move || {
        (!text.is_empty()).then(|| text.split_to(text.len().min(PIECE)))
    }))
}

/// Sends it, and keeps the memory until then. A client that takes nothing for a
/// while loses the connection, and does not keep others waiting.
pub(super) fn send(text: Bytes, mut permit: Permit) -> Body {
    // It was for the largest one.
    let share = text.len().div_ceil(MIB).max(1);
    drop(permit.split(permit.num_permits().saturating_sub(share)));
    if text.len() <= PIECE {
        return Body::from(text);
    }
    let (give, take) = mpsc::channel(1);
    tokio::spawn(async move {
        let _permit = permit;
        let mut pieces = std::pin::pin!(pieces(text));
        while let Some(piece) = pieces.next().await {
            // The length in the header tells that the rest is missing.
            if give.send_timeout(piece, STALL).await.is_err() {
                return;
            }
        }
    });
    Body::from_stream(stream::unfold(take, |mut take| async {
        let piece = take.recv().await?;
        Some((Ok::<_, std::convert::Infallible>(piece), take))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    /// Counts what is taken of a body of pieces of 1 MiB.
    fn body(pieces: usize) -> (Body, Arc<AtomicUsize>) {
        let taken = Arc::new(AtomicUsize::new(0));
        let count = taken.clone();
        let parts = stream::iter(0..pieces).map(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; MIB]))
        });
        (Body::from_stream(parts), taken)
    }

    #[tokio::test]
    async fn a_body_has_a_limit_also_without_a_length() {
        let none = HeaderMap::new();
        let (text, permit) = receive(&none, body(3).0, 3 * MIB, |n| n).await.unwrap();
        assert_eq!((text.len(), permit.num_permits()), (3 * MIB, 3));
        drop(permit);
        assert!(receive(&none, body(4).0, 3 * MIB, |n| n).await.is_err());
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_LENGTH, (4 * MIB).into());
        let refused = receive(&headers, body(4).0, 3 * MIB, |_| panic!("it takes memory"));
        assert_eq!(
            refused.await.unwrap_err().to_string(),
            "file exceeds 20 MiB"
        );
    }

    /// The memory of all is taken: the next one is not even read.
    #[tokio::test(start_paused = true)]
    async fn a_body_waits_for_memory() {
        static LINE: Semaphore = Semaphore::const_new(1);
        let first = turn(&LINE, 1).await.unwrap();
        let busy = turn(&LINE, 1).await.unwrap_err();
        assert_eq!(busy.to_string(), "too many files at once, try again");
        drop(first);
        assert!(turn(&LINE, 1).await.is_ok());

        let all = MEMORY.acquire_many(128).await.unwrap();
        let (body, taken) = body(1);
        let waiting =
            tokio::spawn(async move { receive(&HeaderMap::new(), body, MIB, |n| n).await.is_ok() });
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(taken.load(Ordering::SeqCst), 0);
        drop(all);
        assert!(waiting.await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_takes_nothing_frees_the_memory() {
        let text = Bytes::from(vec![b'x'; 20 * MIB]);
        let whole = send(text.clone(), room(20 * MIB).await.unwrap());
        let whole = axum::body::to_bytes(whole, usize::MAX).await.unwrap();
        assert!(whole == text);
        let slow = send(text, room(20 * MIB).await.unwrap());
        let mut slow = slow.into_data_stream();
        assert_eq!(slow.next().await.unwrap().unwrap().len(), PIECE);
        tokio::time::sleep(STALL * 2).await;
        // All of it is there again.
        drop(turn(&MEMORY, 100).await.unwrap());
        let mut rest = 0;
        while let Some(Ok(piece)) = slow.next().await {
            rest += piece.len();
        }
        assert!(rest < MIB, "{rest}");
    }
}
