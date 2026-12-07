use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::{SinkExt, Stream};
use hyper::body::{Body, Frame, SizeHint};
use std::ops::ControlFlow;
use std::{
    error::Error as StdError,
    mem,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::{Context, Poll},
};
// === RequestBody ===

pub struct RequestBody(Inner);

enum Inner {
    Full(Bytes),
    Multipart(reqwest::Body),
    Chunked {
        receiver: mpsc::Receiver<Message>,
        upload: Option<Arc<RequestUpload>>,
    },
}

enum Message {
    Chunk(Bytes),
    Abort,
}

const UPLOAD_PENDING: u8 = 0;
const UPLOAD_STARTED: u8 = 1;
const UPLOAD_CANCELLED: u8 = 2;

/// The first nonempty body frame and the caller's decision to cancel compete for the same state.
/// No other data is shared through this state.
#[derive(Default)]
pub(crate) struct RequestUpload(AtomicU8);

impl RequestUpload {
    fn start(&self) -> bool {
        self.0
            .compare_exchange(
                UPLOAD_PENDING,
                UPLOAD_STARTED,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    pub(crate) fn started_or_cancel(&self) -> bool {
        self.0.compare_exchange(
            UPLOAD_PENDING,
            UPLOAD_CANCELLED,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) == Err(UPLOAD_STARTED)
    }
}

impl RequestBody {
    pub(crate) fn full(content: impl Into<Bytes>) -> Self {
        Self(Inner::Full(content.into()))
    }

    pub(crate) fn multipart(body: reqwest::Body) -> Self {
        Self(Inner::Multipart(body))
    }

    pub(crate) fn chunked(upload: Option<Arc<RequestUpload>>) -> (ChunkSender, Self) {
        let (tx, rx) = mpsc::channel(0); // each sender gets a guaranteed slot
        (
            ChunkSender(tx),
            Self(Inner::Chunked {
                receiver: rx,
                upload,
            }),
        )
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let inner = &mut self.get_mut().0;
        match inner {
            Inner::Full(bytes) if bytes.is_empty() => Poll::Ready(None),
            Inner::Full(bytes) => Poll::Ready(Some(Ok(Frame::data(mem::take(bytes))))),
            Inner::Multipart(body) => Pin::new(body).poll_frame(cx).map_err(Into::into),
            Inner::Chunked { receiver, upload } => match Pin::new(receiver).poll_next(cx) {
                Poll::Ready(Some(Message::Chunk(bytes))) => {
                    if !bytes.is_empty()
                        && let Some(upload) = upload.take()
                        && !upload.start()
                    {
                        *inner = Inner::Full(Bytes::new());
                        return Poll::Ready(Some(Err("insert cancelled before upload".into())));
                    }
                    Poll::Ready(Some(Ok(Frame::data(bytes))))
                }
                Poll::Ready(Some(Message::Abort)) => Poll::Ready(Some(Err("aborted".into()))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.0 {
            Inner::Full(bytes) => bytes.is_empty(),
            Inner::Multipart(body) => body.is_end_stream(),
            Inner::Chunked { .. } => false, // default `Body::is_end_stream()`
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.0 {
            Inner::Full(bytes) => SizeHint::with_exact(bytes.len() as u64),
            Inner::Multipart(body) => body.size_hint(),
            Inner::Chunked { .. } => SizeHint::default(), // default `Body::size_hint()`
        }
    }
}

// === ChunkSender ===

pub(crate) struct ChunkSender(mpsc::Sender<Message>);

impl ChunkSender {
    #[allow(dead_code)] // YAGNI?
    pub(crate) async fn send(&mut self, chunk: Bytes) -> bool {
        self.0.send(Message::Chunk(chunk)).await.is_ok()
    }

    #[inline(always)]
    pub(crate) fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        self.0.poll_ready(cx).map(|res| res.is_ok())
    }

    #[inline(always)]
    pub(crate) fn try_send(
        &mut self,
        chunk: Bytes,
    ) -> ControlFlow<Result<(), &'static str>, Bytes> {
        self.0.try_send(Message::Chunk(chunk)).map_or_else(
            |e| {
                if e.is_full() {
                    let Message::Chunk(bytes) = e.into_inner() else {
                        unreachable!()
                    };

                    ControlFlow::Continue(bytes)
                } else {
                    ControlFlow::Break(Err("channel closed"))
                }
            },
            |()| ControlFlow::Break(Ok(())),
        )
    }

    pub(crate) fn abort(&self) {
        // `clone()` allows to send even if the channel is full.
        let _ = self.0.clone().try_send(Message::Abort);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;

    #[tokio::test]
    async fn upload_cancellation_refuses_queued_bytes() {
        let upload = Arc::new(RequestUpload::default());
        let (mut sender, mut body) = RequestBody::chunked(Some(upload.clone()));
        assert!(matches!(
            sender.try_send(Bytes::from_static(b"row")),
            ControlFlow::Break(Ok(()))
        ));

        assert!(!upload.started_or_cancel());
        assert!(
            poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .unwrap()
                .is_err()
        );
        assert!(
            poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn upload_starts_on_the_first_nonempty_frame() {
        let upload = Arc::new(RequestUpload::default());
        let (mut sender, mut body) = RequestBody::chunked(Some(upload.clone()));
        assert!(matches!(
            sender.try_send(Bytes::from_static(b"first")),
            ControlFlow::Break(Ok(()))
        ));
        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frame.into_data().unwrap(), b"first"[..]);
        assert!(upload.started_or_cancel());

        assert!(matches!(
            sender.try_send(Bytes::from_static(b"second")),
            ControlFlow::Break(Ok(()))
        ));
        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frame.into_data().unwrap(), b"second"[..]);
    }

    #[tokio::test]
    async fn upload_with_only_an_empty_frame_has_not_started() {
        let upload = Arc::new(RequestUpload::default());
        let (mut sender, mut body) = RequestBody::chunked(Some(upload.clone()));
        assert!(matches!(
            sender.try_send(Bytes::new()),
            ControlFlow::Break(Ok(()))
        ));
        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();

        assert!(frame.into_data().unwrap().is_empty());
        assert!(!upload.started_or_cancel());
    }
}
