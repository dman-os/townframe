// Adapted from `wcmp-demo`'s `http_types` and `client` (see `dynamic.rs`).
// Copyright 2026 The Dialog DB Project
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Body stream and trailers future consumers and producers for `wasi:http@0.3.0`.

use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use wcmp::Error;
use wcmp::FutureConsumer;
use wcmp::Lift;
use wcmp::ResourceDynamic;
use wcmp::Source;
use wcmp::StoreContext;
use wcmp::StreamAny;
use wcmp::StreamConsumer;
use wcmp::StreamReader;
use wcmp::StreamResult;
use wcmp::Val;

use super::Body;
use super::error_code::ErrorCode;

/// The payload of a trailers future: `result<option<trailers>, error-code>`. The trailers are an
/// `own<fields>` the host reads only to let the guest's write complete, and drops.
pub(super) type TrailersOutcome = Result<Option<ResourceDynamic>, ErrorCode>;

/// A stream the host writes `bytes` to and then ends, as the untyped value a host function
/// answers.
pub(super) fn host_stream<T: 'static>(
    store: &mut StoreContext<'_, T>,
    bytes: Vec<u8>,
) -> Result<Val, Error> {
    let reader = StreamReader::new(store, bytes)?;
    Ok(Val::Stream(StreamAny::try_from_stream_reader(
        store, reader,
    )?))
}

/// What a body consumer took, whether the stream ended, and whether it went over the cap.
#[derive(Default)]
struct Collected {
    bytes: Vec<u8>,
    ended: bool,
    over_cap: bool,
    waker: Option<Waker>,
}

/// A consumer that collects the bytes of a body stream, up to `max` of them.
struct Collects {
    collected: Arc<Mutex<Collected>>,
    max: usize,
}

impl<T: 'static> StreamConsumer<T> for Collects {
    type Item = u8;

    fn poll_consume(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        store: &mut StoreContext<'_, T>,
        mut source: Source<'_, u8>,
        _finish: bool,
    ) -> Poll<Result<StreamResult, Error>> {
        let count = source.remaining();
        let mut collected = lock(&self.collected);
        if collected.bytes.len().saturating_add(count) > self.max {
            // Stop reading: the stream is dropped and the body is refused, so a guest cannot
            // make the host hold more than the cap.
            collected.over_cap = true;
            return Poll::Ready(Ok(StreamResult::Cancelled));
        }
        let mut bytes = Vec::with_capacity(count);
        source.read(store, &mut bytes, count)?;
        collected.bytes.extend(bytes);
        Poll::Ready(Ok(StreamResult::Completed))
    }
}

impl Drop for Collects {
    /// The store drops the consumer once the guest drops the stream's writable end, or once it
    /// is cancelled: the body is whole, or refused.
    fn drop(&mut self) {
        let waker = {
            let mut collected = lock(&self.collected);
            collected.ended = true;
            collected.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Start reading `body` in `store`, and answer a future of its bytes (`None` over the cap). The
/// future resolves only while a driver runs turns of the store, such as the `run_concurrent`
/// around the call that made the body.
pub(super) fn read_body<T: 'static>(
    store: &mut StoreContext<'_, T>,
    body: Body,
    max: usize,
) -> Result<impl Future<Output = Option<Vec<u8>>> + use<T>, Error> {
    let collected = Arc::new(Mutex::new(Collected::default()));
    match body {
        Body::Empty => lock(&collected).ended = true,
        Body::Bytes(bytes) => {
            let mut collected = lock(&collected);
            collected.over_cap = bytes.len() > max;
            collected.bytes = bytes;
            collected.ended = true;
        }
        Body::Stream(Val::Stream(stream)) => {
            stream.try_into_stream_reader::<u8>()?.pipe(
                store,
                Collects {
                    collected: Arc::clone(&collected),
                    max,
                },
            )?;
        }
        Body::Stream(other) => {
            return Err(Error::Internal {
                message: format!("a body is a `stream<u8>`, not {other:?}"),
            });
        }
    }
    Ok(core::future::poll_fn(move |cx| {
        let mut collected = lock(&collected);
        if collected.ended {
            Poll::Ready(if collected.over_cap {
                None
            } else {
                Some(core::mem::take(&mut collected.bytes))
            })
        } else {
            collected.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }))
}

/// A consumer that reads the one value of a future a guest handed the host, and keeps none of
/// it. A guest that hands the host the readable end of a future, such as a request's trailers,
/// writes the value and waits for that write to complete before its task can end; a host that
/// only dropped the end would leave the task waiting forever.
struct Discards<T>(core::marker::PhantomData<fn() -> T>);

impl<T: Lift + 'static, D: 'static> FutureConsumer<D> for Discards<T> {
    type Item = T;

    fn poll_consume(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        store: &mut StoreContext<'_, D>,
        mut source: Source<'_, T>,
        _finish: bool,
    ) -> Poll<Result<(), Error>> {
        let mut values = Vec::new();
        source.read(store, &mut values, 1)?;
        Poll::Ready(Ok(()))
    }
}

pub(super) fn discard<T: Lift + 'static, D: 'static>(
    store: &mut StoreContext<'_, D>,
    val: &Val,
) -> Result<(), Error> {
    let Val::Future(future) = val else {
        return Err(Error::Internal {
            message: format!("not a future: {val:?}"),
        });
    };
    future
        .clone()
        .try_into_future_reader::<T>()?
        .pipe(store, Discards::<T>(core::marker::PhantomData))
}
