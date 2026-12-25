// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::message::{Message, PROTOCOL_USIZE};
#[cfg(test)]
use crate::server::compio_read::encode_compio_splice_prefix;
use crate::server::compio_read::{CompioReadGuard, CompioSplicePayload};
use crate::server::rpc_metrics::{RpcConnectionMetrics, RpcStage, RpcWriteMode};
use bytes::BytesMut;
use compio::buf::{BufResult, IoVectoredBuf};
#[cfg(feature = "compio-profile")]
use compio::buf::{IntoInner, IoBuf};
use compio::driver::{
    op::{Splice, SpliceFlags},
    AsRawFd, ToSharedFd,
};
#[cfg(not(feature = "compio-profile"))]
use compio::io::AsyncWriteExt;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use compio::net::TcpStream;
use compio::runtime::FutureExt;
use curvine_io::{DataSlice, IOError, IOResult};
use futures::future::{select, Either};
use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
pub(super) enum ReceiveTimeoutKind {
    Idle,
    PartialFrame,
}

#[derive(Clone, Copy)]
enum ReceiveState {
    Waiting(Instant),
    Reading(Instant),
    Handling,
}

/// Per-connection receive progress shared by the Compio reader and its watchdog.
///
/// The state deliberately remains shard-local (`Rc<Cell<_>>`). It lets the
/// watchdog distinguish a never-started idle read from a partially consumed
/// frame without cancelling a Compio read future. Cancelling a partially
/// consumed completion read can desynchronize the stream; shutdown is used
/// instead.
#[derive(Clone)]
pub(super) struct CompioReadProgress {
    state: Rc<Cell<ReceiveState>>,
    expired: Rc<Cell<bool>>,
}

impl CompioReadProgress {
    pub(super) fn new() -> Self {
        Self {
            state: Rc::new(Cell::new(ReceiveState::Waiting(Instant::now()))),
            expired: Rc::new(Cell::new(false)),
        }
    }

    fn received(&self, timeout: Duration, close_idle: bool) {
        let now = Instant::now();
        match self.state.get() {
            ReceiveState::Waiting(since) => {
                if close_idle && now.duration_since(since) >= timeout {
                    self.expired.set(true);
                }
                self.state.set(ReceiveState::Reading(now));
            }
            ReceiveState::Reading(since) if now.duration_since(since) >= timeout => {
                self.expired.set(true);
            }
            ReceiveState::Reading(_) | ReceiveState::Handling => {}
        }
    }

    fn handling(&self) {
        self.state.set(ReceiveState::Handling);
    }

    pub(super) fn next_frame(&self) {
        self.state.set(ReceiveState::Waiting(Instant::now()));
    }

    pub(super) fn expire(&self) {
        self.expired.set(true);
    }

    pub(super) fn is_expired(&self) -> bool {
        self.expired.get()
    }

    pub(super) fn timeout_kind(
        &self,
        timeout: Duration,
        close_idle: bool,
    ) -> Option<ReceiveTimeoutKind> {
        let now = Instant::now();
        match self.state.get() {
            ReceiveState::Waiting(since) if close_idle && now.duration_since(since) >= timeout => {
                Some(ReceiveTimeoutKind::Idle)
            }
            ReceiveState::Reading(since) if now.duration_since(since) >= timeout => {
                Some(ReceiveTimeoutKind::PartialFrame)
            }
            ReceiveState::Waiting(_) | ReceiveState::Reading(_) | ReceiveState::Handling => None,
        }
    }
}

/// One encoded response owned for the complete Compio vectored-write future.
///
/// The protocol prefix has fixed size, so keeping it inline avoids allocating a
/// `BytesMut` and a `Vec` for every response. The message owns the header and
/// payload until the Compio write completion returns.
struct CompioWriteBuffer {
    protocol: [u8; PROTOCOL_USIZE],
    message: Message,
}

impl IoVectoredBuf for CompioWriteBuffer {
    #[allow(refining_impl_trait)]
    fn iter_slice(&self) -> impl Iterator<Item = &[u8]> + '_ {
        let header = self.message.header_bytes().unwrap_or_default();
        let payload = self.message.data.as_slice();
        std::iter::once(self.protocol.as_slice())
            .chain((!header.is_empty()).then_some(header))
            .chain((!payload.is_empty()).then_some(payload))
    }
}

impl CompioWriteBuffer {
    fn into_reusable_buffer(mut self) -> Option<BytesMut> {
        match std::mem::replace(&mut self.message.data, DataSlice::Empty) {
            DataSlice::Buffer(buffer) => Some(buffer),
            data => {
                self.message.data = data;
                None
            }
        }
    }
}

/// Owned ORPC framing for one Compio TCP connection.
///
/// Phase 1 intentionally supports memory-backed responses only. A file-backed
/// `IOSlice` must be materialized by the handler with `sendfile` disabled before
/// it reaches this type; silently blocking on file I/O in the network shard is
/// not an allowed fallback.
pub(super) struct CompioRpcFrame {
    max_frame_size: usize,
    metrics: Option<RpcConnectionMetrics>,
    #[cfg(feature = "compio-profile")]
    profile: CompioFrameProfile,
}

#[cfg(feature = "compio-profile")]
#[derive(Default)]
struct CompioFrameProfile {
    vector_writes: Cell<u64>,
    direct_writes: Cell<u64>,
    response_bytes: Cell<u64>,
    prepare_ns: Cell<u64>,
    network_ns: Cell<u64>,
    vector_calls: Cell<u64>,
    partial_vector_writes: Cell<u64>,
    scalar_calls: Cell<u64>,
    partial_scalar_writes: Cell<u64>,
    max_segments: Cell<u64>,
}

#[cfg(feature = "compio-profile")]
impl CompioFrameProfile {
    fn record_prepare(
        &self,
        elapsed_ns: u64,
        response_bytes: usize,
        segments: usize,
        direct: bool,
    ) {
        if direct {
            self.direct_writes.set(self.direct_writes.get() + 1);
        } else {
            self.vector_writes.set(self.vector_writes.get() + 1);
        }
        self.response_bytes
            .set(self.response_bytes.get() + response_bytes as u64);
        self.prepare_ns.set(self.prepare_ns.get() + elapsed_ns);
        self.max_segments
            .set(self.max_segments.get().max(segments as u64));
    }

    fn record_network(&self, elapsed_ns: u64) {
        self.network_ns.set(self.network_ns.get() + elapsed_ns);
    }

    fn record_vector_call(&self, partial: bool) {
        self.vector_calls.set(self.vector_calls.get() + 1);
        if partial {
            self.partial_vector_writes
                .set(self.partial_vector_writes.get() + 1);
        }
    }

    fn record_scalar_call(&self, partial: bool) {
        self.scalar_calls.set(self.scalar_calls.get() + 1);
        if partial {
            self.partial_scalar_writes
                .set(self.partial_scalar_writes.get() + 1);
        }
    }
}

#[cfg(feature = "compio-profile")]
impl Drop for CompioRpcFrame {
    fn drop(&mut self) {
        let writes = self.profile.vector_writes.get() + self.profile.direct_writes.get();
        if writes == 0 {
            return;
        }
        log::info!(
            "compio_frame_profile writes={} direct_writes={} vector_writes={} response_bytes={} \
             prepare_ns={} network_ns={} scalar_calls={} partial_scalar_writes={} \
             vector_calls={} partial_vector_writes={} max_segments={} \
             scalar_buffer_bytes={} vector_owner_bytes={}",
            writes,
            self.profile.direct_writes.get(),
            self.profile.vector_writes.get(),
            self.profile.response_bytes.get(),
            self.profile.prepare_ns.get(),
            self.profile.network_ns.get(),
            self.profile.scalar_calls.get(),
            self.profile.partial_scalar_writes.get(),
            self.profile.vector_calls.get(),
            self.profile.partial_vector_writes.get(),
            self.profile.max_segments.get(),
            std::mem::size_of::<BytesMut>(),
            std::mem::size_of::<CompioWriteBuffer>(),
        );
    }
}

impl CompioRpcFrame {
    #[cfg(test)]
    pub(super) fn new(max_frame_size: usize) -> IOResult<Self> {
        Self::with_metrics(max_frame_size, None)
    }

    pub(super) fn with_metrics(
        max_frame_size: usize,
        metrics: Option<RpcConnectionMetrics>,
    ) -> IOResult<Self> {
        if max_frame_size < PROTOCOL_USIZE {
            return Err(IOError::create(
                "Compio RPC maximum frame is smaller than the protocol prefix",
            ));
        }
        Ok(Self {
            max_frame_size,
            metrics,
            #[cfg(feature = "compio-profile")]
            profile: CompioFrameProfile::default(),
        })
    }

    /// Encode only the ORPC protocol and header for an external splice payload.
    /// The declared data length is explicit because the payload is not present
    /// in `Message::data`.
    #[cfg(test)]
    pub(super) fn splice_prefix(
        &self,
        message: &Message,
        payload_len: usize,
    ) -> IOResult<BytesMut> {
        encode_compio_splice_prefix(message, payload_len, self.max_frame_size)
    }

    /// Read one complete frame. `None` means a clean EOF before the next frame;
    /// EOF after any prefix bytes is an error and the stream must be discarded.
    pub(super) async fn read<R: AsyncRead>(
        &self,
        reader: &mut R,
        progress: &CompioReadProgress,
        timeout: Duration,
        close_idle: bool,
    ) -> IOResult<Option<Message>> {
        let track_receive_start = self.metrics.is_some();
        let mut receive_started = None;
        progress.next_frame();
        let Some(protocol) = read_exact_tracked(
            reader,
            PROTOCOL_USIZE,
            progress,
            &mut receive_started,
            track_receive_start,
            true,
            "Compio read RPC protocol",
            timeout,
            close_idle,
        )
        .await?
        else {
            return Ok(None);
        };
        let mut protocol = protocol;
        let (decoded, header_size, data_size) = Message::decode_protocol(&mut protocol)?;
        if header_size < 0 {
            return Err(IOError::create("Compio RPC header length is negative"));
        }
        let header_size = header_size as usize;
        let data_size = data_size as usize;
        let frame_size = PROTOCOL_USIZE
            .checked_add(header_size)
            .and_then(|size| size.checked_add(data_size))
            .ok_or_else(|| IOError::create("Compio RPC frame size overflow"))?;
        let declared_size = frame_size.saturating_sub(std::mem::size_of::<i32>());
        if declared_size > self.max_frame_size {
            return Err(IOError::create(format!(
                "Compio RPC frame {declared_size} exceeds maximum {}",
                self.max_frame_size
            )));
        }

        let header = if header_size == 0 {
            None
        } else {
            Some(
                read_exact_tracked(
                    reader,
                    header_size,
                    progress,
                    &mut receive_started,
                    track_receive_start,
                    false,
                    "Compio read RPC header",
                    timeout,
                    close_idle,
                )
                .await?
                .expect("partial header cannot be a clean EOF"),
            )
        };
        let data = if data_size == 0 {
            DataSlice::Empty
        } else {
            DataSlice::Buffer(
                read_exact_tracked(
                    reader,
                    data_size,
                    progress,
                    &mut receive_started,
                    track_receive_start,
                    false,
                    "Compio read RPC payload",
                    timeout,
                    close_idle,
                )
                .await?
                .expect("partial payload cannot be a clean EOF"),
            )
        };

        progress.handling();
        let mut message = Message::new(decoded, header, data);
        message.set_receive_started(receive_started);
        if let Some(metrics) = &self.metrics {
            if metrics.mark_sampled(&mut message) {
                metrics.observe_since(RpcStage::Receive, receive_started);
            }
        }
        Ok(Some(message))
    }

    pub(super) async fn write<W: AsyncWrite>(
        &self,
        writer: &mut W,
        message: Message,
    ) -> (IOResult<()>, Option<BytesMut>) {
        let mode = if message.data.is_empty() {
            RpcWriteMode::Empty
        } else {
            RpcWriteMode::Memory
        };
        let bytes = message.data_len();
        let sampled = self
            .metrics
            .as_ref()
            .is_some_and(|metrics| metrics.sample_message(&message));
        let serialize = self
            .metrics
            .as_ref()
            .filter(|_| sampled)
            .map(|metrics| metrics.timer(RpcStage::ResponseSerialize));
        #[cfg(feature = "compio-profile")]
        let prepare_started = Instant::now();
        let buffers = match self.write_buffer(message) {
            Ok(buffers) => buffers,
            Err(error) => {
                drop(serialize);
                if let Some(metrics) = &self.metrics {
                    metrics.record_network_error();
                }
                return (Err(error), None);
            }
        };
        drop(serialize);
        #[cfg(feature = "compio-profile")]
        self.profile.record_prepare(
            prepare_started.elapsed().as_nanos() as u64,
            bytes,
            buffers.iter_slice().count(),
            false,
        );
        let network = self
            .metrics
            .as_ref()
            .filter(|_| sampled)
            .map(|metrics| metrics.network_timer(mode));
        #[cfg(not(feature = "compio-profile"))]
        let BufResult(result, buffers) = writer.write_vectored_all(buffers).await;
        #[cfg(feature = "compio-profile")]
        let (result, buffers, network_ns) = {
            let started = Instant::now();
            let BufResult(result, buffers) =
                write_vectored_profiled(writer, buffers, &self.profile).await;
            (result, buffers, started.elapsed().as_nanos() as u64)
        };
        #[cfg(feature = "compio-profile")]
        self.profile.record_network(network_ns);
        drop(network);
        let result = result.map_err(|error| IOError::with_msg(error, "Compio write RPC frame"));
        if let Some(metrics) = &self.metrics {
            if result.is_ok() {
                metrics.record_response_bytes(mode, bytes);
            } else {
                metrics.record_network_error();
            }
        }
        (result, buffers.into_reusable_buffer())
    }

    pub(super) async fn write_splice(
        &self,
        writer: &mut TcpStream,
        message: Message,
        payload: &mut CompioSplicePayload,
    ) -> IOResult<()> {
        let bytes = payload.len();
        let sampled = self
            .metrics
            .as_ref()
            .is_some_and(|metrics| metrics.sample_message(&message));
        let serialize = self
            .metrics
            .as_ref()
            .filter(|_| sampled)
            .map(|metrics| metrics.timer(RpcStage::ResponseSerialize));
        #[cfg(feature = "compio-profile")]
        let prepare_started = Instant::now();
        if !message.data.is_empty() {
            return Err(IOError::create(
                "Compio splice response message already owns an in-memory payload",
            ));
        }
        let mut protocol = [0u8; PROTOCOL_USIZE];
        message.encode_protocol_with_len(&mut protocol.as_mut_slice(), bytes);
        let expected_prefix_len = PROTOCOL_USIZE
            .checked_add(message.header_len())
            .ok_or_else(|| IOError::create("Compio splice prefix length overflow"))?;
        let expected_frame_len = expected_prefix_len
            .checked_add(bytes)
            .ok_or_else(|| IOError::create("Compio splice frame length overflow"))?;
        if payload.prefix_len() != expected_prefix_len
            || payload.frame_len() != expected_frame_len
            || !payload.prefix_matches(&protocol, message.header_bytes())
        {
            payload.record_splice_event("socket_splice", "prefix_mismatch");
            return Err(IOError::create(
                "Compio splice payload does not match its staged response prefix",
            ));
        }
        drop(serialize);
        let socket_stage = payload.splice_stage_timer("socket_splice");
        #[cfg(feature = "compio-profile")]
        self.profile
            .record_prepare(prepare_started.elapsed().as_nanos() as u64, bytes, 1, true);

        let mut poll_fd = None;
        let network = self
            .metrics
            .as_ref()
            .filter(|_| sampled)
            .map(|metrics| metrics.network_timer(RpcWriteMode::Splice));
        #[cfg(feature = "compio-profile")]
        let network_started = Instant::now();
        let result = if let Some((file, offset)) = payload.take_linked_file() {
            write_linked_splice(writer, payload, file, offset).await
        } else {
            async {
                loop {
                    let remaining = payload.remaining();
                    if remaining == 0 {
                        break;
                    }
                    let token = payload.cancellation_token();
                    if token.is_cancelled() {
                        shutdown_splice_socket(writer);
                        payload.record_splice_event("socket_splice", "cancel");
                        return Err(IOError::create(
                            "Compio pipe-to-socket splice was cancelled",
                        ));
                    }

                    payload.record_splice_event("socket_splice", "operation");
                    let operation = Splice::new(
                        payload.read_fd(),
                        -1,
                        writer.to_shared_fd(),
                        -1,
                        remaining,
                        SpliceFlags::NONBLOCK,
                    );
                    let submitted = compio::runtime::submit(operation).with_cancel(token.clone());
                    let cancelled = token.clone().wait();
                    futures::pin_mut!(submitted, cancelled);
                    let result = match select(submitted.as_mut(), cancelled.as_mut()).await {
                        Either::Left((BufResult(result, _), _)) => result,
                        Either::Right(((), submitted)) => {
                            shutdown_splice_socket(writer);
                            payload.record_splice_event("socket_splice", "cancel");
                            let _ = submitted.await;
                            return Err(IOError::create(
                                "Compio pipe-to-socket splice was cancelled",
                            ));
                        }
                    };
                    if token.is_cancelled() {
                        shutdown_splice_socket(writer);
                        payload.record_splice_event("socket_splice", "cancel");
                        return Err(IOError::create(
                            "Compio pipe-to-socket splice was cancelled",
                        ));
                    }
                    match result {
                        Ok(0) => {
                            payload.record_splice_event("socket_splice", "zero");
                            return Err(IOError::create(
                                "Compio pipe-to-socket splice transferred zero bytes",
                            ));
                        }
                        Ok(amount) => {
                            payload.record_splice_event("socket_splice", "complete");
                            if amount < remaining {
                                payload.record_splice_event("socket_splice", "partial");
                            }
                            payload
                                .advance(amount)
                                .map_err(|error| IOError::with_msg(error, "Compio splice frame"))?;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            payload.record_splice_event("socket_splice", "eagain");
                            payload.record_splice_event("socket_ready", "wait");
                            if poll_fd.is_none() {
                                let poll_timer = payload.splice_stage_timer("socket_ready");
                                poll_fd = Some(writer.to_poll_fd().map_err(|error| {
                                    payload.record_splice_event("socket_ready", "error");
                                    IOError::with_msg(error, "create Compio socket poll handle")
                                })?);
                                drop(poll_timer);
                            }
                            let ready_timer = payload.splice_stage_timer("socket_ready");
                            let ready = std::future::poll_fn(|cx| {
                                poll_fd
                                    .as_ref()
                                    .expect("Compio socket poll handle must exist")
                                    .poll_write_ready(cx)
                            })
                            .with_cancel(token.clone());
                            let cancelled = token.clone().wait();
                            futures::pin_mut!(ready, cancelled);
                            match select(ready.as_mut(), cancelled.as_mut()).await {
                                Either::Left((Ok(()), _)) if !token.is_cancelled() => {
                                    drop(ready_timer);
                                    payload.record_splice_event("socket_ready", "ready");
                                }
                                Either::Left((result, _)) => {
                                    drop(ready_timer);
                                    shutdown_splice_socket(writer);
                                    payload.record_splice_event(
                                        "socket_ready",
                                        if token.is_cancelled() {
                                            "cancel"
                                        } else {
                                            "error"
                                        },
                                    );
                                    return Err(match result {
                                        Ok(()) => {
                                            IOError::create("Compio socket readiness was cancelled")
                                        }
                                        Err(error) => IOError::with_msg(
                                            error,
                                            "Compio wait for socket write readiness",
                                        ),
                                    });
                                }
                                Either::Right(((), ready)) => {
                                    drop(ready_timer);
                                    shutdown_splice_socket(writer);
                                    payload.record_splice_event("socket_ready", "cancel");
                                    let _ = ready.await;
                                    return Err(IOError::create(
                                        "Compio socket readiness was cancelled",
                                    ));
                                }
                            }
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                            payload.record_splice_event("socket_splice", "interrupted");
                        }
                        Err(error) => {
                            payload.record_splice_event("socket_splice", "error");
                            return Err(IOError::with_msg(error, "Compio pipe-to-socket splice"));
                        }
                    }
                }
                payload
                    .finish()
                    .map_err(|error| IOError::with_msg(error, "Compio splice frame"))
            }
            .await
        };
        drop(socket_stage);
        #[cfg(feature = "compio-profile")]
        self.profile
            .record_network(network_started.elapsed().as_nanos() as u64);
        drop(network);
        if let Some(metrics) = &self.metrics {
            if result.is_ok() {
                metrics.record_response_bytes(RpcWriteMode::Splice, bytes);
            } else {
                metrics.record_network_error();
            }
        }
        result
    }

    pub(super) async fn write_read<W: AsyncWrite>(
        &self,
        writer: &mut W,
        message: Message,
        guard: &mut CompioReadGuard,
    ) -> (IOResult<()>, Option<BytesMut>) {
        if !message.header_bytes().unwrap_or_default().is_empty()
            || !matches!(message.data, DataSlice::Buffer(_))
        {
            return self.write(writer, message).await;
        }

        let bytes = message.data_len();
        let sampled = self
            .metrics
            .as_ref()
            .is_some_and(|metrics| metrics.sample_message(&message));
        let serialize = self
            .metrics
            .as_ref()
            .filter(|_| sampled)
            .map(|metrics| metrics.timer(RpcStage::ResponseSerialize));
        #[cfg(feature = "compio-profile")]
        let prepare_started = Instant::now();
        let limit = self
            .max_frame_size
            .min(crate::message::MAX_FRAME_SIZE as usize);
        let declared_size = message
            .total_len()
            .saturating_sub(std::mem::size_of::<i32>());
        if declared_size > limit {
            drop(serialize);
            return (
                Err(IOError::create(format!(
                    "Compio RPC response frame {declared_size} exceeds maximum {limit}"
                ))),
                None,
            );
        }

        let mut frame = match guard.take_frame_prefix() {
            Ok(frame) => frame,
            Err(error) => {
                drop(serialize);
                return (Err(error), None);
            }
        };
        frame.clear();
        message.encode_protocol(&mut frame);
        let payload = match message.data {
            DataSlice::Buffer(payload) => payload,
            _ => unreachable!("read response was checked before protocol encoding"),
        };
        if let Err(payload) = frame.try_unsplit(payload) {
            drop(serialize);
            return (
                Err(IOError::create(format!(
                    "Compio read response lost contiguous frame ownership: prefix={} payload={} capacity={}",
                    frame.len(),
                    payload.len(),
                    frame.capacity()
                ))),
                None,
            );
        }
        drop(serialize);
        #[cfg(feature = "compio-profile")]
        self.profile
            .record_prepare(prepare_started.elapsed().as_nanos() as u64, bytes, 1, true);

        let network = self
            .metrics
            .as_ref()
            .filter(|_| sampled)
            .map(|metrics| metrics.network_timer(RpcWriteMode::Memory));
        #[cfg(not(feature = "compio-profile"))]
        let BufResult(result, frame) = writer.write_all(frame).await;
        #[cfg(feature = "compio-profile")]
        let (result, frame, network_ns) = {
            let started = Instant::now();
            let BufResult(result, frame) =
                write_scalar_profiled(writer, frame, &self.profile).await;
            (result, frame, started.elapsed().as_nanos() as u64)
        };
        #[cfg(feature = "compio-profile")]
        self.profile.record_network(network_ns);
        drop(network);
        let result = result.map_err(|error| IOError::with_msg(error, "Compio write read frame"));
        if let Some(metrics) = &self.metrics {
            if result.is_ok() {
                metrics.record_response_bytes(RpcWriteMode::Memory, bytes);
            } else {
                metrics.record_network_error();
            }
        }
        (result, Some(frame))
    }

    fn write_buffer(&self, message: Message) -> IOResult<CompioWriteBuffer> {
        let limit = self
            .max_frame_size
            .min(crate::message::MAX_FRAME_SIZE as usize);
        let declared_size = message
            .total_len()
            .saturating_sub(std::mem::size_of::<i32>());
        if declared_size > limit {
            return Err(IOError::create(format!(
                "Compio RPC response frame {declared_size} exceeds maximum {limit}"
            )));
        }
        if matches!(message.data, DataSlice::IOSlice(_)) {
            return Err(IOError::create(
                "Compio RPC framing does not support file-backed payloads",
            ));
        }

        let mut protocol = [0; PROTOCOL_USIZE];
        message.encode_protocol(&mut protocol.as_mut_slice());
        Ok(CompioWriteBuffer { protocol, message })
    }
}

async fn write_linked_splice(
    writer: &TcpStream,
    payload: &mut CompioSplicePayload,
    file: compio::driver::SharedFd<std::fs::File>,
    offset: u64,
) -> IOResult<()> {
    let token = payload.cancellation_token();
    let offset = i64::try_from(offset)
        .map_err(|_| IOError::create("Compio linked splice offset overflow"))?;
    let file_operation = Splice::new(
        file,
        offset,
        payload.write_fd(),
        -1,
        payload.len(),
        SpliceFlags::NONBLOCK,
    );
    let socket_operation = Splice::new(
        payload.read_fd(),
        -1,
        writer.to_shared_fd(),
        -1,
        payload.frame_len(),
        SpliceFlags::NONBLOCK,
    );

    payload.record_splice_event("linked_splice", "attempt");
    let enter_before = compio::runtime::io_uring_enter_count();
    let (file_submission, socket_submission) =
        match compio::runtime::submit_linked(file_operation, socket_operation, &token) {
            Ok(pair) => {
                payload.record_splice_event("linked_splice", "accepted");
                payload.record_splice_events(
                    "linked_splice",
                    "io_uring_enter",
                    compio::runtime::io_uring_enter_count() - enter_before,
                );
                pair
            }
            Err(error) => {
                shutdown_splice_socket(writer);
                if error.kind() == std::io::ErrorKind::Other {
                    payload.record_splice_event("linked_splice", "ambiguous");
                    log::error!("aborting Compio shard after ambiguous linked submission: {error}");
                    std::process::abort();
                }
                payload.record_splice_event("linked_splice", "error");
                return Err(IOError::with_msg(error, "submit Compio linked splice pair"));
            }
        };
    let submitted = async {
        let (file, socket) = futures::join!(file_submission, socket_submission);
        (file.0, socket.0)
    };
    let cancelled = token.clone().wait();
    futures::pin_mut!(submitted, cancelled);
    let (file_result, socket_result) = match select(submitted.as_mut(), cancelled.as_mut()).await {
        Either::Left((pair, _)) => pair,
        Either::Right(((), submitted)) => {
            shutdown_splice_socket(writer);
            payload.record_splice_event("linked_splice", "cancel");
            let _ = submitted.await;
            payload.record_splice_event("linked_splice", "both_drained");
            return Err(IOError::create(
                "Compio linked splice was cancelled before both CQEs completed",
            ));
        }
    };
    payload.record_splice_event("linked_splice", "both_drained");
    payload.record_splice_event("linked_splice", "complete");

    let file_amount = match file_result {
        Ok(amount) => {
            payload.record_splice_event("file_splice", "complete");
            if amount != payload.len() {
                payload.record_splice_event("file_splice", "partial");
            }
            amount
        }
        Err(error) => {
            payload.record_splice_event("file_splice", "error");
            shutdown_splice_socket(writer);
            return Err(IOError::with_msg(
                error,
                "Compio linked file-to-pipe splice",
            ));
        }
    };
    let socket_amount = match socket_result {
        Ok(amount) => {
            payload.record_splice_event("socket_splice", "complete");
            if amount != payload.frame_len() {
                payload.record_splice_event("socket_splice", "partial");
            }
            amount
        }
        Err(error) => {
            payload.record_splice_event(
                "socket_splice",
                if error.kind() == std::io::ErrorKind::WouldBlock {
                    "eagain"
                } else {
                    "error"
                },
            );
            shutdown_splice_socket(writer);
            return Err(IOError::with_msg(
                error,
                format!(
                    "Compio linked pipe-to-socket splice after file CQE {file_amount}/{}",
                    payload.len()
                ),
            ));
        }
    };

    if file_amount != payload.len() || socket_amount != payload.frame_len() {
        shutdown_splice_socket(writer);
        payload.record_splice_event("linked_splice", "partial");
        return Err(IOError::create(format!(
            "Compio linked splice completed partially: file={file_amount}/{} socket={socket_amount}/{}",
            payload.len(),
            payload.frame_len()
        )));
    }
    if token.is_cancelled() {
        shutdown_splice_socket(writer);
        payload.record_splice_event("linked_splice", "cancel");
        return Err(IOError::create("Compio linked splice was cancelled"));
    }
    payload
        .advance(socket_amount)
        .map_err(|error| IOError::with_msg(error, "Compio linked splice frame"))?;
    payload
        .finish()
        .map_err(|error| IOError::with_msg(error, "Compio linked splice frame"))
}

fn shutdown_splice_socket(writer: &TcpStream) {
    // SAFETY: `writer` owns a live socket fd. Cancellation is terminal for this
    // response and the connection, so shutting both directions only unblocks the
    // in-flight splice/readiness operation before its future is awaited.
    let _ = unsafe { libc::shutdown(writer.as_raw_fd(), libc::SHUT_RDWR) };
}

#[cfg(feature = "compio-profile")]
async fn write_vectored_profiled<W: AsyncWrite>(
    writer: &mut W,
    mut buffer: CompioWriteBuffer,
    profile: &CompioFrameProfile,
) -> BufResult<(), CompioWriteBuffer> {
    let len = buffer.total_len();
    let mut needle = 0;
    while needle < len {
        let remaining = len - needle;
        let BufResult(result, returned) = writer.write_vectored(buffer.slice(needle)).await;
        buffer = returned.into_inner();
        match result {
            Ok(0) => {
                return BufResult(
                    Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "profiled Compio write made no progress",
                    )),
                    buffer,
                );
            }
            Ok(written) => {
                profile.record_vector_call(written < remaining);
                needle += written;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                profile.record_vector_call(false);
            }
            Err(error) => return BufResult(Err(error), buffer),
        }
    }
    BufResult(Ok(()), buffer)
}

#[cfg(feature = "compio-profile")]
async fn write_scalar_profiled<W: AsyncWrite>(
    writer: &mut W,
    mut buffer: BytesMut,
    profile: &CompioFrameProfile,
) -> BufResult<(), BytesMut> {
    let len = buffer.len();
    let mut needle = 0;
    while needle < len {
        let remaining = len - needle;
        let BufResult(result, returned) = writer.write(buffer.slice(needle..)).await;
        buffer = returned.into_inner();
        match result {
            Ok(0) => {
                return BufResult(
                    Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "profiled Compio read write made no progress",
                    )),
                    buffer,
                );
            }
            Ok(written) => {
                profile.record_scalar_call(written < remaining);
                needle += written;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                profile.record_scalar_call(false);
            }
            Err(error) => return BufResult(Err(error), buffer),
        }
    }
    BufResult(Ok(()), buffer)
}

async fn read_exact_tracked<R: AsyncRead>(
    reader: &mut R,
    len: usize,
    progress: &CompioReadProgress,
    receive_started: &mut Option<Instant>,
    track_receive_start: bool,
    clean_empty_eof: bool,
    operation: &'static str,
    timeout: Duration,
    close_idle: bool,
) -> IOResult<Option<BytesMut>> {
    let mut buffer = BytesMut::with_capacity(len);
    while buffer.len() < len {
        let BufResult(result, returned) = reader.append(buffer).await;
        buffer = returned;
        match result {
            Ok(0) if clean_empty_eof && buffer.is_empty() => return Ok(None),
            Ok(0) => {
                return Err(IOError::with_msg(
                    std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "failed to fill {len}-byte frame section after {} bytes",
                            buffer.len()
                        ),
                    ),
                    operation,
                ));
            }
            Ok(read) => {
                debug_assert!(read > 0);
                if track_receive_start && receive_started.is_none() {
                    *receive_started = Some(Instant::now());
                }
                progress.received(timeout, close_idle);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(IOError::with_msg(error, operation)),
        }
    }
    Ok(Some(buffer))
}

#[cfg(test)]
mod tests {
    use super::{CompioReadProgress, CompioRpcFrame};
    use crate::message::{Builder, Message, PROTOCOL_USIZE};
    use crate::server::compio_read::{
        CompioConnectionIo, CompioReadResult, CompioShardReadAdmission,
        CompioShardReadCancellation, CompioSplicePool,
    };
    use crate::server::rpc_metrics::CompioShardMetrics;
    use bytes::BytesMut;
    use compio::buf::IoVectoredBuf;
    use compio::driver::AsRawFd;
    use compio::io::AsyncWriteExt;
    use compio::net::{TcpListener, TcpStream};
    use curvine_io::DataSlice;
    use std::io;
    use std::time::Duration;

    fn runtime() -> compio::runtime::Runtime {
        compio::runtime::RuntimeBuilder::new().build().unwrap()
    }

    fn set_nonblocking(fd: i32) {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        assert!(flags >= 0, "F_GETFL failed: {}", io::Error::last_os_error());
        assert_ne!(
            unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
            -1,
            "F_SETFL O_NONBLOCK failed: {}",
            io::Error::last_os_error()
        );
    }

    fn set_socket_buffer(fd: i32, option: i32, bytes: i32) {
        let result = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                option,
                (&bytes as *const i32).cast(),
                std::mem::size_of_val(&bytes) as libc::socklen_t,
            )
        };
        assert_eq!(
            result,
            0,
            "setsockopt failed: {}",
            io::Error::last_os_error()
        );
    }

    fn fill_socket_send_buffer(fd: i32) -> usize {
        let block = [0xa5u8; 16 * 1024];
        let mut total = 0usize;
        loop {
            let sent =
                unsafe { libc::send(fd, block.as_ptr().cast(), block.len(), libc::MSG_DONTWAIT) };
            if sent > 0 {
                total += sent as usize;
                continue;
            }
            if sent == 0 {
                panic!("socket accepted zero filler bytes");
            }
            let error = io::Error::last_os_error();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            assert!(total > 0, "socket did not accept any filler bytes");
            return total;
        }
    }

    fn receive_exact(fd: i32, expected: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut total = 0usize;
        let mut buffer = [0u8; 16 * 1024];
        while total < expected {
            let received = unsafe {
                libc::recv(
                    fd,
                    buffer.as_mut_ptr().cast(),
                    buffer.len().min(expected - total),
                    libc::MSG_DONTWAIT,
                )
            };
            if received > 0 {
                assert!(buffer[..received as usize].iter().all(|byte| *byte == 0xa5));
                total += received as usize;
                continue;
            }
            if received == 0 {
                panic!("socket closed after only {total}/{expected} filler bytes");
            }
            let error = io::Error::last_os_error();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            assert!(
                std::time::Instant::now() < deadline,
                "timed out receiving {expected} filler bytes after {total}"
            );
            std::thread::yield_now();
        }
    }

    fn receive_until_eof(fd: i32) -> Vec<u8> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut received_bytes = Vec::new();
        let mut buffer = [0u8; 16 * 1024];
        loop {
            let received = unsafe {
                libc::recv(
                    fd,
                    buffer.as_mut_ptr().cast(),
                    buffer.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if received == 0 {
                return received_bytes;
            }
            if received > 0 {
                received_bytes.extend_from_slice(&buffer[..received as usize]);
                continue;
            }
            let error = io::Error::last_os_error();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for socket EOF"
            );
            std::thread::yield_now();
        }
    }

    fn receive_eof(fd: i32) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut byte = 0u8;
        loop {
            let received =
                unsafe { libc::recv(fd, (&mut byte as *mut u8).cast(), 1, libc::MSG_DONTWAIT) };
            if received == 0 {
                return;
            }
            if received > 0 {
                panic!("linked frame bytes reached a saturated socket");
            }
            let error = io::Error::last_os_error();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for socket EOF"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn splice_prefix_declares_external_payload_without_owning_it() {
        let frame = CompioRpcFrame::new(64 * 1024).unwrap();
        let request = Builder::new_rpc(7).req_id(42).seq_id(9).build();
        let response = request.success_with_header(BytesMut::from(&b"hdr"[..]));
        let prefix = frame.splice_prefix(&response, 16 * 1024).unwrap();
        assert_eq!(prefix.len(), PROTOCOL_USIZE + 3);
        assert_eq!(&prefix[PROTOCOL_USIZE..], b"hdr");

        let mut decoded = prefix.clone();
        let (protocol, header_len, data_len) = Message::decode_protocol(&mut decoded).unwrap();
        assert_eq!(protocol.req_id, 42);
        assert_eq!(protocol.seq_id, 9);
        assert_eq!(header_len, 3);
        assert_eq!(data_len, 16 * 1024);
    }

    #[test]
    fn splice_response_round_trips_exact_external_payload() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let expected = (0..16 * 1024)
            .map(|index| ((index * 17 + 11) & 0xff) as u8)
            .collect::<Vec<_>>();
        std::fs::write(&path, &expected).unwrap();
        let seed = std::fs::File::open(&path).unwrap();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (mut client_rx, _client_tx) = client.into_split();
            let (_server_rx, mut server_tx) = server.into_split();

            let admission = CompioShardReadAdmission::new(1, 16 * 1024, None);
            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(CompioSplicePool::new(1)),
            );
            let request = Builder::new_rpc(7).req_id(42).seq_id(9).build();
            let response = request.success();
            let selected = io
                .read_local_file_selected(Some(seed), 0, expected.len(), false, &response)
                .await
                .unwrap();
            let CompioReadResult::Splice(read) = selected else {
                panic!("eligible read did not select splice")
            };
            let (mut payload, _used_us) = read.into_parts();
            assert_eq!(payload.prefix_len(), PROTOCOL_USIZE);
            assert_eq!(payload.remaining(), PROTOCOL_USIZE + expected.len());
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 0);
            let frame = CompioRpcFrame::new(64 * 1024).unwrap();
            frame
                .write_splice(&mut server_tx, response, &mut payload)
                .await
                .unwrap();
            assert_eq!(payload.remaining(), 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 16 * 1024);

            let response = frame
                .read(
                    &mut client_rx,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(response.req_id(), 42);
            assert_eq!(response.seq_id(), 9);
            assert!(response.is_success());
            assert_eq!(response.data_bytes().unwrap(), expected);
            drop(payload);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 16 * 1024);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_round_trips_exact_frames_for_target_sizes() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let largest = 256 * 1024 + 16;
        let contents = (0..largest)
            .map(|index| ((index * 29 + 7) & 0xff) as u8)
            .collect::<Vec<_>>();
        std::fs::write(&path, &contents).unwrap();
        let read_path = path.clone();

        runtime().block_on(async move {
            for (sequence, len) in [4 * 1024, 16 * 1024, 64 * 1024, 256 * 1024]
                .into_iter()
                .enumerate()
            {
                let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                    .await
                    .unwrap();
                let address = listener.local_addr().unwrap();
                let (client, (server, _)) =
                    futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
                let (mut client_rx, _client_tx) = client.into_split();
                let (_server_rx, mut server_tx) = server.into_split();
                let metrics = CompioShardMetrics::new(true, 7000 + sequence).unwrap();
                let attempts = metrics.splice_event_count("linked_splice", "attempt");
                let accepted = metrics.splice_event_count("linked_splice", "accepted");
                let completions = metrics.splice_event_count("linked_splice", "complete");
                let drained = metrics.splice_event_count("linked_splice", "both_drained");
                let enters = metrics.splice_event_count("linked_splice", "io_uring_enter");
                let admission = CompioShardReadAdmission::new(1, len, Some(metrics.clone()));
                let pool = CompioSplicePool::new(1);
                let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                    Some(admission.clone()),
                    CompioShardReadCancellation::new(),
                    Some(pool.clone()),
                    1024 * 1024,
                    true,
                );
                let request = Builder::new_rpc(19)
                    .req_id(100 + sequence as i64)
                    .seq_id(sequence as i32)
                    .build();
                let response = request.success();
                let selected = io
                    .read_local_file_selected(
                        Some(std::fs::File::open(&read_path).unwrap()),
                        sequence as u64 + 1,
                        len,
                        true,
                        &response,
                    )
                    .await
                    .unwrap();
                let CompioReadResult::Splice(read) = selected else {
                    panic!("eligible linked read did not select splice")
                };
                let (mut payload, _) = read.into_parts();
                assert_eq!(admission.available_operations(), 0);
                let frame = CompioRpcFrame::new(1024 * 1024).unwrap();
                frame
                    .write_splice(&mut server_tx, response, &mut payload)
                    .await
                    .unwrap();
                assert_eq!(payload.remaining(), 0);
                assert_eq!(admission.available_operations(), 1);
                assert_eq!(admission.available_bytes(), len);
                assert_eq!(
                    metrics.splice_event_count("linked_splice", "attempt"),
                    attempts + 1
                );
                assert_eq!(
                    metrics.splice_event_count("linked_splice", "accepted"),
                    accepted + 1
                );
                assert_eq!(
                    metrics.splice_event_count("linked_splice", "complete"),
                    completions + 1
                );
                assert_eq!(
                    metrics.splice_event_count("linked_splice", "both_drained"),
                    drained + 1
                );
                assert_eq!(
                    metrics.splice_event_count("linked_splice", "io_uring_enter"),
                    enters + 1
                );

                let received = frame
                    .read(
                        &mut client_rx,
                        &CompioReadProgress::new(),
                        Duration::from_secs(2),
                        false,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                let start = sequence + 1;
                assert_eq!(
                    received.data_bytes().unwrap(),
                    &contents[start..start + len]
                );
                drop(payload);
                assert_eq!(pool.available_pipe_count(), 1);
            }
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_short_first_cqe_is_terminal_without_socket_bytes() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, &[1u8; 8]).unwrap();
        let read_path = path.clone();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (mut client_rx, _client_tx) = client.into_split();
            let (_server_rx, mut server_tx) = server.into_split();
            let admission = CompioShardReadAdmission::new(1, 16, None);
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
                1024 * 1024,
                true,
            );
            let response = Builder::new_rpc(7).req_id(9).build().success();
            let CompioReadResult::Splice(read) = io
                .read_local_file_selected(
                    Some(std::fs::File::open(&read_path).unwrap()),
                    0,
                    16,
                    false,
                    &response,
                )
                .await
                .unwrap()
            else {
                panic!("linked read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            let frame = CompioRpcFrame::new(1024 * 1024).unwrap();
            let error = frame
                .write_splice(&mut server_tx, response, &mut payload)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("file CQE 8/16"));
            assert_eq!(payload.remaining(), PROTOCOL_USIZE + 16);
            assert_eq!(admission.available_operations(), 0);
            assert_eq!(admission.available_bytes(), 0);
            assert!(frame
                .read(
                    &mut client_rx,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .is_none());
            drop(payload);
            assert_eq!(pool.available_pipe_count(), 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 16);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_socket_eagain_retires_without_frame_bytes() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let payload_len = 16 * 1024;
        std::fs::write(&path, vec![0x5cu8; payload_len]).unwrap();
        let read_path = path.clone();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            set_socket_buffer(client.as_raw_fd(), libc::SO_RCVBUF, 4096);
            set_socket_buffer(server.as_raw_fd(), libc::SO_SNDBUF, 4096);
            set_nonblocking(server.as_raw_fd());
            let filler = fill_socket_send_buffer(server.as_raw_fd());
            let client_fd = client.as_raw_fd();
            let (_client_rx, _client_tx) = client.into_split();
            let (_server_rx, mut server_tx) = server.into_split();

            let metrics = CompioShardMetrics::new(true, 7100).unwrap();
            let eagain_before = metrics.splice_event_count("socket_splice", "eagain");
            let drained_before = metrics.splice_event_count("linked_splice", "both_drained");
            let admission = CompioShardReadAdmission::new(1, payload_len, Some(metrics.clone()));
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
                1024 * 1024,
                true,
            );
            let response = Builder::new_rpc(7).req_id(10).build().success();
            let CompioReadResult::Splice(read) = io
                .read_local_file_selected(
                    Some(std::fs::File::open(&read_path).unwrap()),
                    0,
                    payload_len,
                    true,
                    &response,
                )
                .await
                .unwrap()
            else {
                panic!("linked read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            let error = compio::time::timeout(
                Duration::from_secs(10),
                CompioRpcFrame::new(1024 * 1024).unwrap().write_splice(
                    &mut server_tx,
                    response,
                    &mut payload,
                ),
            )
            .await
            .expect("linked saturated-socket splice timed out")
            .unwrap_err();
            assert!(
                error.to_string().contains("WouldBlock")
                    || error.to_string().contains("temporarily unavailable")
            );
            assert_eq!(
                metrics.splice_event_count("socket_splice", "eagain"),
                eagain_before + 1
            );
            assert_eq!(
                metrics.splice_event_count("linked_splice", "both_drained"),
                drained_before + 1
            );
            assert_eq!(payload.remaining(), PROTOCOL_USIZE + payload_len);
            assert_eq!(admission.available_operations(), 0);
            assert_eq!(admission.available_bytes(), 0);

            receive_exact(client_fd, filler);
            receive_eof(client_fd);
            drop(payload);
            assert_eq!(pool.available_pipe_count(), 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), payload_len);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_partial_socket_cqe_retires_without_followup_frame() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let payload_len = 256 * 1024;
        std::fs::write(&path, vec![0x6du8; payload_len]).unwrap();
        let read_path = path.clone();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            set_socket_buffer(client.as_raw_fd(), libc::SO_RCVBUF, 4096);
            set_socket_buffer(server.as_raw_fd(), libc::SO_SNDBUF, 4096);
            set_nonblocking(server.as_raw_fd());
            let filler = fill_socket_send_buffer(server.as_raw_fd());
            let client_fd = client.as_raw_fd();
            let released = filler;
            receive_exact(client_fd, released);
            std::thread::sleep(Duration::from_millis(100));
            let (_client_rx, _client_tx) = client.into_split();
            let (_server_rx, mut server_tx) = server.into_split();

            let metrics = CompioShardMetrics::new(true, 7101).unwrap();
            let partial_before = metrics.splice_event_count("socket_splice", "partial");
            let drained_before = metrics.splice_event_count("linked_splice", "both_drained");
            let admission = CompioShardReadAdmission::new(1, payload_len, Some(metrics.clone()));
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
                1024 * 1024,
                true,
            );
            let response = Builder::new_rpc(7).req_id(11).build().success();
            let CompioReadResult::Splice(read) = io
                .read_local_file_selected(
                    Some(std::fs::File::open(&read_path).unwrap()),
                    0,
                    payload_len,
                    true,
                    &response,
                )
                .await
                .unwrap()
            else {
                panic!("linked read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            let error = compio::time::timeout(
                Duration::from_secs(10),
                CompioRpcFrame::new(1024 * 1024).unwrap().write_splice(
                    &mut server_tx,
                    response,
                    &mut payload,
                ),
            )
            .await
            .expect("linked partial-socket splice timed out")
            .unwrap_err();
            assert!(
                error.to_string().contains("completed partially"),
                "unexpected linked socket result: {error}"
            );
            assert_eq!(
                metrics.splice_event_count("socket_splice", "partial"),
                partial_before + 1
            );
            assert_eq!(
                metrics.splice_event_count("linked_splice", "both_drained"),
                drained_before + 1
            );

            receive_exact(client_fd, filler - released);
            let trailing = receive_until_eof(client_fd);
            assert!(
                !trailing.is_empty() && trailing.len() < PROTOCOL_USIZE + payload_len,
                "expected a partial linked frame, received {} trailing bytes",
                trailing.len()
            );
            drop(payload);
            assert_eq!(pool.available_pipe_count(), 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), payload_len);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_eof_is_terminal_and_retires_resources() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, []).unwrap();
        let read_path = path.clone();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (_client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (_server_rx, mut server_tx) = server.into_split();
            let admission = CompioShardReadAdmission::new(1, 16, None);
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
                1024 * 1024,
                true,
            );
            let response = Builder::new_rpc(7).req_id(12).build().success();
            let CompioReadResult::Splice(read) = io
                .read_local_file_selected(
                    Some(std::fs::File::open(&read_path).unwrap()),
                    0,
                    16,
                    false,
                    &response,
                )
                .await
                .unwrap()
            else {
                panic!("linked read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            let error = CompioRpcFrame::new(1024 * 1024)
                .unwrap()
                .write_splice(&mut server_tx, response, &mut payload)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("file CQE 0/16")
                    && error.to_string().contains("Operation canceled"),
                "unexpected EOF result: {error}"
            );
            drop(payload);
            assert_eq!(pool.available_pipe_count(), 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 16);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_cancellation_drains_both_cqes_before_release() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, &[5u8; 64 * 1024]).unwrap();
        let read_path = path.clone();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (_client_rx, _client_tx) = client.into_split();
            let (_server_rx, mut server_tx) = server.into_split();
            let admission = CompioShardReadAdmission::new(1, 64 * 1024, None);
            let cancellation = CompioShardReadCancellation::new();
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                Some(admission.clone()),
                cancellation.clone(),
                Some(pool.clone()),
                1024 * 1024,
                true,
            );
            let response = Builder::new_rpc(7).req_id(9).build().success();
            let CompioReadResult::Splice(read) = io
                .read_local_file_selected(
                    Some(std::fs::File::open(&read_path).unwrap()),
                    0,
                    64 * 1024,
                    false,
                    &response,
                )
                .await
                .unwrap()
            else {
                panic!("linked read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            cancellation.cancel_all();
            let error = CompioRpcFrame::new(1024 * 1024)
                .unwrap()
                .write_splice(&mut server_tx, response, &mut payload)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("cancel"));
            assert_eq!(admission.available_operations(), 0);
            assert_eq!(admission.available_bytes(), 0);
            drop(payload);
            assert_eq!(pool.available_pipe_count(), 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 64 * 1024);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn splice_rejects_response_prefix_mismatch_before_socket_write() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, vec![0x6b; 16 * 1024]).unwrap();
        let seed = std::fs::File::open(&path).unwrap();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (_client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (_server_rx, mut server_tx) = server.into_split();
            let admission = CompioShardReadAdmission::new(1, 16 * 1024, None);
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
            );
            let staged_request = Builder::new_rpc(7).req_id(84).seq_id(2).build();
            let selected = io
                .read_local_file_selected(
                    Some(seed),
                    0,
                    16 * 1024,
                    false,
                    &staged_request.success(),
                )
                .await
                .unwrap();
            let CompioReadResult::Splice(read) = selected else {
                panic!("eligible read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            let different_response = Builder::new_rpc(7).req_id(85).seq_id(2).build();
            let frame = CompioRpcFrame::new(64 * 1024).unwrap();
            let error = frame
                .write_splice(&mut server_tx, different_response.success(), &mut payload)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("staged response prefix"));
            assert_eq!(payload.remaining(), PROTOCOL_USIZE + 16 * 1024);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 0);
            assert_eq!(pool.available_pipe_count(), 0);
            drop(payload);
            assert_eq!(admission.available_bytes(), 16 * 1024);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cancelled_splice_does_not_complete_or_release_partial_payload() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, vec![0x5a; 16 * 1024]).unwrap();
        let seed = std::fs::File::open(&path).unwrap();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (_client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (_server_rx, mut server_tx) = server.into_split();

            let admission = CompioShardReadAdmission::new(1, 16 * 1024, None);
            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(CompioSplicePool::new(1)),
            );
            let request = Builder::new_rpc(7).req_id(84).seq_id(2).build();
            let response = request.success();
            let selected = io
                .read_local_file_selected(Some(seed), 0, 16 * 1024, false, &response)
                .await
                .unwrap();
            let CompioReadResult::Splice(read) = selected else {
                panic!("eligible read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 0);
            payload.cancellation_token().cancel();

            let frame = CompioRpcFrame::new(64 * 1024).unwrap();
            assert!(frame
                .write_splice(&mut server_tx, response, &mut payload)
                .await
                .is_err());
            assert_eq!(payload.remaining(), PROTOCOL_USIZE + 16 * 1024);
            assert_eq!(admission.available_bytes(), 0);
            drop(payload);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 16 * 1024);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn stalled_socket_cancellation_awaits_operation_before_releasing_pipe() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let len = 256 * 1024;
        std::fs::write(&path, vec![0x4d; len]).unwrap();
        let seed = std::fs::File::open(&path).unwrap();

        runtime().block_on(async move {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (_server_rx, mut server_tx) = server.into_split();
            let socket_buffer: libc::c_int = 4096;
            // SAFETY: the fd is owned by `server_tx`, and `socket_buffer` remains
            // alive and correctly sized for this synchronous setsockopt call.
            assert_eq!(
                unsafe {
                    libc::setsockopt(
                        server_tx.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_SNDBUF,
                        (&socket_buffer as *const libc::c_int).cast(),
                        std::mem::size_of_val(&socket_buffer) as libc::socklen_t,
                    )
                },
                0
            );
            // SAFETY: `client` owns the fd and `socket_buffer` is valid for the
            // receive-buffer setsockopt call.
            assert_eq!(
                unsafe {
                    libc::setsockopt(
                        client.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_RCVBUF,
                        (&socket_buffer as *const libc::c_int).cast(),
                        std::mem::size_of_val(&socket_buffer) as libc::socklen_t,
                    )
                },
                0
            );
            let shard_metrics = CompioShardMetrics::new(true, 9911).unwrap();
            let socket_operations_before =
                shard_metrics.splice_event_count("socket_splice", "operation");
            let socket_cancel_before = shard_metrics.splice_event_count("socket_splice", "cancel");
            let admission = CompioShardReadAdmission::new(1, len, Some(shard_metrics.clone()));
            let pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
            );
            let request = Builder::new_rpc(7).req_id(96).seq_id(4).build();
            let response = request.success();
            let selected = io
                .read_local_file_selected(Some(seed), 0, len, true, &response)
                .await
                .unwrap();
            let CompioReadResult::Splice(read) = selected else {
                panic!("eligible read did not select splice")
            };
            let (mut payload, _) = read.into_parts();
            let cancellation = payload.cancellation_token();
            let frame = CompioRpcFrame::new(2 * 1024 * 1024).unwrap();
            let cancel = async {
                compio::time::sleep(Duration::from_millis(20)).await;
                cancellation.cancel();
            };
            let (result, ()) = futures::join!(
                frame.write_splice(&mut server_tx, response, &mut payload),
                cancel
            );
            assert!(result.is_err());
            assert!(
                shard_metrics.splice_event_count("socket_splice", "operation")
                    > socket_operations_before
            );
            assert!(
                shard_metrics.splice_event_count("socket_splice", "cancel") > socket_cancel_before
            );
            assert!(payload.remaining() > 0);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), 0);
            assert_eq!(pool.available_pipe_count(), 0);
            drop(payload);
            assert_eq!(admission.available_bytes(), len);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn fragmented_large_frame_round_trips() {
        runtime().block_on(async {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (mut client_rx, mut client_tx) = client.into_split();
            let (mut server_rx, mut server_tx) = server.into_split();
            let frame = CompioRpcFrame::new(2 * 1024 * 1024).unwrap();
            let request = Builder::new_rpc(7)
                .req_id(42)
                .seq_id(9)
                .header(BytesMut::from(&b"header"[..]))
                .data(DataSlice::Buffer(BytesMut::from(
                    &vec![0x5a; 1024 * 1024][..],
                )))
                .build();
            let mut encoded = BytesMut::new();
            request.encode(&mut encoded).unwrap();
            client_tx.write_all(encoded.split_to(17)).await.0.unwrap();
            client_tx.write_all(encoded).await.0.unwrap();

            let received = frame
                .read(
                    &mut server_rx,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(received.req_id(), 42);
            assert_eq!(received.seq_id(), 9);
            assert_eq!(received.header_bytes().unwrap(), b"header");
            assert_eq!(received.data_len(), 1024 * 1024);
            let (result, reusable) = frame.write(&mut server_tx, received.success()).await;
            result.unwrap();
            assert!(reusable.is_none());
            let response = frame
                .read(
                    &mut client_rx,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(response.req_id(), 42);
            assert!(response.is_success());
        });
    }

    #[test]
    fn write_read_uses_contiguous_prefix_and_payload_without_recopying() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        runtime().block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 4, None);
            let io = CompioConnectionIo::new(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
            );
            let read = io.read_local_file(Some(seed), 2, 4, false).await.unwrap();
            let (payload, mut guard, _) = read.into_parts();
            let prefix = guard.take_frame_prefix().unwrap();
            let payload_ptr = payload.as_ptr();
            assert_eq!(unsafe { prefix.as_ptr().add(prefix.len()) }, payload_ptr);
            drop(payload);
            guard
                .take_frame_prefix()
                .expect_err("frame prefix can only be consumed once");
            drop(guard);

            // Re-run through the production path with a fresh contiguous read.
            let second = io.read_local_file(None, 4, 4, false).await.unwrap();
            let (payload, mut guard, _) = second.into_parts();
            let request = Builder::new_rpc(7).req_id(42).seq_id(9).build();
            let response = request.success_with_data(None, DataSlice::Buffer(payload));
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (mut server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (mut client_rx, _client_tx) = client.into_split();
            let frame = CompioRpcFrame::new(1024).unwrap();

            let (result, reusable) = frame.write_read(&mut server, response, &mut guard).await;
            result.unwrap();
            let reusable = reusable.expect("contiguous read write must return its frame buffer");
            assert_eq!(reusable.len(), crate::message::PROTOCOL_USIZE + 4);
            guard.recycle(Some(reusable));
            let received = frame
                .read(
                    &mut client_rx,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(received.req_id(), 42);
            assert_eq!(received.data_bytes().unwrap(), b"efgh");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn late_idle_read_completion_expires_before_handling() {
        let progress = CompioReadProgress::new();
        progress.received(Duration::ZERO, true);
        progress.handling();
        assert!(progress.is_expired());
    }

    #[test]
    fn first_byte_starts_partial_frame_when_idle_close_is_disabled() {
        let progress = CompioReadProgress::new();
        progress.received(Duration::ZERO, false);
        assert!(!progress.is_expired());

        progress.received(Duration::ZERO, false);
        assert!(progress.is_expired());
    }

    #[test]
    fn write_buffer_keeps_header_and_payload_backing_storage() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let header = BytesMut::from(&b"header"[..]);
        let payload = BytesMut::from(&b"payload"[..]);
        let header_ptr = header.as_ptr();
        let payload_ptr = payload.as_ptr();
        let message = Builder::new_rpc(1)
            .header(header)
            .data(DataSlice::Buffer(payload))
            .build();

        let write_buffer = frame.write_buffer(message).unwrap();
        let segments: Vec<_> = write_buffer.iter_slice().collect();
        assert_eq!(segments.len(), 3);
        assert_eq!(segments[0].len(), crate::message::PROTOCOL_USIZE);
        assert_eq!(segments[1], b"header");
        assert_eq!(segments[2], b"payload");
        assert_eq!(segments[1].as_ptr(), header_ptr);
        assert_eq!(segments[2].as_ptr(), payload_ptr);
    }

    #[test]
    fn write_buffer_sends_memory_slice_without_recopying() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let data = DataSlice::mem_slice(b"payload");
        let payload_ptr = data.as_ptr();
        let message = Builder::new_rpc(1).data(data).build();

        let write_buffer = frame.write_buffer(message).unwrap();
        let segments: Vec<_> = write_buffer.iter_slice().collect();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[1], b"payload");
        assert_eq!(segments[1].as_ptr(), payload_ptr);
    }

    #[test]
    fn write_returns_payload_buffer_without_copying() {
        runtime().block_on(async {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (mut server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (mut client_rx, _client_tx) = client.into_split();
            let frame = CompioRpcFrame::new(1024).unwrap();
            let payload = BytesMut::from(&b"payload"[..]);
            let payload_ptr = payload.as_ptr();
            let message = Builder::new_rpc(1).data(DataSlice::Buffer(payload)).build();

            let (result, reusable) = frame.write(&mut server, message).await;
            result.unwrap();
            let reusable = reusable.expect("memory response must return its owned payload");
            assert_eq!(reusable.as_ptr(), payload_ptr);

            let response = frame
                .read(
                    &mut client_rx,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(response.data_bytes().unwrap(), b"payload");
        });
    }

    #[test]
    fn frame_limit_matches_declared_protocol_length_boundary() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let at_limit = Builder::new_rpc(1)
            .data(DataSlice::Buffer(BytesMut::zeroed(
                1024 - crate::message::HEAD_SIZE as usize,
            )))
            .build();
        assert!(frame.write_buffer(at_limit).is_ok());

        let over_limit = Builder::new_rpc(1)
            .data(DataSlice::Buffer(BytesMut::zeroed(
                1025 - crate::message::HEAD_SIZE as usize,
            )))
            .build();
        assert!(frame.write_buffer(over_limit).is_err());
    }

    #[test]
    fn file_backed_response_is_rejected() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let message = Builder::new_rpc(1)
            .data(DataSlice::IOSlice(curvine_sys::RawIOSlice::new(0, None, 1)))
            .build();
        assert!(frame.write_buffer(message).is_err());
    }

    #[test]
    fn clean_eof_before_protocol_is_empty() {
        runtime().block_on(async {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (mut server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            drop(client);

            assert!(CompioRpcFrame::new(1024)
                .unwrap()
                .read(
                    &mut server,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap()
                .is_none());
        });
    }

    #[test]
    fn oversized_frame_is_rejected_after_prefix() {
        runtime().block_on(async {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (mut client, (mut server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let request = Builder::new_rpc(1)
                .data(DataSlice::Buffer(BytesMut::zeroed(4096)))
                .build();
            let mut protocol = BytesMut::new();
            request.encode_protocol(&mut protocol);
            client.write_all(protocol).await.0.unwrap();

            let error = CompioRpcFrame::new(1024)
                .unwrap()
                .read(
                    &mut server,
                    &CompioReadProgress::new(),
                    Duration::from_secs(2),
                    false,
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains("exceeds maximum"));
        });
    }
}
