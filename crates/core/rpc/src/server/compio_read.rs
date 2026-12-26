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

use crate::message::{Message, MAX_FRAME_SIZE, PROTOCOL_USIZE};
use crate::server::rpc_metrics::{
    CompioReadResource, CompioShardMetrics, GaugeGuard, RpcMetricTimer,
};
use bytes::BytesMut;
use compio::buf::{BufResult, IntoInner, IoBuf, IoBufMut, SetLen};
use compio::driver::{
    op::BufResultExt,
    op::{ReadAt, Splice, SpliceFlags},
    AsRawFd, ToSharedFd,
};
use compio::io::AsyncReadAt;
use compio::runtime::fd::AsyncFd;
use compio::runtime::{CancelToken, FutureExt};
use curvine_io::{IOError, IOResult};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt::{Display, Formatter};
use std::fs::File;
use std::future::Future;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::FromRawFd;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

// One retained slot per non-splice connection keeps reuse bounded. At the
// 1,024-connection shard limit and 128 KiB read threshold, this retains about
// 128 MiB plus one protocol prefix per connection. Splice-enabled connections
// disable recycling so idle buffers cannot retain admission needed by splice
// payloads.
const MAX_REUSABLE_READ_BUFFER_BYTES: usize = 128 * 1024;

// Keep kernel pipe retention bounded per shard-local slot while allowing common
// 256 KiB client reads. The policy applies to page-rounded prefix plus file-page
// occupancy; larger requirements retain the exact buffered fallback path.
const MAX_COMPIO_SPLICE_PIPE_BYTES: usize = 1024 * 1024;
const SPLICE_PIPE_BUCKETS: [usize; 7] = [
    8 * 1024,
    16 * 1024,
    32 * 1024,
    64 * 1024,
    128 * 1024,
    256 * 1024,
    MAX_COMPIO_SPLICE_PIPE_BYTES,
];

fn splice_pipe_bucket(capacity: usize) -> usize {
    SPLICE_PIPE_BUCKETS
        .iter()
        .position(|limit| capacity <= *limit)
        .unwrap_or(SPLICE_PIPE_BUCKETS.len() - 1)
}

fn page_count_for_bytes(page_size: usize, len: usize) -> io::Result<usize> {
    len.checked_add(page_size.saturating_sub(1))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Compio pipe size overflow"))?
        .checked_div(page_size)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid Compio pipe page size"))
}

/// Compute pipe occupancy in kernel page slots. The userspace prefix cannot
/// share a file-backed pipe buffer, and an unaligned file range occupies every
/// page touched between its first and last byte.
fn splice_pipe_capacity(
    page_size: usize,
    prefix_len: usize,
    offset: u64,
    payload_len: usize,
) -> io::Result<usize> {
    if page_size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Compio pipe page size",
        ));
    }

    let prefix_pages = page_count_for_bytes(page_size, prefix_len)?;
    let payload_pages = if payload_len == 0 {
        0
    } else {
        let payload_span = (offset % page_size as u64)
            .checked_add(u64::try_from(payload_len).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Compio payload length overflow",
                )
            })?)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "Compio pipe range overflow")
            })?;
        let page_size_u64 = page_size as u64;
        let pages = payload_span.checked_add(page_size_u64 - 1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "Compio pipe range overflow")
        })? / page_size_u64;
        usize::try_from(pages).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "Compio pipe pages overflow")
        })?
    };
    prefix_pages
        .checked_add(payload_pages)
        .and_then(|pages| pages.checked_mul(page_size))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Compio pipe size overflow"))
}

pub(super) fn encode_compio_splice_prefix(
    message: &Message,
    payload_len: usize,
    max_frame_size: usize,
) -> IOResult<BytesMut> {
    if !message.data.is_empty() {
        return Err(IOError::create(
            "Compio splice response message already owns an in-memory payload",
        ));
    }
    let limit = max_frame_size.min(MAX_FRAME_SIZE as usize);
    let prefix_len = PROTOCOL_USIZE
        .checked_add(message.header_len())
        .ok_or_else(|| IOError::create("Compio splice prefix length overflow"))?;
    let frame_len = prefix_len
        .checked_add(payload_len)
        .ok_or_else(|| IOError::create("Compio splice frame length overflow"))?;
    let declared_size = frame_len.saturating_sub(std::mem::size_of::<i32>());
    if declared_size > limit {
        return Err(IOError::create(format!(
            "Compio splice response frame {declared_size} exceeds maximum {limit}"
        )));
    }

    let mut prefix = BytesMut::with_capacity(prefix_len);
    message.encode_protocol_with_len(&mut prefix, payload_len);
    if let Some(header) = message.header_bytes() {
        prefix.extend_from_slice(header);
    }
    Ok(prefix)
}

struct CompioSplicePipe {
    read: AsyncFd<File>,
    write: AsyncFd<File>,
    capacity: usize,
}

impl CompioSplicePipe {
    fn new() -> IOResult<Self> {
        let mut fds = [-1; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
            return Err(IOError::with_msg(
                io::Error::last_os_error(),
                "create Compio splice pipe",
            ));
        }
        // SAFETY: pipe2 returned two newly owned descriptors on success. The
        // Files below are the sole owners and close them on every later error.
        let read_file = unsafe { File::from_raw_fd(fds[0]) };
        let write_file = unsafe { File::from_raw_fd(fds[1]) };
        let capacity = unsafe { libc::fcntl(fds[1], libc::F_GETPIPE_SZ) };
        if capacity < 0 {
            return Err(IOError::with_msg(
                io::Error::last_os_error(),
                "read Compio splice pipe capacity",
            ));
        }
        Ok(Self {
            read: AsyncFd::new(read_file)
                .map_err(|error| IOError::with_msg(error, "attach Compio splice pipe reader"))?,
            write: AsyncFd::new(write_file)
                .map_err(|error| IOError::with_msg(error, "attach Compio splice pipe writer"))?,
            capacity: capacity as usize,
        })
    }

    fn read_fd(&self) -> compio::driver::SharedFd<File> {
        self.read.to_shared_fd()
    }

    fn write_fd(&self) -> compio::driver::SharedFd<File> {
        self.write.to_shared_fd()
    }

    fn ensure_capacity(&mut self, required: usize) -> io::Result<()> {
        if self.capacity >= required {
            return Ok(());
        }
        let requested = libc::c_int::try_from(required).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "Compio splice pipe capacity exceeds the platform limit",
            )
        })?;
        // SAFETY: `self.write` owns the live pipe fd for the duration of this
        // same-thread fcntl call; `requested` is validated as a `c_int` above.
        let resized = unsafe { libc::fcntl(self.write.as_raw_fd(), libc::F_SETPIPE_SZ, requested) };
        if resized < 0 {
            return Err(io::Error::last_os_error());
        }
        self.capacity = resized as usize;
        if self.capacity < required {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Compio splice pipe grew to {} bytes, below required capacity {required}",
                    self.capacity
                ),
            ));
        }
        Ok(())
    }

    fn write_prefix(&self, prefix: &[u8]) -> io::Result<()> {
        debug_assert!(prefix.len() <= self.capacity);
        let mut written = 0usize;
        while written < prefix.len() {
            // SAFETY: `self.write` owns a live pipe descriptor, and the prefix
            // remains borrowed for the duration of this nonblocking call.
            let result = unsafe {
                libc::write(
                    self.write.as_raw_fd(),
                    prefix[written..].as_ptr().cast(),
                    prefix.len() - written,
                )
            };
            if result > 0 {
                written += result as usize;
                continue;
            }
            if result == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "Compio splice prefix write made no progress",
                ));
            }
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        Ok(())
    }

    #[cfg(test)]
    fn identity(&self) -> (std::os::fd::RawFd, std::os::fd::RawFd) {
        (self.read.as_raw_fd(), self.write.as_raw_fd())
    }
}

/// Bounded, shard-local splice-pipe resources shared by all Compio connections
/// on one proactor thread. The resource is deliberately `!Send`.
pub(super) struct CompioSplicePool {
    slots: Rc<LocalAdmissionResource>,
    available: RefCell<[VecDeque<CompioSplicePipe>; SPLICE_PIPE_BUCKETS.len()]>,
    page_size: usize,
}

impl CompioSplicePool {
    pub(super) fn new(max_slots: usize) -> Rc<Self> {
        // SAFETY: `_SC_PAGESIZE` is a valid sysconf selector and this call has
        // no borrowed memory or pointer lifetime requirements.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page_size = usize::try_from(page_size)
            .ok()
            .filter(|size| *size > 0)
            .unwrap_or(4096);
        Rc::new(Self {
            slots: LocalAdmissionResource::new(max_slots),
            available: RefCell::new(std::array::from_fn(|_| VecDeque::new())),
            page_size,
        })
    }

    fn required_capacity(
        &self,
        prefix_len: usize,
        offset: u64,
        payload_len: usize,
    ) -> Result<usize, CompioReadError> {
        splice_pipe_capacity(self.page_size, prefix_len, offset, payload_len).map_err(|error| {
            CompioReadError::ordinary(IOError::with_msg(error, "size splice pipe"))
        })
    }

    pub(super) fn close(&self) {
        self.slots.close();
    }

    #[cfg(test)]
    pub(super) fn available_pipe_count(&self) -> usize {
        self.available.borrow().iter().map(VecDeque::len).sum()
    }

    async fn acquire(
        self: &Rc<Self>,
        required_capacity: usize,
        metrics: Option<&CompioShardMetrics>,
    ) -> Result<CompioSpliceLease, CompioReadError> {
        if let Some(metrics) = metrics {
            metrics.record_splice_event("pipe_acquire", "operation");
        }
        if required_capacity > MAX_COMPIO_SPLICE_PIPE_BYTES {
            if let Some(metrics) = metrics {
                metrics.record_splice_event("pipe_acquire", "fallback");
            }
            return Err(CompioReadError::fallback(format!(
                "Compio splice pipe capacity {required_capacity} exceeds policy {}",
                MAX_COMPIO_SPLICE_PIPE_BYTES
            )));
        }
        let permit = match self.slots.try_acquire(1) {
            Ok(permit) => permit,
            Err(LocalAdmissionTryError::NoPermits) => {
                if let Some(metrics) = metrics {
                    metrics.record_splice_event("pipe_acquire", "wait");
                }
                self.slots.acquire(1).await.map_err(|_| {
                    if let Some(metrics) = metrics {
                        metrics.record_splice_event("pipe_acquire", "error");
                    }
                    CompioReadError::cancelled("Compio splice pool closed")
                })?
            }
            Err(LocalAdmissionTryError::Closed) => {
                if let Some(metrics) = metrics {
                    metrics.record_splice_event("pipe_acquire", "error");
                }
                return Err(CompioReadError::cancelled("Compio splice pool closed"));
            }
        };
        let available_pipe = {
            let mut available = self.available.borrow_mut();
            let required_bucket = splice_pipe_bucket(required_capacity);
            available[required_bucket..]
                .iter_mut()
                .find_map(VecDeque::pop_front)
                .or_else(|| {
                    available[..required_bucket]
                        .iter_mut()
                        .find_map(VecDeque::pop_front)
                })
        };
        let mut pipe = match available_pipe {
            Some(pipe) => pipe,
            None => match CompioSplicePipe::new() {
                Ok(pipe) => pipe,
                Err(error) => {
                    if let Some(metrics) = metrics {
                        metrics.record_splice_event("pipe_acquire", "error");
                    }
                    return Err(CompioReadError::ordinary(error));
                }
            },
        };
        if pipe.capacity < required_capacity {
            if let Some(metrics) = metrics {
                metrics.record_splice_event("pipe_acquire", "resize");
            }
        }
        if let Err(error) = pipe.ensure_capacity(required_capacity) {
            if !self.slots.closed.get() {
                self.available.borrow_mut()[splice_pipe_bucket(pipe.capacity)].push_back(pipe);
            }
            if let Some(metrics) = metrics {
                metrics.record_splice_event("pipe_acquire", "fallback");
            }
            return Err(CompioReadError::fallback(format!(
                "Compio splice pipe cannot grow to {required_capacity} bytes: {error}"
            )));
        }
        if let Some(metrics) = metrics {
            metrics.record_splice_event("pipe_acquire", "complete");
        }
        Ok(CompioSpliceLease {
            pool: self.clone(),
            pipe: Some(pipe),
            reusable: true,
            _permit: permit,
        })
    }
}

struct CompioSpliceLease {
    pool: Rc<CompioSplicePool>,
    pipe: Option<CompioSplicePipe>,
    reusable: bool,
    _permit: LocalAdmissionPermit,
}

impl CompioSpliceLease {
    fn pipe(&self) -> &CompioSplicePipe {
        self.pipe.as_ref().expect("Compio splice pipe must exist")
    }

    fn mark_dirty(&mut self) {
        self.reusable = false;
    }

    fn mark_empty(&mut self) {
        self.reusable = true;
    }
}

impl Drop for CompioSpliceLease {
    fn drop(&mut self) {
        let Some(pipe) = self.pipe.take() else {
            return;
        };
        if self.reusable && !self.pool.slots.closed.get() {
            self.pool.available.borrow_mut()[splice_pipe_bucket(pipe.capacity)].push_back(pipe);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LocalAdmissionTryError {
    NoPermits,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LocalAdmissionAcquireError {
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LocalAdmissionWaiterState {
    Waiting,
    Granted,
    Closed,
    Cancelled,
    Completed,
}

struct LocalAdmissionWaiter {
    amount: usize,
    state: Cell<LocalAdmissionWaiterState>,
    waker: RefCell<Option<Waker>>,
}

/// A single-threaded admission resource owned by one Compio shard.
///
/// The uncontended fast path uses `Cell` counters only. A FIFO waiter queue is
/// allocated lazily and consulted only while the resource is contended. Permit
/// drop, waiter cancellation, and closure all restore or reject capacity on the
/// same shard thread.
struct LocalAdmissionResource {
    max: usize,
    available: Cell<usize>,
    waiting: Cell<usize>,
    closed: Cell<bool>,
    waiters: RefCell<VecDeque<Rc<LocalAdmissionWaiter>>>,
}

impl LocalAdmissionResource {
    fn new(max: usize) -> Rc<Self> {
        Rc::new(Self {
            max,
            available: Cell::new(max),
            waiting: Cell::new(0),
            closed: Cell::new(false),
            waiters: RefCell::new(VecDeque::new()),
        })
    }

    fn try_acquire(
        self: &Rc<Self>,
        amount: usize,
    ) -> Result<LocalAdmissionPermit, LocalAdmissionTryError> {
        if self.closed.get() {
            return Err(LocalAdmissionTryError::Closed);
        }
        if amount == 0 || (self.waiting.get() == 0 && amount <= self.available.get()) {
            self.available.set(self.available.get() - amount);
            return Ok(LocalAdmissionPermit {
                resource: self.clone(),
                amount,
            });
        }
        Err(LocalAdmissionTryError::NoPermits)
    }

    fn acquire(self: &Rc<Self>, amount: usize) -> LocalAdmissionAcquire {
        LocalAdmissionAcquire {
            resource: self.clone(),
            amount,
            waiter: None,
            completed: false,
        }
    }

    fn release(&self, amount: usize) {
        let available = self
            .available
            .get()
            .checked_add(amount)
            .expect("Compio local admission balance overflow");
        assert!(
            available <= self.max,
            "Compio local admission released more than its capacity"
        );
        self.available.set(available);
        if self.waiting.get() != 0 {
            self.grant_waiters();
        }
    }

    fn grant_waiters(&self) {
        let mut wakers = Vec::new();
        {
            let mut waiters = self.waiters.borrow_mut();
            while let Some(waiter) = waiters.front() {
                if waiter.state.get() == LocalAdmissionWaiterState::Cancelled {
                    let waiter = waiters.pop_front().expect("front waiter must exist");
                    self.waiting.set(self.waiting.get() - 1);
                    drop(waiter);
                    continue;
                }
                debug_assert_eq!(waiter.state.get(), LocalAdmissionWaiterState::Waiting);
                if waiter.amount > self.available.get() {
                    break;
                }
                let waiter = waiters.pop_front().expect("front waiter must exist");
                self.available.set(self.available.get() - waiter.amount);
                waiter.state.set(LocalAdmissionWaiterState::Granted);
                self.waiting.set(self.waiting.get() - 1);
                let waker = waiter.waker.borrow_mut().take();
                if let Some(waker) = waker {
                    wakers.push(waker);
                }
            }
        }
        for waker in wakers {
            waker.wake();
        }
    }

    fn cancel_waiter(&self, waiter: &Rc<LocalAdmissionWaiter>) {
        match waiter.state.get() {
            LocalAdmissionWaiterState::Waiting => {
                waiter.state.set(LocalAdmissionWaiterState::Cancelled);
                let removed = {
                    let mut waiters = self.waiters.borrow_mut();
                    waiters
                        .iter()
                        .position(|queued| Rc::ptr_eq(queued, waiter))
                        .and_then(|position| waiters.remove(position))
                };
                if removed.is_some() {
                    self.waiting.set(self.waiting.get() - 1);
                    self.grant_waiters();
                }
            }
            LocalAdmissionWaiterState::Granted => {
                waiter.state.set(LocalAdmissionWaiterState::Cancelled);
                self.release(waiter.amount);
            }
            LocalAdmissionWaiterState::Closed
            | LocalAdmissionWaiterState::Cancelled
            | LocalAdmissionWaiterState::Completed => {}
        }
    }

    fn close(&self) {
        if self.closed.replace(true) {
            return;
        }
        let mut wakers = Vec::new();
        {
            let mut waiters = self.waiters.borrow_mut();
            self.waiting.set(0);
            for waiter in waiters.drain(..) {
                waiter.state.set(LocalAdmissionWaiterState::Closed);
                let waker = waiter.waker.borrow_mut().take();
                if let Some(waker) = waker {
                    wakers.push(waker);
                }
            }
        }
        for waker in wakers {
            waker.wake();
        }
    }

    #[cfg(test)]
    fn is_closed(&self) -> bool {
        self.closed.get()
    }

    #[cfg(test)]
    fn available_permits(&self) -> usize {
        self.available.get()
    }
}

struct LocalAdmissionPermit {
    resource: Rc<LocalAdmissionResource>,
    amount: usize,
}

impl Drop for LocalAdmissionPermit {
    fn drop(&mut self) {
        self.resource.release(self.amount);
    }
}

struct LocalAdmissionAcquire {
    resource: Rc<LocalAdmissionResource>,
    amount: usize,
    waiter: Option<Rc<LocalAdmissionWaiter>>,
    completed: bool,
}

impl Future for LocalAdmissionAcquire {
    type Output = Result<LocalAdmissionPermit, LocalAdmissionAcquireError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.completed {
            panic!("Compio local admission future polled after completion");
        }

        if let Some(waiter) = this.waiter.as_ref() {
            match waiter.state.get() {
                LocalAdmissionWaiterState::Waiting => {
                    let mut waker = waiter.waker.borrow_mut();
                    if waker
                        .as_ref()
                        .is_none_or(|saved| !saved.will_wake(cx.waker()))
                    {
                        *waker = Some(cx.waker().clone());
                    }
                    return Poll::Pending;
                }
                LocalAdmissionWaiterState::Granted => {
                    waiter.state.set(LocalAdmissionWaiterState::Completed);
                    let permit = LocalAdmissionPermit {
                        resource: this.resource.clone(),
                        amount: this.amount,
                    };
                    this.completed = true;
                    return Poll::Ready(Ok(permit));
                }
                LocalAdmissionWaiterState::Closed => {
                    waiter.state.set(LocalAdmissionWaiterState::Completed);
                    this.completed = true;
                    return Poll::Ready(Err(LocalAdmissionAcquireError::Closed));
                }
                LocalAdmissionWaiterState::Cancelled | LocalAdmissionWaiterState::Completed => {
                    unreachable!("owned Compio admission waiter changed state unexpectedly")
                }
            }
        }

        match this.resource.try_acquire(this.amount) {
            Ok(permit) => {
                this.completed = true;
                Poll::Ready(Ok(permit))
            }
            Err(LocalAdmissionTryError::Closed) => {
                this.completed = true;
                Poll::Ready(Err(LocalAdmissionAcquireError::Closed))
            }
            Err(LocalAdmissionTryError::NoPermits) => {
                let waiter = Rc::new(LocalAdmissionWaiter {
                    amount: this.amount,
                    state: Cell::new(LocalAdmissionWaiterState::Waiting),
                    waker: RefCell::new(Some(cx.waker().clone())),
                });
                let mut waiters = this.resource.waiters.borrow_mut();
                if this.resource.closed.get() {
                    this.completed = true;
                    return Poll::Ready(Err(LocalAdmissionAcquireError::Closed));
                }
                waiters.push_back(waiter.clone());
                this.resource.waiting.set(this.resource.waiting.get() + 1);
                drop(waiters);
                this.waiter = Some(waiter);
                Poll::Pending
            }
        }
    }
}

impl Drop for LocalAdmissionAcquire {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if let Some(waiter) = self.waiter.take() {
            self.resource.cancel_waiter(&waiter);
        }
    }
}

struct ReusableReadBuffer {
    bytes: BytesMut,
    byte: LocalAdmissionPermit,
    byte_count: usize,
}

#[cfg(feature = "compio-profile")]
#[derive(Default)]
struct CompioReadBufferProfile {
    lookups: Cell<u64>,
    reuse_hits: Cell<u64>,
    reuse_misses: Cell<u64>,
    allocations: Cell<u64>,
    allocated_bytes: Cell<u64>,
    recycled: Cell<u64>,
    recycle_rejected: Cell<u64>,
    peak_retained_capacity: Cell<u64>,
}

struct CompioReadBufferPool {
    reusable: Option<ReusableReadBuffer>,
    recycle_enabled: bool,
    #[cfg(feature = "compio-profile")]
    profile: CompioReadBufferProfile,
}

impl Default for CompioReadBufferPool {
    fn default() -> Self {
        Self::new(true)
    }
}

#[cfg(feature = "compio-profile")]
impl Drop for CompioReadBufferPool {
    fn drop(&mut self) {
        if self.profile.lookups.get() == 0 {
            return;
        }
        log::info!(
            "compio_read_pool_profile lookups={} reuse_hits={} reuse_misses={} allocations={} \
             allocated_bytes={} recycled={} recycle_rejected={} peak_retained_bytes={} \
             retained_bytes={} pool_owner_bytes={}",
            self.profile.lookups.get(),
            self.profile.reuse_hits.get(),
            self.profile.reuse_misses.get(),
            self.profile.allocations.get(),
            self.profile.allocated_bytes.get(),
            self.profile.recycled.get(),
            self.profile.recycle_rejected.get(),
            self.profile.peak_retained_capacity.get(),
            self.reusable
                .as_ref()
                .map(|buffer| buffer.bytes.capacity() as u64)
                .unwrap_or(0),
            std::mem::size_of::<CompioReadBufferPool>(),
        );
    }
}

impl CompioReadBufferPool {
    fn new(recycle_enabled: bool) -> Self {
        Self {
            reusable: None,
            recycle_enabled,
            #[cfg(feature = "compio-profile")]
            profile: CompioReadBufferProfile::default(),
        }
    }

    fn take(&mut self, len: usize) -> Option<ReusableReadBuffer> {
        #[cfg(feature = "compio-profile")]
        self.profile.lookups.set(self.profile.lookups.get() + 1);
        if !self.recycle_enabled {
            drop(self.reusable.take());
            #[cfg(feature = "compio-profile")]
            self.profile
                .reuse_misses
                .set(self.profile.reuse_misses.get() + 1);
            return None;
        }
        // Taking the slot also releases a mismatched retained permit before the
        // replacement read attempts admission.
        let Some(reusable) = self.reusable.take() else {
            #[cfg(feature = "compio-profile")]
            self.profile
                .reuse_misses
                .set(self.profile.reuse_misses.get() + 1);
            return None;
        };
        if reusable.byte_count == len && reusable.bytes.capacity() >= PROTOCOL_USIZE + len {
            #[cfg(feature = "compio-profile")]
            self.profile
                .reuse_hits
                .set(self.profile.reuse_hits.get() + 1);
            Some(reusable)
        } else {
            #[cfg(feature = "compio-profile")]
            self.profile
                .reuse_misses
                .set(self.profile.reuse_misses.get() + 1);
            None
        }
    }

    #[cfg(feature = "compio-profile")]
    fn record_allocation(&self, capacity: usize) {
        self.profile
            .allocations
            .set(self.profile.allocations.get() + 1);
        self.profile
            .allocated_bytes
            .set(self.profile.allocated_bytes.get() + capacity as u64);
    }

    fn put(&mut self, mut bytes: BytesMut, byte: LocalAdmissionPermit, byte_count: usize) {
        if !self.recycle_enabled {
            #[cfg(feature = "compio-profile")]
            self.profile
                .recycle_rejected
                .set(self.profile.recycle_rejected.get() + 1);
            return;
        }
        if byte_count > MAX_REUSABLE_READ_BUFFER_BYTES
            || bytes.capacity() > PROTOCOL_USIZE + MAX_REUSABLE_READ_BUFFER_BYTES
        {
            #[cfg(feature = "compio-profile")]
            self.profile
                .recycle_rejected
                .set(self.profile.recycle_rejected.get() + 1);
            return;
        }
        bytes.clear();
        bytes.resize(PROTOCOL_USIZE, 0);
        #[cfg(feature = "compio-profile")]
        {
            self.profile.recycled.set(self.profile.recycled.get() + 1);
            self.profile.peak_retained_capacity.set(
                self.profile
                    .peak_retained_capacity
                    .get()
                    .max(bytes.capacity() as u64),
            );
        }
        self.reusable = Some(ReusableReadBuffer {
            bytes,
            byte,
            byte_count,
        });
    }
}

/// Per-shard bounds shared by all Compio connections attached to one ring.
///
/// The resources are intentionally `!Send`: all Compio connections for this
/// admission object execute on one pinned runtime thread.
pub(super) struct CompioShardReadAdmission {
    operations: Rc<LocalAdmissionResource>,
    bytes: Rc<LocalAdmissionResource>,
    max_bytes: usize,
    metrics: Option<CompioShardMetrics>,
}

impl CompioShardReadAdmission {
    pub(super) fn new(
        max_operations: usize,
        max_bytes: usize,
        metrics: Option<CompioShardMetrics>,
    ) -> Rc<Self> {
        Rc::new(Self {
            operations: LocalAdmissionResource::new(max_operations),
            bytes: LocalAdmissionResource::new(max_bytes),
            max_bytes,
            metrics,
        })
    }

    pub(super) fn close(&self) {
        self.operations.close();
        self.bytes.close();
    }

    fn read_limit(&self) -> usize {
        self.max_bytes
    }

    #[cfg(test)]
    pub(super) fn available_operations(&self) -> usize {
        self.operations.available_permits()
    }

    #[cfg(test)]
    pub(super) fn available_bytes(&self) -> usize {
        self.bytes.available_permits()
    }
}

/// Cancellation registry for submitted file operations on one shard.
///
/// Each read gets its own `CancelToken`; retaining a single token for all
/// operations would accumulate Compio weak cancellation entries for the
/// lifetime of the shard. The active set is bounded by file-read admission.
pub(super) struct CompioShardReadCancellation {
    active: RefCell<Vec<CancelToken>>,
    cancelled: Cell<bool>,
}

impl CompioShardReadCancellation {
    pub(super) fn new() -> Rc<Self> {
        Rc::new(Self {
            active: RefCell::new(Vec::new()),
            cancelled: Cell::new(false),
        })
    }

    pub(super) fn cancel_all(self: &Rc<Self>) {
        self.cancelled.set(true);
        for token in self.active.borrow_mut().drain(..) {
            token.cancel();
        }
    }

    fn begin(self: &Rc<Self>) -> Result<CompioReadCancellation, CompioReadError> {
        if self.cancelled.get() {
            return Err(CompioReadError::cancelled(
                "Compio read shard is shutting down",
            ));
        }
        let token = CancelToken::new();
        self.active.borrow_mut().push(token.clone());
        Ok(CompioReadCancellation {
            shard: self.clone(),
            token,
        })
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.get()
    }
}

struct CompioReadCancellation {
    shard: Rc<CompioShardReadCancellation>,
    token: CancelToken,
}

impl Drop for CompioReadCancellation {
    fn drop(&mut self) {
        self.token.clone().cancel();
        self.shard
            .active
            .borrow_mut()
            .retain(|token| token != &self.token);
    }
}

/// The shard-local I/O state owned by one Compio connection.
///
/// This type is intentionally `!Send`: it is created after a socket enters its
/// shard and must never cross a Tokio or OS-thread boundary.
pub struct CompioConnectionIo {
    file: RefCell<Option<CompioLocalFile>>,
    read_buffers: Rc<RefCell<CompioReadBufferPool>>,
    admission: Option<Rc<CompioShardReadAdmission>>,
    cancellation: Rc<CompioShardReadCancellation>,
    splice_pool: Option<Rc<CompioSplicePool>>,
    splice_unsupported: Cell<bool>,
    linked_splice: bool,
    max_frame_size: usize,
}

impl CompioConnectionIo {
    #[cfg(test)]
    pub(super) fn new(
        admission: Option<Rc<CompioShardReadAdmission>>,
        cancellation: Rc<CompioShardReadCancellation>,
    ) -> Self {
        Self::with_splice_pool(admission, cancellation, None)
    }

    #[cfg(test)]
    pub(super) fn with_splice_pool(
        admission: Option<Rc<CompioShardReadAdmission>>,
        cancellation: Rc<CompioShardReadCancellation>,
        splice_pool: Option<Rc<CompioSplicePool>>,
    ) -> Self {
        Self::with_splice_pool_and_frame_size(
            admission,
            cancellation,
            splice_pool,
            MAX_FRAME_SIZE as usize,
        )
    }

    #[cfg(test)]
    pub(super) fn with_splice_pool_and_frame_size(
        admission: Option<Rc<CompioShardReadAdmission>>,
        cancellation: Rc<CompioShardReadCancellation>,
        splice_pool: Option<Rc<CompioSplicePool>>,
        max_frame_size: usize,
    ) -> Self {
        Self::with_linked_splice_pool_and_frame_size(
            admission,
            cancellation,
            splice_pool,
            max_frame_size,
            false,
        )
    }

    pub(super) fn with_linked_splice_pool_and_frame_size(
        admission: Option<Rc<CompioShardReadAdmission>>,
        cancellation: Rc<CompioShardReadCancellation>,
        splice_pool: Option<Rc<CompioSplicePool>>,
        max_frame_size: usize,
        linked_splice: bool,
    ) -> Self {
        let recycle_read_buffers = splice_pool.is_none();
        Self {
            file: RefCell::new(None),
            read_buffers: Rc::new(RefCell::new(CompioReadBufferPool::new(
                recycle_read_buffers,
            ))),
            admission,
            cancellation,
            splice_pool,
            splice_unsupported: Cell::new(false),
            linked_splice,
            max_frame_size,
        }
    }

    /// Retire the Compio-owned descriptor when the RPC read session changes.
    pub fn clear_file(&self) {
        self.file.borrow_mut().take();
        self.splice_unsupported.set(false);
    }

    /// Read an exact positional range, selecting the opt-in splice route when
    /// the shard can grow a pipe for the complete ORPC frame. Recoverable
    /// ineligibility falls back before any bytes reach the socket or the Worker
    /// cursor is committed; unsupported file types retain their buffered route.
    pub async fn read_local_file_selected(
        &self,
        seed: Option<std::fs::File>,
        offset: u64,
        len: usize,
        sample_metrics: bool,
        response: &Message,
    ) -> Result<CompioReadResult, CompioReadError> {
        let mut seed = seed;
        if seed.is_some() {
            self.splice_unsupported.set(false);
        }
        let splice_enabled = self.splice_pool.is_some();
        let mut splice_fallback = splice_enabled && self.splice_unsupported.get();
        if splice_enabled && !self.splice_unsupported.get() {
            match self
                .try_splice_local_file(&mut seed, offset, len, sample_metrics, response)
                .await
            {
                Ok(read) => return Ok(CompioReadResult::Splice(read)),
                Err(error) if error.is_fallback() => {
                    if error.is_splice_unsupported() {
                        self.splice_unsupported.set(true);
                    }
                    splice_fallback = true;
                }
                Err(error) => return Err(error),
            }
        }
        let read = self
            .read_local_file(seed, offset, len, sample_metrics)
            .await?;
        Ok(if splice_fallback {
            CompioReadResult::BufferedFallback(read)
        } else {
            CompioReadResult::Buffered(read)
        })
    }

    /// Read an exact positional range on this shard's io_uring instance.
    ///
    /// `seed` is accepted only for the first operation of a read session. The
    /// owned descriptor remains connection-local and is reused thereafter.
    pub async fn read_local_file(
        &self,
        seed: Option<std::fs::File>,
        offset: u64,
        len: usize,
        sample_metrics: bool,
    ) -> Result<CompioReadBytes, CompioReadError> {
        if self.cancellation.is_cancelled() {
            return Err(CompioReadError::cancelled(
                "Compio read shard is shutting down",
            ));
        }
        let admission = self.admission.as_ref().ok_or_else(|| {
            CompioReadError::ordinary(IOError::create(
                "Compio same-shard read is not enabled for this shard",
            ))
        })?;
        if len > admission.read_limit() {
            return Err(CompioReadError::ordinary(IOError::create(format!(
                "Compio read length {len} exceeds the per-shard byte budget"
            ))));
        }

        let operation = match admission.operations.try_acquire(1) {
            Ok(permit) => permit,
            Err(LocalAdmissionTryError::NoPermits) => {
                let wait = admission
                    .metrics
                    .as_ref()
                    .map(|metrics| metrics.admission_wait(CompioReadResource::Operations));
                let result = admission.operations.acquire(1).await;
                drop(wait);
                result.map_err(|_| CompioReadError::cancelled("Compio read admission closed"))?
            }
            Err(LocalAdmissionTryError::Closed) => {
                return Err(CompioReadError::cancelled("Compio read admission closed"));
            }
        };
        let operation = MeteredReadPermit::new(
            operation,
            admission
                .metrics
                .as_ref()
                .map(|metrics| metrics.active_guard(CompioReadResource::Operations, 1)),
            1,
        );
        let reusable = self.read_buffers.borrow_mut().take(len);
        let (bytes, byte) = if let Some(reusable) = reusable {
            (
                reusable.bytes,
                MeteredReadPermit::new(
                    reusable.byte,
                    admission
                        .metrics
                        .as_ref()
                        .map(|metrics| metrics.active_guard(CompioReadResource::Bytes, len)),
                    reusable.byte_count,
                ),
            )
        } else {
            let byte_count = u32::try_from(len).map_err(|_| {
                CompioReadError::ordinary(IOError::create(
                    "Compio read length exceeds admission range",
                ))
            })?;
            let byte = match admission.bytes.try_acquire(byte_count as usize) {
                Ok(permit) => permit,
                Err(LocalAdmissionTryError::NoPermits) => {
                    let wait = admission
                        .metrics
                        .as_ref()
                        .map(|metrics| metrics.admission_wait(CompioReadResource::Bytes));
                    let result = admission.bytes.acquire(byte_count as usize).await;
                    drop(wait);
                    result.map_err(|_| {
                        CompioReadError::cancelled("Compio read byte admission closed")
                    })?
                }
                Err(LocalAdmissionTryError::Closed) => {
                    return Err(CompioReadError::cancelled(
                        "Compio read byte admission closed",
                    ));
                }
            };
            let capacity = PROTOCOL_USIZE + len;
            #[cfg(feature = "compio-profile")]
            self.read_buffers.borrow().record_allocation(capacity);
            let mut bytes = BytesMut::with_capacity(capacity);
            bytes.resize(PROTOCOL_USIZE, 0);
            (
                bytes,
                MeteredReadPermit::new(
                    byte,
                    admission
                        .metrics
                        .as_ref()
                        .map(|metrics| metrics.active_guard(CompioReadResource::Bytes, len)),
                    len,
                ),
            )
        };
        if self.cancellation.is_cancelled() {
            return Err(CompioReadError::cancelled(
                "Compio read shard is shutting down",
            ));
        }

        let cancellation = self.cancellation.begin()?;
        let file = self.file_for_read(seed, sample_metrics)?;
        let admitted = AdmittedReadBuffer::new(bytes, len, operation, byte);
        let started = Instant::now();
        let read = file
            .read_exact(admitted, offset)
            .with_cancel(cancellation.token.clone())
            .fail_fast();
        match read.await {
            Ok(Ok(buffer)) => Ok(buffer.into_read_bytes(
                started.elapsed().as_micros() as u64,
                self.read_buffers.clone(),
            )),
            Ok(Err(error)) => Err(CompioReadError::ordinary(IOError::with_msg(
                error,
                "Compio positional file read",
            ))),
            Err(_) => Err(CompioReadError::cancelled(
                "Compio positional file read was cancelled",
            )),
        }
    }

    async fn try_splice_local_file(
        &self,
        seed: &mut Option<std::fs::File>,
        offset: u64,
        len: usize,
        sample_metrics: bool,
        response: &Message,
    ) -> Result<CompioSpliceBytes, CompioReadError> {
        let Some(pool) = self.splice_pool.clone() else {
            return Err(CompioReadError::fallback(
                "Compio splice read is disabled for this shard",
            ));
        };
        if self.cancellation.is_cancelled() {
            return Err(CompioReadError::cancelled(
                "Compio read shard is shutting down",
            ));
        }
        let admission = self.admission.as_ref().ok_or_else(|| {
            CompioReadError::ordinary(IOError::create(
                "Compio same-shard read is not enabled for this shard",
            ))
        })?;
        if len > admission.read_limit() {
            return Err(CompioReadError::ordinary(IOError::create(format!(
                "Compio read length {len} exceeds the per-shard byte budget"
            ))));
        }

        let prefix = encode_compio_splice_prefix(response, len, self.max_frame_size)
            .map_err(CompioReadError::ordinary)?;
        let frame_len = prefix
            .len()
            .checked_add(len)
            .ok_or_else(|| CompioReadError::ordinary(IOError::create("Compio frame overflow")))?;
        let required_capacity = pool.required_capacity(prefix.len(), offset, len)?;
        let splice_metrics = admission
            .metrics
            .as_ref()
            .filter(|_| sample_metrics)
            .cloned();
        let pipe_timer = splice_metrics
            .as_ref()
            .map(|metrics| metrics.splice_stage_timer("pipe_acquire"));
        let mut lease = pool
            .acquire(required_capacity, splice_metrics.as_ref())
            .await?;
        drop(pipe_timer);

        // Pipe-first avoids retaining operation/byte admission while waiting for
        // a pipe slot; after the lease, use the same operation -> byte order as
        // buffered reads.
        // TODO: Add diagnostics for a mixed-size convoy where a pipe is held while
        // byte admission waits and a smaller fitting request is blocked. Only add
        // fit-aware multi-resource coordination if real workload data shows it.
        let admission_timer = splice_metrics
            .as_ref()
            .map(|metrics| metrics.splice_stage_timer("splice_admission"));
        let operation = match admission.operations.try_acquire(1) {
            Ok(permit) => permit,
            Err(LocalAdmissionTryError::NoPermits) => {
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("splice_admission", "operation_wait");
                }
                let wait = admission
                    .metrics
                    .as_ref()
                    .map(|metrics| metrics.admission_wait(CompioReadResource::Operations));
                let result = admission.operations.acquire(1).await;
                drop(wait);
                result.map_err(|_| CompioReadError::cancelled("Compio read admission closed"))?
            }
            Err(LocalAdmissionTryError::Closed) => {
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("splice_admission", "closed");
                }
                return Err(CompioReadError::cancelled("Compio read admission closed"));
            }
        };
        if let Some(metrics) = &splice_metrics {
            metrics.record_splice_event("splice_admission", "operation_acquired");
        }
        let operation = MeteredReadPermit::new(
            operation,
            admission
                .metrics
                .as_ref()
                .map(|metrics| metrics.active_guard(CompioReadResource::Operations, 1)),
            1,
        );
        let byte = match admission.bytes.try_acquire(len) {
            Ok(permit) => permit,
            Err(LocalAdmissionTryError::NoPermits) => {
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("splice_admission", "byte_wait");
                }
                let wait = admission
                    .metrics
                    .as_ref()
                    .map(|metrics| metrics.admission_wait(CompioReadResource::Bytes));
                let result = admission.bytes.acquire(len).await;
                drop(wait);
                result
                    .map_err(|_| CompioReadError::cancelled("Compio read byte admission closed"))?
            }
            Err(LocalAdmissionTryError::Closed) => {
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("splice_admission", "closed");
                }
                return Err(CompioReadError::cancelled(
                    "Compio read byte admission closed",
                ));
            }
        };
        if let Some(metrics) = &splice_metrics {
            metrics.record_splice_event("splice_admission", "byte_acquired");
        }
        let byte = MeteredReadPermit::new(
            byte,
            admission
                .metrics
                .as_ref()
                .map(|metrics| metrics.active_guard(CompioReadResource::Bytes, len)),
            len,
        );
        drop(admission_timer);

        if self.cancellation.is_cancelled() {
            return Err(CompioReadError::cancelled(
                "Compio read shard is shutting down",
            ));
        }
        let file = self.file_for_read(seed.take(), sample_metrics)?;
        let cancellation = self.cancellation.begin()?;
        // Once prefix staging starts, any failure or cancellation discards this
        // pipe. A recoverable unsupported-splice error may retry only before any
        // payload byte transfers; partial failures never fall back.
        lease.mark_dirty();
        let prefix_len = prefix.len();
        let started = Instant::now();
        let prefix_timer = splice_metrics
            .as_ref()
            .map(|metrics| metrics.splice_stage_timer("prefix_stage"));
        lease.pipe().write_prefix(&prefix).map_err(|error| {
            CompioReadError::ordinary(IOError::with_msg(error, "Compio splice prefix write"))
        })?;
        drop(prefix_timer);
        if self.linked_splice {
            return Ok(CompioSpliceBytes {
                lease,
                cancellation,
                byte,
                operation: Some(operation),
                linked: Some(CompioLinkedSplice { file, offset }),
                metrics: splice_metrics,
                prefix,
                sampled: sample_metrics,
                len,
                prefix_len,
                frame_len,
                used_us: started.elapsed().as_micros() as u64,
            });
        }
        let staged_token = cancellation.token.clone();
        let file_stage_timer = splice_metrics
            .as_ref()
            .map(|metrics| metrics.splice_stage_timer("file_splice"));
        let staged = async {
            let mut completed = 0usize;
            while completed < len {
                let position = offset.checked_add(completed as u64).ok_or_else(|| {
                    (
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "Compio splice offset overflow",
                        ),
                        completed,
                    )
                })?;
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("file_splice", "operation");
                }
                let remaining = len - completed;
                match file
                    .splice_at(lease.pipe().write_fd(), position, remaining)
                    .await
                {
                    Ok(0) => {
                        if let Some(metrics) = &splice_metrics {
                            metrics.record_splice_event("file_splice", "zero");
                        }
                        return Err((
                            io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "Compio file-to-pipe splice reached EOF",
                            ),
                            completed,
                        ));
                    }
                    Ok(amount) => {
                        if let Some(metrics) = &splice_metrics {
                            metrics.record_splice_event("file_splice", "complete");
                            if amount < remaining {
                                metrics.record_splice_event("file_splice", "partial");
                            }
                        }
                        completed += amount;
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        if let Some(metrics) = &splice_metrics {
                            metrics.record_splice_event("file_splice", "eagain");
                        }
                        return Err((error, completed));
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                        if let Some(metrics) = &splice_metrics {
                            metrics.record_splice_event("file_splice", "interrupted");
                        }
                    }
                    Err(error) => {
                        if let Some(metrics) = &splice_metrics {
                            metrics.record_splice_event("file_splice", "error");
                        }
                        return Err((error, completed));
                    }
                }
            }
            Ok::<(), (io::Error, usize)>(())
        }
        .with_cancel(staged_token.clone());

        let staged_result = staged.await;
        drop(file_stage_timer);
        if staged_token.is_cancelled() {
            return Err(CompioReadError::cancelled(
                "Compio frame-to-pipe staging was cancelled",
            ));
        }
        match staged_result {
            Ok(()) => {
                // Operation admission covers file staging only. Byte admission
                // moves with the pipe payload and stays charged until the frame
                // drains to the socket, keeping max read bytes and byte pressure
                // consistent across buffered and splice routes.
                drop(operation);
                Ok(CompioSpliceBytes {
                    lease,
                    cancellation,
                    byte,
                    operation: None,
                    linked: None,
                    metrics: splice_metrics,
                    prefix,
                    sampled: sample_metrics,
                    len,
                    prefix_len,
                    frame_len,
                    used_us: started.elapsed().as_micros() as u64,
                })
            }
            Err((error, completed)) if completed == 0 && splice_unsupported_error(&error) => {
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("file_splice", "fallback");
                }
                Err(CompioReadError::splice_unsupported(error.to_string()))
            }
            Err((error, completed)) if completed == 0 && splice_fallback_error(&error) => {
                if let Some(metrics) = &splice_metrics {
                    metrics.record_splice_event("file_splice", "fallback");
                }
                Err(CompioReadError::fallback(error.to_string()))
            }
            Err((error, _)) => Err(CompioReadError::ordinary(IOError::with_msg(
                error,
                "Compio file-to-pipe splice",
            ))),
        }
    }

    fn file_for_read(
        &self,
        seed: Option<std::fs::File>,
        sample_metrics: bool,
    ) -> Result<CompioLocalFile, CompioReadError> {
        if let Some(seed) = seed {
            let metrics = self
                .admission
                .as_ref()
                .and_then(|admission| admission.metrics.clone());
            let file = CompioLocalFile::new(seed, metrics, sample_metrics)
                .map_err(CompioReadError::ordinary)?;
            self.file.borrow_mut().replace(file.clone());
            self.splice_unsupported.set(false);
            return Ok(file);
        }
        self.file
            .borrow()
            .clone()
            .map(|mut file| {
                file.sample_metrics = sample_metrics;
                file
            })
            .ok_or_else(|| {
                CompioReadError::ordinary(IOError::create(
                    "Compio read session has no attached local file",
                ))
            })
    }
}

#[derive(Clone)]
struct CompioLocalFile {
    inner: AsyncFd<std::fs::File>,
    metrics: Option<CompioShardMetrics>,
    sample_metrics: bool,
}

impl CompioLocalFile {
    fn new(
        file: std::fs::File,
        metrics: Option<CompioShardMetrics>,
        sample_metrics: bool,
    ) -> IOResult<Self> {
        AsyncFd::new(file)
            .map(|inner| Self {
                inner,
                metrics,
                sample_metrics,
            })
            .map_err(|error| IOError::with_msg(error, "attach local file to Compio shard"))
    }

    async fn splice_at(
        &self,
        output: compio::driver::SharedFd<File>,
        position: u64,
        len: usize,
    ) -> io::Result<usize> {
        let position = i64::try_from(position).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "Compio splice offset overflow")
        })?;
        let operation = Splice::new(
            self.inner.to_shared_fd(),
            position,
            output,
            -1,
            len,
            SpliceFlags::NONBLOCK,
        );
        let submission = self
            .metrics
            .as_ref()
            .filter(|_| self.sample_metrics)
            .map(|metrics| metrics.io_submission_timer());
        let submitted = compio::runtime::submit(operation);
        if let Some(metrics) = &self.metrics {
            metrics.record_io_submit();
        }
        drop(submission);
        let completion = self
            .metrics
            .as_ref()
            .filter(|_| self.sample_metrics)
            .map(|metrics| metrics.io_completion_timer());
        let BufResult(result, _operation) = submitted.await;
        drop(completion);
        if let Some(metrics) = &self.metrics {
            metrics.record_io_complete();
            if result.is_err() {
                metrics.record_io_error();
            }
        }
        result
    }

    async fn read_exact(
        &self,
        mut buffer: AdmittedReadBuffer,
        offset: u64,
    ) -> io::Result<AdmittedReadBuffer> {
        let len = buffer.capacity();
        let mut read = 0usize;
        while read < len {
            let position = offset.checked_add(read as u64).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "Compio read offset overflow")
            })?;
            let slice = buffer.slice(PROTOCOL_USIZE + read..PROTOCOL_USIZE + len);
            let BufResult(result, returned) = self.read_at(slice, position).await;
            buffer = returned.into_inner();
            let completed = result?;
            if completed == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Compio positional file read reached EOF",
                ));
            }
            read += completed;
        }
        Ok(buffer)
    }
}

impl AsyncReadAt for CompioLocalFile {
    async fn read_at<T: IoBufMut>(&self, buffer: T, pos: u64) -> BufResult<usize, T> {
        let fd = self.inner.to_shared_fd();
        let operation = ReadAt::new(fd, pos, buffer);
        let submission = self
            .metrics
            .as_ref()
            .filter(|_| self.sample_metrics)
            .map(|metrics| metrics.io_submission_timer());
        let submitted = compio::runtime::submit(operation);
        if let Some(metrics) = &self.metrics {
            metrics.record_io_submit();
        }
        drop(submission);
        let completion = self
            .metrics
            .as_ref()
            .filter(|_| self.sample_metrics)
            .map(|metrics| metrics.io_completion_timer());
        let result = submitted.await.into_inner();
        drop(completion);
        if let Some(metrics) = &self.metrics {
            metrics.record_io_complete();
            if result.0.is_err() {
                metrics.record_io_error();
            }
        }
        unsafe { result.map_advanced() }
    }
}

struct MeteredReadPermit {
    permit: LocalAdmissionPermit,
    active: Option<GaugeGuard>,
    amount: usize,
}

impl MeteredReadPermit {
    fn new(permit: LocalAdmissionPermit, active: Option<GaugeGuard>, amount: usize) -> Self {
        Self {
            permit,
            active,
            amount,
        }
    }

    fn into_reusable(self) -> (LocalAdmissionPermit, usize) {
        let Self {
            permit,
            active,
            amount,
        } = self;
        // The semaphore permit stays charged while pooled, but the pressure
        // gauge represents an active request and must be removed while idle.
        drop(active);
        (permit, amount)
    }
}

struct AdmittedReadBuffer {
    bytes: BytesMut,
    target_len: usize,
    _operation: MeteredReadPermit,
    byte: Option<MeteredReadPermit>,
}

impl AdmittedReadBuffer {
    fn new(
        bytes: BytesMut,
        len: usize,
        operation: MeteredReadPermit,
        byte: MeteredReadPermit,
    ) -> Self {
        debug_assert_eq!(bytes.len(), PROTOCOL_USIZE);
        debug_assert!(bytes.capacity() >= PROTOCOL_USIZE + len);
        Self {
            bytes,
            target_len: len,
            _operation: operation,
            byte: Some(byte),
        }
    }

    fn capacity(&self) -> usize {
        self.target_len
    }

    fn into_read_bytes(
        mut self,
        used_us: u64,
        read_buffers: Rc<RefCell<CompioReadBufferPool>>,
    ) -> CompioReadBytes {
        let payload = self.bytes.split_off(PROTOCOL_USIZE);
        CompioReadBytes {
            bytes: payload,
            frame_prefix: self.bytes,
            byte: self.byte.take().expect("read byte permit must exist"),
            read_buffers,
            used_us,
        }
    }
}

impl IoBuf for AdmittedReadBuffer {
    fn as_init(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

impl IoBufMut for AdmittedReadBuffer {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        IoBufMut::as_uninit(&mut self.bytes)
    }
}

impl SetLen for AdmittedReadBuffer {
    unsafe fn set_len(&mut self, len: usize) {
        unsafe { self.bytes.set_len(len) }
    }
}

struct CompioLinkedSplice {
    file: CompioLocalFile,
    offset: u64,
}

/// A splice frame whose pipe and byte admission remain live through the socket
/// write. Legacy frames contain the full prefix and payload; linked frames
/// contain only the prefix until the linked file/socket pair completes.
pub struct CompioSpliceBytes {
    lease: CompioSpliceLease,
    cancellation: CompioReadCancellation,
    byte: MeteredReadPermit,
    operation: Option<MeteredReadPermit>,
    linked: Option<CompioLinkedSplice>,
    metrics: Option<CompioShardMetrics>,
    prefix: BytesMut,
    sampled: bool,
    len: usize,
    prefix_len: usize,
    frame_len: usize,
    used_us: u64,
}

impl CompioSpliceBytes {
    pub fn into_parts(self) -> (CompioSplicePayload, u64) {
        (
            CompioSplicePayload {
                lease: self.lease,
                cancellation: self.cancellation,
                byte: Some(self.byte),
                operation: self.operation,
                linked: self.linked,
                metrics: self.metrics,
                prefix: self.prefix,
                sampled: self.sampled,
                len: self.len,
                prefix_len: self.prefix_len,
                frame_len: self.frame_len,
                remaining: self.frame_len,
            },
            self.used_us,
        )
    }
}

pub enum CompioReadResult {
    Buffered(CompioReadBytes),
    BufferedFallback(CompioReadBytes),
    Splice(CompioSpliceBytes),
}

pub struct CompioSplicePayload {
    lease: CompioSpliceLease,
    cancellation: CompioReadCancellation,
    byte: Option<MeteredReadPermit>,
    operation: Option<MeteredReadPermit>,
    linked: Option<CompioLinkedSplice>,
    metrics: Option<CompioShardMetrics>,
    prefix: BytesMut,
    sampled: bool,
    len: usize,
    prefix_len: usize,
    frame_len: usize,
    remaining: usize,
}

impl CompioSplicePayload {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_linked(&self) -> bool {
        self.linked.is_some()
    }

    pub(crate) fn prefix_len(&self) -> usize {
        self.prefix_len
    }

    pub(crate) fn prefix_matches(&self, protocol: &[u8], header: Option<&[u8]>) -> bool {
        let prefix = self.prefix.as_ref();
        prefix.starts_with(protocol) && &prefix[protocol.len()..] == header.unwrap_or_default()
    }

    pub(crate) fn record_splice_event(&self, phase: &'static str, event: &'static str) {
        if let Some(metrics) = self.metrics.as_ref().filter(|_| self.sampled) {
            metrics.record_splice_event(phase, event);
        }
    }

    pub(crate) fn record_splice_events(
        &self,
        phase: &'static str,
        event: &'static str,
        count: usize,
    ) {
        if let Some(metrics) = self.metrics.as_ref().filter(|_| self.sampled) {
            if count != 0 {
                metrics.record_splice_events(phase, event, count);
            }
        }
    }

    pub(crate) fn splice_stage_timer(&self, stage: &'static str) -> Option<RpcMetricTimer> {
        self.metrics
            .as_ref()
            .filter(|_| self.sampled)
            .map(|metrics| metrics.splice_stage_timer(stage))
    }

    pub(crate) fn frame_len(&self) -> usize {
        self.frame_len
    }

    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }

    pub(crate) fn read_fd(&self) -> compio::driver::SharedFd<File> {
        self.lease.pipe().read_fd()
    }

    pub(crate) fn write_fd(&self) -> compio::driver::SharedFd<File> {
        self.lease.pipe().write_fd()
    }

    pub(crate) fn take_linked_file(&mut self) -> Option<(compio::driver::SharedFd<File>, u64)> {
        self.linked
            .take()
            .map(|linked| (linked.file.inner.to_shared_fd(), linked.offset))
    }

    pub(crate) fn cancellation_token(&self) -> CancelToken {
        self.cancellation.token.clone()
    }

    pub(crate) fn advance(&mut self, amount: usize) -> io::Result<()> {
        self.remaining = self.remaining.checked_sub(amount).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Compio socket splice transferred more bytes than staged",
            )
        })?;
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> io::Result<()> {
        if self.remaining != 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "Compio socket splice completed before its payload drained",
            ));
        }
        drop(self.byte.take());
        drop(self.operation.take());
        self.record_splice_event("socket_splice", "success");
        self.lease.mark_empty();
        Ok(())
    }
}

/// A completed read buffer whose byte permit remains live until network send.
pub struct CompioReadBytes {
    bytes: BytesMut,
    frame_prefix: BytesMut,
    byte: MeteredReadPermit,
    read_buffers: Rc<RefCell<CompioReadBufferPool>>,
    used_us: u64,
}

impl CompioReadBytes {
    pub fn into_parts(self) -> (BytesMut, CompioReadGuard, u64) {
        (
            self.bytes,
            CompioReadGuard {
                frame_prefix: Some(self.frame_prefix),
                byte: self.byte,
                read_buffers: self.read_buffers,
            },
            self.used_us,
        )
    }
}

/// Holds the per-shard byte charge and contiguous frame prefix through send.
pub struct CompioReadGuard {
    frame_prefix: Option<BytesMut>,
    byte: MeteredReadPermit,
    read_buffers: Rc<RefCell<CompioReadBufferPool>>,
}

impl CompioReadGuard {
    pub(crate) fn take_frame_prefix(&mut self) -> IOResult<BytesMut> {
        self.frame_prefix
            .take()
            .ok_or_else(|| IOError::create("Compio read frame prefix was already consumed"))
    }

    pub(crate) fn recycle(mut self, buffer: Option<BytesMut>) {
        let reusable = match self.frame_prefix.take() {
            Some(mut prefix) => buffer.and_then(|payload| {
                if prefix.try_unsplit(payload).is_ok() {
                    Some(prefix)
                } else {
                    None
                }
            }),
            None => buffer,
        };
        if let Some(bytes) = reusable {
            let (byte, byte_count) = self.byte.into_reusable();
            self.read_buffers.borrow_mut().put(bytes, byte, byte_count);
        }
    }
}

/// Result returned by the shard-local Worker handler hook.
pub enum CompioDispatch {
    /// Execute the existing synchronous dispatch path with the unchanged
    /// request.
    Fallback(Message),
    /// A same-shard read completed and owns any response-byte admission.
    Handled(CompioResponse),
    /// Cancellation/shutdown or an ownership invariant failure; close the
    /// connection instead of creating an ordinary protocol response.
    Abort(IOError),
}

pub(crate) enum CompioReadPayload {
    Buffered(CompioReadGuard),
    Splice(CompioSplicePayload),
}

/// A normal Compio response plus an optional external payload owner.
pub struct CompioResponse {
    message: Message,
    read_payload: Option<CompioReadPayload>,
}

impl CompioResponse {
    pub fn from_message(message: Message) -> Self {
        Self {
            message,
            read_payload: None,
        }
    }

    pub fn with_read_guard(message: Message, byte_guard: CompioReadGuard) -> Self {
        Self {
            message,
            read_payload: Some(CompioReadPayload::Buffered(byte_guard)),
        }
    }

    pub fn with_splice_payload(message: Message, payload: CompioSplicePayload) -> Self {
        Self {
            message,
            read_payload: Some(CompioReadPayload::Splice(payload)),
        }
    }

    pub(crate) fn payload_len(&self) -> usize {
        match self.read_payload.as_ref() {
            Some(CompioReadPayload::Splice(payload)) => payload.len(),
            Some(CompioReadPayload::Buffered(_)) | None => self.message.data_len(),
        }
    }

    pub(crate) fn into_parts(mut self) -> (Message, Option<CompioReadPayload>) {
        (
            std::mem::replace(&mut self.message, Message::empty()),
            self.read_payload.take(),
        )
    }

    pub(crate) fn from_parts(message: Message, read_payload: Option<CompioReadPayload>) -> Self {
        Self {
            message,
            read_payload,
        }
    }

    pub(crate) fn requires_compio_completion(&self) -> bool {
        matches!(
            self.read_payload,
            Some(CompioReadPayload::Splice(ref payload)) if payload.is_linked()
        )
    }

    pub(crate) fn not_empty(&self) -> bool {
        self.message.not_empty()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CompioReadErrorKind {
    Ordinary,
    Cancelled,
    Fallback,
    SpliceUnsupported,
}

/// Error from admission, attachment, or positional file completion.
#[derive(Debug)]
pub struct CompioReadError {
    kind: CompioReadErrorKind,
    error: IOError,
}

impl CompioReadError {
    fn ordinary(error: impl Into<IOError>) -> Self {
        Self {
            kind: CompioReadErrorKind::Ordinary,
            error: error.into(),
        }
    }

    fn cancelled(message: impl Into<String>) -> Self {
        Self {
            kind: CompioReadErrorKind::Cancelled,
            error: IOError::create(message.into()),
        }
    }

    fn fallback(message: impl Into<String>) -> Self {
        Self {
            kind: CompioReadErrorKind::Fallback,
            error: IOError::create(message.into()),
        }
    }

    fn splice_unsupported(message: impl Into<String>) -> Self {
        Self {
            kind: CompioReadErrorKind::SpliceUnsupported,
            error: IOError::create(message.into()),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.kind == CompioReadErrorKind::Cancelled
    }

    pub fn is_fallback(&self) -> bool {
        matches!(
            self.kind,
            CompioReadErrorKind::Fallback | CompioReadErrorKind::SpliceUnsupported
        )
    }

    fn is_splice_unsupported(&self) -> bool {
        self.kind == CompioReadErrorKind::SpliceUnsupported
    }

    pub fn into_io(self) -> IOError {
        self.error
    }
}

fn splice_unsupported_error(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::Unsupported
        || matches!(
            error.raw_os_error(),
            Some(libc::EINVAL)
                | Some(libc::EOPNOTSUPP)
                | Some(libc::ENOSYS)
                | Some(libc::EXDEV)
                | Some(libc::ESPIPE)
        )
}

fn splice_fallback_error(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::WouldBlock || splice_unsupported_error(error)
}

impl Display for CompioReadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.error, f)
    }
}

impl std::error::Error for CompioReadError {}

#[cfg(test)]
mod tests {
    use super::{
        encode_compio_splice_prefix, splice_fallback_error, splice_pipe_bucket,
        splice_pipe_capacity, splice_unsupported_error, CompioConnectionIo, CompioLocalFile,
        CompioReadBufferPool, CompioReadResult, CompioShardReadAdmission,
        CompioShardReadCancellation, CompioSplicePipe, CompioSplicePool, LocalAdmissionResource,
        LocalAdmissionTryError, MAX_COMPIO_SPLICE_PIPE_BYTES, MAX_REUSABLE_READ_BUFFER_BYTES,
        PROTOCOL_USIZE,
    };
    use crate::message::Builder;
    use crate::server::rpc_metrics::CompioShardMetrics;
    use bytes::BytesMut;
    use compio::io::AsyncReadAt;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::rc::Rc;

    #[test]
    fn splice_capacity_accounts_for_prefix_and_file_page_ranges() {
        let page = 4096;
        assert_eq!(
            splice_pipe_capacity(page, 22, 0, 16 * page - 22).unwrap(),
            17 * page
        );
        assert_eq!(
            splice_pipe_capacity(page, 22, (page - 6) as u64, page).unwrap(),
            3 * page
        );
        assert_eq!(splice_pipe_capacity(page, 22, 0, 0).unwrap(), page);
    }

    #[test]
    fn recoverable_splice_errors_are_classified_as_fallback() {
        for errno in [
            libc::EAGAIN,
            libc::EINVAL,
            libc::EOPNOTSUPP,
            libc::ENOSYS,
            libc::EXDEV,
            libc::ESPIPE,
        ] {
            let error = std::io::Error::from_raw_os_error(errno);
            assert!(splice_fallback_error(&error));
        }
        assert!(!splice_unsupported_error(
            &std::io::Error::from_raw_os_error(libc::EAGAIN)
        ));
        for errno in [
            libc::EINVAL,
            libc::EOPNOTSUPP,
            libc::ENOSYS,
            libc::EXDEV,
            libc::ESPIPE,
        ] {
            assert!(splice_unsupported_error(
                &std::io::Error::from_raw_os_error(errno)
            ));
        }
        assert!(!splice_fallback_error(&std::io::Error::from_raw_os_error(
            libc::EIO,
        )));
    }

    #[test]
    fn file_side_eagain_falls_back_after_one_submission() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"data").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let metrics = CompioShardMetrics::new(true, 9912).unwrap();
            let eagain_before = metrics.splice_event_count("file_splice", "eagain");
            let admission = CompioShardReadAdmission::new(1, 64 * 1024, Some(metrics.clone()));
            let pool = CompioSplicePool::new(1);
            let response = Builder::new_rpc(7).req_id(101).build().success();
            let prefix = encode_compio_splice_prefix(&response, 4, 64 * 1024).unwrap();
            let required = splice_pipe_capacity(pool.page_size, prefix.len(), 0, 4).unwrap();
            let mut pipe = CompioSplicePipe::new().unwrap();
            pipe.ensure_capacity(required).unwrap();
            let fill = pipe.capacity - prefix.len();
            let filler = vec![0xa5; fill];
            let mut written = 0usize;
            while written < filler.len() {
                let result = unsafe {
                    libc::write(
                        compio::driver::AsRawFd::as_raw_fd(&pipe.write),
                        filler[written..].as_ptr().cast(),
                        filler.len() - written,
                    )
                };
                assert!(result > 0);
                written += result as usize;
            }
            pool.available.borrow_mut()[splice_pipe_bucket(pipe.capacity)].push_back(pipe);

            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(pool.clone()),
            );
            let selected = io
                .read_local_file_selected(Some(seed), 0, 4, true, &response)
                .await
                .unwrap();
            let CompioReadResult::BufferedFallback(read) = selected else {
                panic!("file-side EAGAIN did not use buffered fallback")
            };
            let (actual, guard, _) = read.into_parts();
            assert_eq!(actual.as_ref(), b"data");
            assert_eq!(
                metrics.splice_event_count("file_splice", "eagain") - eagain_before,
                1
            );
            assert_eq!(pool.available_pipe_count(), 0);
            assert_eq!(admission.available_operations(), 1);
            drop(guard);
            assert_eq!(admission.available_bytes(), 64 * 1024);
            assert!(io.read_buffers.borrow().reusable.is_none());
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn splice_pipe_capacity_uses_next_bucket() {
        assert_eq!(splice_pipe_bucket(8 * 1024), 0);
        assert_eq!(splice_pipe_bucket(8 * 1024 + 1), 1);
        assert_eq!(splice_pipe_bucket(65 * 1024), 4);
        assert_eq!(splice_pipe_bucket(256 * 1024), 5);
        assert_eq!(splice_pipe_bucket(MAX_COMPIO_SPLICE_PIPE_BYTES), 6);
    }

    #[test]
    fn splice_pool_selects_smallest_sufficient_bucket() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let pool = CompioSplicePool::new(2);
            let small = CompioSplicePipe::new().unwrap();
            let mut large = CompioSplicePipe::new().unwrap();
            large.ensure_capacity(256 * 1024).unwrap();
            let small_identity = small.identity();
            let large_identity = large.identity();
            {
                let mut available = pool.available.borrow_mut();
                available[splice_pipe_bucket(small.capacity)].push_back(small);
                available[splice_pipe_bucket(large.capacity)].push_back(large);
            }

            let lease = pool.acquire(128 * 1024, None).await.unwrap();
            assert_eq!(lease.pipe().identity(), large_identity);
            drop(lease);
            let lease = pool.acquire(8 * 1024, None).await.unwrap();
            assert_eq!(lease.pipe().identity(), small_identity);
        });
    }

    #[test]
    fn splice_pool_is_bounded_grows_and_reuses_exclusive_pipe_slots() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let pool = CompioSplicePool::new(1);
            let required =
                splice_pipe_capacity(pool.page_size, PROTOCOL_USIZE, 13, 256 * 1024).unwrap();
            let first = pool.acquire(required, None).await.unwrap();
            let first_fd = first.pipe().identity();
            assert!(first.pipe().capacity >= required);

            let mut next = Box::pin(pool.acquire(PROTOCOL_USIZE, None));
            assert!(matches!(
                futures::poll!(next.as_mut()),
                std::task::Poll::Pending
            ));
            let grown_capacity = first.pipe().capacity;
            drop(first);

            let reused = next.await.unwrap();
            assert_eq!(reused.pipe().identity(), first_fd);
            assert_eq!(reused.pipe().capacity, grown_capacity);
            drop(reused);

            pool.close();
            assert!(pool.acquire(PROTOCOL_USIZE, None).await.is_err());
        });
    }

    #[test]
    fn disabled_connection_has_no_splice_pool() {
        let io = CompioConnectionIo::new(None, CompioShardReadCancellation::new());
        assert!(io.splice_pool.is_none());
    }

    #[test]
    fn admission_closes_waiters_and_preserves_limit() {
        let admission = CompioShardReadAdmission::new(2, 1024, None);
        assert_eq!(admission.read_limit(), 1024);
        admission.close();
        assert!(admission.operations.is_closed());
        assert!(admission.bytes.is_closed());
    }

    #[test]
    fn local_admission_enforces_257th_operation_wait() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let resource = LocalAdmissionResource::new(256);
            let held: Vec<_> = (0..256).map(|_| resource.try_acquire(1).unwrap()).collect();
            let mut next = Box::pin(resource.acquire(1));

            assert!(matches!(
                futures::poll!(next.as_mut()),
                std::task::Poll::Pending
            ));
            assert_eq!(resource.available_permits(), 0);
            assert_eq!(resource.waiting.get(), 1);

            drop(held);
            let permit = match futures::poll!(next.as_mut()) {
                std::task::Poll::Ready(Ok(permit)) => permit,
                _ => panic!("257th operation did not receive released capacity"),
            };
            drop(permit);
            assert_eq!(resource.available_permits(), 256);
            assert_eq!(resource.waiting.get(), 0);
        });
    }

    #[test]
    fn local_admission_preserves_fifo_and_combined_capacity() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let resource = LocalAdmissionResource::new(3);
            let first_held = resource.try_acquire(1).unwrap();
            let second_held = resource.try_acquire(2).unwrap();
            let mut large_waiter = Box::pin(resource.acquire(3));
            let mut small_waiter = Box::pin(resource.acquire(1));

            assert!(matches!(
                futures::poll!(large_waiter.as_mut()),
                std::task::Poll::Pending
            ));
            assert!(matches!(
                futures::poll!(small_waiter.as_mut()),
                std::task::Poll::Pending
            ));
            let zero_permit = resource.try_acquire(0).unwrap();
            drop(zero_permit);

            drop(first_held);
            assert!(matches!(
                futures::poll!(large_waiter.as_mut()),
                std::task::Poll::Pending
            ));
            assert!(matches!(
                futures::poll!(small_waiter.as_mut()),
                std::task::Poll::Pending
            ));

            drop(second_held);
            let large_permit = match futures::poll!(large_waiter.as_mut()) {
                std::task::Poll::Ready(Ok(permit)) => permit,
                _ => panic!("first waiter was not granted capacity"),
            };
            assert!(matches!(
                futures::poll!(small_waiter.as_mut()),
                std::task::Poll::Pending
            ));

            drop(large_permit);
            let small_permit = match futures::poll!(small_waiter.as_mut()) {
                std::task::Poll::Ready(Ok(permit)) => permit,
                _ => panic!("second waiter was not granted after the first released"),
            };
            drop(small_permit);
            assert_eq!(resource.available_permits(), 3);
        });
    }

    #[test]
    fn cancelled_local_waiters_restore_their_queue_and_capacity() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let resource = LocalAdmissionResource::new(1);
            let held = resource.try_acquire(1).unwrap();
            let mut cancelled = Box::pin(resource.acquire(1));
            let mut next = Box::pin(resource.acquire(1));

            assert!(matches!(
                futures::poll!(cancelled.as_mut()),
                std::task::Poll::Pending
            ));
            assert!(matches!(
                futures::poll!(next.as_mut()),
                std::task::Poll::Pending
            ));
            drop(cancelled);
            drop(held);

            let permit = match futures::poll!(next.as_mut()) {
                std::task::Poll::Ready(Ok(permit)) => permit,
                _ => panic!("remaining waiter did not receive cancelled capacity"),
            };
            drop(permit);
            assert_eq!(resource.available_permits(), 1);

            let held = resource.try_acquire(1).unwrap();
            let mut granted_then_cancelled = Box::pin(resource.acquire(1));
            assert!(matches!(
                futures::poll!(granted_then_cancelled.as_mut()),
                std::task::Poll::Pending
            ));
            drop(held);
            assert_eq!(resource.available_permits(), 0);
            drop(granted_then_cancelled);
            assert_eq!(resource.available_permits(), 1);
        });
    }

    #[test]
    fn repeated_local_waiter_cancellation_does_not_leak() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let resource = LocalAdmissionResource::new(1);
            let held = resource.try_acquire(1).unwrap();

            for _ in 0..1_000 {
                let mut waiter = Box::pin(resource.acquire(1));
                assert!(matches!(
                    futures::poll!(waiter.as_mut()),
                    std::task::Poll::Pending
                ));
                drop(waiter);
            }

            assert_eq!(resource.available_permits(), 0);
            assert_eq!(resource.waiting.get(), 0);
            assert!(resource.waiters.borrow().is_empty());
            drop(held);
            assert_eq!(resource.available_permits(), 1);
        });
    }

    #[test]
    fn closing_local_admission_wakes_and_rejects_waiters() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let resource = LocalAdmissionResource::new(1);
            let held = resource.try_acquire(1).unwrap();
            let mut first = Box::pin(resource.acquire(1));
            let mut second = Box::pin(resource.acquire(1));

            assert!(matches!(
                futures::poll!(first.as_mut()),
                std::task::Poll::Pending
            ));
            assert!(matches!(
                futures::poll!(second.as_mut()),
                std::task::Poll::Pending
            ));

            resource.close();
            assert!(matches!(
                futures::poll!(first.as_mut()),
                std::task::Poll::Ready(Err(_))
            ));
            assert!(matches!(
                futures::poll!(second.as_mut()),
                std::task::Poll::Ready(Err(_))
            ));
            assert!(matches!(
                resource.try_acquire(1),
                Err(LocalAdmissionTryError::Closed)
            ));

            drop(held);
            assert!(resource.is_closed());
            assert_eq!(resource.available_permits(), 1);
        });
    }

    #[test]
    fn file_to_pipe_splice_stages_prefix_and_exact_256k_positional_bytes() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let expected = (0..512 * 1024)
            .map(|index| ((index * 31 + 7) & 0xff) as u8)
            .collect::<Vec<_>>();
        std::fs::write(&path, &expected).unwrap();
        let seed = std::fs::File::open(&path).unwrap();

        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let read_len = 256 * 1024;
            let admission = CompioShardReadAdmission::new(1, 2 * read_len, None);
            let splice_pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(splice_pool.clone()),
            );
            let request = Builder::new_rpc(7).req_id(42).seq_id(9).build();
            let response = request.success();
            let mut seed = Some(seed);
            let payload = io
                .try_splice_local_file(&mut seed, 13, read_len, false, &response)
                .await
                .unwrap();
            assert!(seed.is_none());
            assert_eq!(payload.len, read_len);
            assert_eq!(payload.prefix_len, PROTOCOL_USIZE);
            assert_eq!(payload.frame_len, PROTOCOL_USIZE + read_len);
            let required_capacity =
                splice_pipe_capacity(splice_pool.page_size, payload.prefix_len, 13, payload.len)
                    .unwrap();
            assert!(payload.lease.pipe().capacity >= required_capacity);
            // Exact staging releases operation admission, while byte admission
            // remains charged for the whole pipe-to-socket lifetime.
            assert_eq!(admission.operations.available_permits(), 1);
            assert_eq!(admission.bytes.available_permits(), read_len);

            let mut actual = vec![0u8; payload.frame_len];
            let mut completed = 0usize;
            while completed < actual.len() {
                let result = unsafe {
                    libc::read(
                        compio::driver::AsRawFd::as_raw_fd(&payload.lease.pipe().read),
                        actual[completed..].as_mut_ptr().cast(),
                        actual.len() - completed,
                    )
                };
                assert!(
                    result > 0,
                    "staged pipe unexpectedly stopped at {completed}"
                );
                completed += result as usize;
            }
            let mut prefix = BytesMut::from(&actual[..PROTOCOL_USIZE][..]);
            let (protocol, header_len, data_len) =
                crate::message::Message::decode_protocol(&mut prefix).unwrap();
            assert_eq!(protocol.req_id, 42);
            assert_eq!(protocol.seq_id, 9);
            assert_eq!(header_len, 0);
            assert_eq!(data_len, read_len as i32);
            assert_eq!(&actual[PROTOCOL_USIZE..], &expected[13..13 + read_len]);
            drop(payload);
            assert_eq!(admission.operations.available_permits(), 1);
            assert_eq!(admission.bytes.available_permits(), 2 * read_len);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn splice_read_larger_than_pipe_policy_preserves_the_file_seed() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, []).unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let read_len = MAX_COMPIO_SPLICE_PIPE_BYTES;

        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let io = CompioConnectionIo::with_splice_pool(
                Some(CompioShardReadAdmission::new(1, read_len + 1, None)),
                CompioShardReadCancellation::new(),
                Some(CompioSplicePool::new(1)),
            );
            let response = Builder::new_rpc(7).build().success();
            let mut seed = Some(seed);
            let error = match io
                .try_splice_local_file(&mut seed, 0, read_len, false, &response)
                .await
            {
                Ok(_) => panic!("oversized splice read unexpectedly succeeded"),
                Err(error) => error,
            };
            assert!(error.is_fallback());
            assert!(seed.is_some());
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn unsupported_splice_discards_prefix_pipe_and_reuses_file_for_buffered_fallback() {
        let mut expected = std::fs::read("/proc/self/cmdline").unwrap();
        expected.truncate(expected.len().min(32));
        assert!(!expected.is_empty());
        let seed = std::fs::File::open("/proc/self/cmdline").unwrap();
        let read_len = expected.len();

        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let max_bytes = 64 * 1024;
            let admission = CompioShardReadAdmission::new(1, max_bytes, None);
            let splice_pool = CompioSplicePool::new(1);
            let io = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
                Some(splice_pool.clone()),
            );
            let response = Builder::new_rpc(7).req_id(42).build().success();

            let selected = io
                .read_local_file_selected(Some(seed), 0, read_len, false, &response)
                .await
                .unwrap();
            let CompioReadResult::BufferedFallback(read) = selected else {
                panic!("unsupported splice did not use the buffered fallback")
            };
            assert!(io.file.borrow().is_some());
            assert!(io.splice_unsupported.get());
            assert_eq!(
                splice_pool.available_pipe_count(),
                0,
                "prefix-containing dirty pipe was recycled"
            );
            let (actual, guard, _) = read.into_parts();
            assert_eq!(actual.as_ref(), expected);
            assert_eq!(admission.available_operations(), 1);
            assert_eq!(admission.available_bytes(), max_bytes - read_len);
            drop(guard);
            assert_eq!(admission.available_bytes(), max_bytes);
            assert!(io.read_buffers.borrow().reusable.is_none());

            // A connection-local unsupported source stays on buffered reads and
            // never re-acquires a pipe, even if the pool is no longer usable.
            splice_pool.close();
            let selected = io
                .read_local_file_selected(None, 0, read_len, false, &response)
                .await
                .unwrap();
            let CompioReadResult::BufferedFallback(read) = selected else {
                panic!("retained descriptor did not preserve buffered fallback")
            };
            let (actual, guard, _) = read.into_parts();
            assert_eq!(actual.as_ref(), expected);
            drop(guard);
        });
    }

    #[test]
    fn oversized_splice_selection_returns_exact_buffered_fallback() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let read_len = MAX_COMPIO_SPLICE_PIPE_BYTES;
        let expected = (0..read_len)
            .map(|index| ((index * 13 + 3) & 0xff) as u8)
            .collect::<Vec<_>>();
        std::fs::write(&path, &expected).unwrap();
        let seed = std::fs::File::open(&path).unwrap();

        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let io = CompioConnectionIo::with_splice_pool(
                Some(CompioShardReadAdmission::new(1, read_len, None)),
                CompioShardReadCancellation::new(),
                Some(CompioSplicePool::new(1)),
            );
            let response = Builder::new_rpc(7).build().success();
            let selected = io
                .read_local_file_selected(Some(seed), 0, expected.len(), false, &response)
                .await
                .unwrap();
            let CompioReadResult::BufferedFallback(read) = selected else {
                panic!("oversized read did not use the buffered fallback")
            };
            let (actual, guard, _) = read.into_parts();
            assert_eq!(actual.as_ref(), expected);
            drop(guard);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn local_file_seed_uses_positional_reads_without_moving_source_cursor() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let mut source = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        source.write_all(b"0123456789").unwrap();
        source.seek(SeekFrom::Start(4)).unwrap();
        let cloned = source.try_clone().unwrap();
        let cursor_before = source.stream_position().unwrap();

        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let file = CompioLocalFile::new(cloned, None, false).unwrap();
            let buffer = bytes::BytesMut::with_capacity(3);
            let super::BufResult(result, buffer) = file.read_at(buffer, 7).await;
            assert_eq!(result.unwrap(), 3);
            assert_eq!(&buffer[..], b"789");
        });

        assert_eq!(source.stream_position().unwrap(), cursor_before);
        let mut check = [0u8; 2];
        source.read_exact(&mut check).unwrap();
        assert_eq!(&check, b"45");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn read_payload_retains_contiguous_protocol_headroom() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 4, None);
            let io = CompioConnectionIo::new(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
            );
            let read = io.read_local_file(Some(seed), 2, 4, false).await.unwrap();
            let (payload, mut guard, _) = read.into_parts();
            let payload_ptr = payload.as_ptr();
            let mut prefix = guard.take_frame_prefix().unwrap();
            assert_eq!(prefix.len(), PROTOCOL_USIZE);
            assert_eq!(
                unsafe { prefix.as_ptr().add(prefix.len()) },
                payload_ptr,
                "protocol headroom must remain contiguous with the read payload"
            );
            prefix.try_unsplit(payload).unwrap();
            assert_eq!(prefix.len(), PROTOCOL_USIZE + 4);
            assert_eq!(&prefix[PROTOCOL_USIZE..], b"cdef");
            drop(guard);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn recycled_read_reuses_buffer_and_byte_permit() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 4, None);
            let io = CompioConnectionIo::new(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
            );

            let first = io.read_local_file(Some(seed), 0, 4, false).await.unwrap();
            let (first_bytes, first_guard, _) = first.into_parts();
            let first_ptr = first_bytes.as_ptr();
            first_guard.recycle(Some(first_bytes));
            assert_eq!(admission.bytes.available_permits(), 0);
            assert!(io.read_buffers.borrow().reusable.is_some());

            let second = io.read_local_file(None, 4, 4, false).await.unwrap();
            let (second_bytes, second_guard, _) = second.into_parts();
            assert_eq!(&second_bytes[..], b"efgh");
            assert_eq!(second_bytes.as_ptr(), first_ptr);
            assert_eq!(admission.bytes.available_permits(), 0);
            second_guard.recycle(Some(second_bytes));
            #[cfg(feature = "compio-profile")]
            {
                let pool = io.read_buffers.borrow();
                assert_eq!(pool.profile.lookups.get(), 2);
                assert_eq!(pool.profile.reuse_hits.get(), 1);
                assert_eq!(pool.profile.reuse_misses.get(), 1);
                assert_eq!(pool.profile.allocations.get(), 1);
                assert!(pool.profile.allocated_bytes.get() >= (PROTOCOL_USIZE + 4) as u64);
                assert_eq!(pool.profile.recycled.get(), 2);
                assert_eq!(pool.profile.recycle_rejected.get(), 0);
                assert!(pool.profile.peak_retained_capacity.get() >= PROTOCOL_USIZE as u64 + 4);
            }

            drop(io);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn recycled_read_discards_mismatched_byte_permit_before_acquiring() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 6, None);
            let io = CompioConnectionIo::new(
                Some(admission.clone()),
                CompioShardReadCancellation::new(),
            );

            let first = io.read_local_file(Some(seed), 0, 4, false).await.unwrap();
            let (first_bytes, first_guard, _) = first.into_parts();
            first_guard.recycle(Some(first_bytes));
            assert_eq!(admission.bytes.available_permits(), 2);

            let second = io.read_local_file(None, 4, 2, false).await.unwrap();
            let (second_bytes, second_guard, _) = second.into_parts();
            assert_eq!(&second_bytes[..], b"ef");
            assert_eq!(admission.bytes.available_permits(), 4);
            drop(second_guard);
            drop(second_bytes);
            assert_eq!(admission.bytes.available_permits(), 6);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn oversized_recycled_buffer_is_not_retained() {
        let admission = CompioShardReadAdmission::new(1, MAX_REUSABLE_READ_BUFFER_BYTES + 1, None);
        let permit = admission
            .bytes
            .try_acquire(MAX_REUSABLE_READ_BUFFER_BYTES + 1)
            .unwrap();
        let mut pool = CompioReadBufferPool::default();
        pool.put(
            BytesMut::with_capacity(PROTOCOL_USIZE + MAX_REUSABLE_READ_BUFFER_BYTES + 1),
            permit,
            MAX_REUSABLE_READ_BUFFER_BYTES + 1,
        );
        assert!(pool.reusable.is_none());
        #[cfg(feature = "compio-profile")]
        assert_eq!(pool.profile.recycle_rejected.get(), 1);
        assert_eq!(
            admission.bytes.available_permits(),
            MAX_REUSABLE_READ_BUFFER_BYTES + 1
        );
    }

    #[test]
    fn cancellation_does_not_consume_recycled_read_buffer() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 4, None);
            let cancellation = CompioShardReadCancellation::new();
            let io = CompioConnectionIo::new(Some(admission.clone()), cancellation.clone());

            let first = io.read_local_file(Some(seed), 0, 4, false).await.unwrap();
            let (first_bytes, first_guard, _) = first.into_parts();
            first_guard.recycle(Some(first_bytes));
            cancellation.cancel_all();

            let error = match io.read_local_file(None, 4, 4, false).await {
                Ok(_) => panic!("cancelled read unexpectedly succeeded"),
                Err(error) => error,
            };
            assert!(error.is_cancelled());
            assert!(io.read_buffers.borrow().reusable.is_some());
            assert_eq!(admission.bytes.available_permits(), 0);
            drop(io);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn completed_response_holds_byte_admission_until_drop() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdef").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 4, None);
            let cancellation = CompioShardReadCancellation::new();
            let io = CompioConnectionIo::new(Some(admission.clone()), cancellation.clone());
            let oversized = match io.read_local_file(None, 0, 5, false).await {
                Ok(_) => panic!("oversized read unexpectedly succeeded"),
                Err(error) => error,
            };
            assert!(!oversized.is_cancelled());
            assert_eq!(admission.bytes.available_permits(), 4);

            let thread = std::thread::current().id();
            let read = io.read_local_file(Some(seed), 2, 4, false).await.unwrap();
            assert_eq!(std::thread::current().id(), thread);
            assert_eq!(admission.operations.available_permits(), 1);
            assert!(cancellation.active.borrow().is_empty());
            assert_eq!(admission.bytes.available_permits(), 0);
            let (bytes, guard, _used_us) = read.into_parts();
            assert_eq!(&bytes[..], b"cdef");
            assert_eq!(admission.bytes.available_permits(), 0);
            drop(guard);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn second_read_waits_for_response_byte_budget() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        let read_path = path.clone();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(2, 4, None);
            let cancellation = CompioShardReadCancellation::new();
            let first = CompioConnectionIo::new(Some(admission.clone()), cancellation.clone());
            let second = CompioConnectionIo::new(Some(admission.clone()), cancellation);
            let first_read = first
                .read_local_file(Some(std::fs::File::open(&read_path).unwrap()), 0, 4, false)
                .await
                .unwrap();
            let (_, first_guard, _) = first_read.into_parts();

            let second_future =
                second.read_local_file(Some(std::fs::File::open(&read_path).unwrap()), 4, 4, false);
            futures::pin_mut!(second_future);
            assert!(matches!(
                futures::poll!(second_future.as_mut()),
                std::task::Poll::Pending
            ));
            assert_eq!(admission.operations.available_permits(), 1);
            assert_eq!(admission.bytes.available_permits(), 0);

            drop(first_guard);
            let second_read = second_future.await.unwrap();
            let (bytes, second_guard, _) = second_read.into_parts();
            assert_eq!(&bytes[..], b"efgh");
            drop(second_guard);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn pipe_wait_does_not_hold_operation_or_byte_admission() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        let read_path = path.clone();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(2, 8, None);
            let cancellation = CompioShardReadCancellation::new();
            let pool = CompioSplicePool::new(1);
            let first = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                cancellation.clone(),
                Some(pool.clone()),
            );
            let second = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                cancellation,
                Some(pool),
            );
            let response = Builder::new_rpc(7).build().success();
            let mut first_seed = Some(std::fs::File::open(&read_path).unwrap());
            let first_payload = first
                .try_splice_local_file(&mut first_seed, 0, 4, false, &response)
                .await
                .unwrap();
            assert_eq!(admission.operations.available_permits(), 2);
            assert_eq!(admission.bytes.available_permits(), 4);

            let mut second_seed = Some(std::fs::File::open(&read_path).unwrap());
            let second_payload = {
                let second_future =
                    second.try_splice_local_file(&mut second_seed, 4, 4, false, &response);
                futures::pin_mut!(second_future);
                assert!(matches!(
                    futures::poll!(second_future.as_mut()),
                    std::task::Poll::Pending
                ));
                assert_eq!(admission.operations.available_permits(), 2);
                assert_eq!(admission.bytes.available_permits(), 4);
                drop(first_payload);
                second_future.as_mut().await.unwrap()
            };
            assert!(second_seed.is_none());
            drop(second_payload);
            assert_eq!(admission.operations.available_permits(), 2);
            assert_eq!(admission.bytes.available_permits(), 8);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn second_splice_waits_for_pipe_byte_budget_until_first_payload_drops() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcdefgh").unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        let read_path = path.clone();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(2, 4, None);
            let cancellation = CompioShardReadCancellation::new();
            let pool = CompioSplicePool::new(2);
            let first = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                cancellation.clone(),
                Some(pool.clone()),
            );
            let second = CompioConnectionIo::with_splice_pool(
                Some(admission.clone()),
                cancellation,
                Some(pool),
            );
            let response = Builder::new_rpc(7).build().success();
            let mut first_seed = Some(std::fs::File::open(&read_path).unwrap());
            let first_payload = first
                .try_splice_local_file(&mut first_seed, 0, 4, false, &response)
                .await
                .unwrap();
            assert_eq!(admission.operations.available_permits(), 2);
            assert_eq!(admission.bytes.available_permits(), 0);

            let mut second_seed = Some(std::fs::File::open(&read_path).unwrap());
            let second_payload = {
                let second_future =
                    second.try_splice_local_file(&mut second_seed, 4, 4, false, &response);
                futures::pin_mut!(second_future);
                assert!(matches!(
                    futures::poll!(second_future.as_mut()),
                    std::task::Poll::Pending
                ));
                assert_eq!(admission.operations.available_permits(), 1);
                assert_eq!(admission.bytes.available_permits(), 0);

                drop(first_payload);
                second_future.as_mut().await.unwrap()
            };
            assert!(second_seed.is_none());
            drop(second_payload);
            assert_eq!(admission.operations.available_permits(), 2);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cancelled_token_releases_operation_and_byte_admission() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, b"abcd").unwrap();
        let seed = std::fs::File::open(&path).unwrap();
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 4, None);
            let cancellation = CompioShardReadCancellation::new();
            let io = CompioConnectionIo::new(Some(admission.clone()), cancellation.clone());
            cancellation.cancel_all();
            let error = match io.read_local_file(Some(seed), 0, 4, false).await {
                Ok(_) => panic!("cancelled read unexpectedly succeeded"),
                Err(error) => error,
            };
            assert!(error.is_cancelled());
            assert_eq!(admission.operations.available_permits(), 1);
            assert_eq!(admission.bytes.available_permits(), 4);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn closed_admission_reports_cancellation() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let admission = CompioShardReadAdmission::new(1, 32, None);
            admission.close();
            let io = CompioConnectionIo::new(Some(admission), CompioShardReadCancellation::new());
            let error = match io.read_local_file(None, 0, 4, false).await {
                Ok(_) => panic!("closed admission unexpectedly accepted a read"),
                Err(error) => error,
            };
            assert!(error.is_cancelled());
        });
    }

    #[test]
    fn read_admission_resources_are_shard_local() {
        let admission = CompioShardReadAdmission::new(1, 4096, None);
        assert!(Rc::ptr_eq(
            &admission.operations,
            &admission.operations.clone()
        ));
        assert!(Rc::ptr_eq(&admission.bytes, &admission.bytes.clone()));
    }
}
