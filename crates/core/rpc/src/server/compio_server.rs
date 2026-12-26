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

use super::compio_frame::{CompioReadProgress, CompioRpcFrame, ReceiveTimeoutKind};
use super::compio_read::{
    CompioConnectionIo, CompioDispatch, CompioReadPayload, CompioResponse,
    CompioShardReadAdmission, CompioShardReadCancellation, CompioSplicePool,
};
use crate::handler::MessageHandler;
use crate::message::{Builder, Message, MAX_FRAME_SIZE};
use crate::server::rpc_metrics::{
    CompioDispatchRoute, CompioShardMetrics, GaugeGuard, RpcConnectionMetrics, RpcStage,
};
use crate::server::ServerConf;
use compio::driver::{op::OpCodeFlag, ProactorBuilder};
use compio::runtime::RuntimeBuilder;
use curvine_core_error::CommonErrorExt;
use curvine_io::{IOError, IOResult};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use flume::{Receiver, Sender, TrySendError};
use std::cell::RefCell;
use std::collections::HashMap;
use std::net::TcpStream;
use std::os::fd::{AsRawFd, RawFd};
use std::rc::Rc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tokio::sync::Notify;

const SHUTDOWN_IDLE: u8 = 0;
const SHUTDOWN_RUNNING: u8 = 1;
const SHUTDOWN_COMPLETE: u8 = 2;

/// Tracks Compio shard teardown so `RpcServer` can report `Stop` only after
/// its OS owner threads have joined. The joins still happen on a detached
/// reaper, never on a Tokio I/O worker.
pub(super) struct CompioShutdown {
    state: AtomicU8,
    notify: Notify,
}

impl CompioShutdown {
    pub(super) fn new() -> Self {
        Self {
            state: AtomicU8::new(SHUTDOWN_IDLE),
            notify: Notify::new(),
        }
    }

    fn started(&self) {
        let _ = self.state.compare_exchange(
            SHUTDOWN_IDLE,
            SHUTDOWN_RUNNING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    fn complete(&self) {
        self.state.store(SHUTDOWN_COMPLETE, Ordering::Release);
        self.notify.notify_one();
    }

    pub(super) async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            if self.state.load(Ordering::Acquire) != SHUTDOWN_RUNNING {
                return;
            }
            notified.await;
        }
    }
}

struct ConnectionPermit {
    active: Arc<AtomicUsize>,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Release);
    }
}

struct Attachment<M> {
    stream: TcpStream,
    handler: M,
    permit: ConnectionPermit,
}

enum ShardCommand<M> {
    Attach(Attachment<M>),
    Shutdown,
}

#[derive(Clone, Copy)]
struct ShardConfig {
    shard_id: usize,
    cpu: usize,
    command_capacity: usize,
    ring_capacity: u32,
    event_interval: usize,
    max_connections: usize,
    max_frame_size: usize,
    close_idle: bool,
    timeout: Duration,
    async_read: bool,
    splice_read: bool,
    linked_splice_read: bool,
    max_read_ops: usize,
    max_read_bytes: usize,
    io_stage_metrics_enabled: bool,
}

struct CompioShard<M> {
    commands: Sender<ShardCommand<M>>,
    active: Arc<AtomicUsize>,
    join: Option<JoinHandle<IOResult<()>>>,
    max_connections: usize,
}

struct CompioShardStartError<M> {
    error: IOError,
    shard: Option<CompioShard<M>>,
}

impl<M> CompioShard<M> {
    fn start(config: ShardConfig, rt: Arc<Runtime>) -> Result<Self, CompioShardStartError<M>>
    where
        M: MessageHandler,
    {
        let (commands, receiver) = flume::bounded(config.command_capacity);
        let active = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = mpsc::channel();
        let join = thread::Builder::new()
            .name(format!("orpc-compio-{}", config.shard_id))
            .spawn(move || shard_main(config, rt, receiver, started_tx))
            .map_err(|error| CompioShardStartError {
                error: IOError::create(format!("spawn Compio shard: {error}")),
                shard: None,
            })?;
        match started_rx.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(())) => Ok(Self {
                commands,
                active,
                join: Some(join),
                max_connections: config.max_connections,
            }),
            Ok(Err(error)) => {
                let _ = join.join();
                Err(CompioShardStartError { error, shard: None })
            }
            Err(_) => Err(CompioShardStartError {
                error: IOError::create("Compio shard startup timed out"),
                shard: Some(Self {
                    commands,
                    active,
                    join: Some(join),
                    max_connections: config.max_connections,
                }),
            }),
        }
    }

    fn reserve(&self) -> Result<ConnectionPermit, IOError> {
        let mut current = self.active.load(Ordering::Acquire);
        loop {
            if current >= self.max_connections {
                return Err(IOError::create("Compio shard connection limit reached"));
            }
            match self.active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(ConnectionPermit {
                        active: self.active.clone(),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn try_attach(&self, stream: TcpStream, handler: M) -> Result<(), (IOError, TcpStream, M)> {
        let permit = match self.reserve() {
            Ok(permit) => permit,
            Err(error) => return Err((error, stream, handler)),
        };
        match self.commands.try_send(ShardCommand::Attach(Attachment {
            stream,
            handler,
            permit,
        })) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(ShardCommand::Attach(attachment))) => Err((
                IOError::create("Compio shard command queue is full"),
                attachment.stream,
                attachment.handler,
            )),
            Err(TrySendError::Disconnected(ShardCommand::Attach(attachment))) => Err((
                IOError::create("Compio shard has stopped"),
                attachment.stream,
                attachment.handler,
            )),
            Err(_) => unreachable!("try_send returns the submitted command"),
        }
    }

    fn request_shutdown(&self) -> IOResult<()> {
        if self.join.is_none() {
            return Ok(());
        }
        self.commands
            .send(ShardCommand::Shutdown)
            .map_err(|_| IOError::create("Compio shard shutdown channel is closed"))
    }

    fn join(&mut self) -> IOResult<()> {
        let Some(join) = self.join.take() else {
            return Ok(());
        };
        join.join()
            .map_err(|_| IOError::create("Compio shard thread panicked"))?
    }
}

impl<M> Drop for CompioShard<M> {
    fn drop(&mut self) {
        if self.join.is_none() {
            return;
        }
        // Best-effort only. Joining is reserved for CompioServer's detached
        // reaper so no arbitrary Drop site can block a Tokio reactor thread.
        let _ = self.commands.try_send(ShardCommand::Shutdown);
        let _ = self.join.take();
    }
}

type CompioShardBatch<M> = Vec<CompioShard<M>>;

pub(super) struct CompioServer<M: MessageHandler> {
    shards: Option<CompioShardBatch<M>>,
    next: AtomicUsize,
    reaper: Option<Sender<CompioShardBatch<M>>>,
    shutdown: Arc<CompioShutdown>,
}

impl<M: MessageHandler> CompioServer<M> {
    #[cfg(test)]
    pub(super) fn start(conf: &ServerConf, rt: Arc<Runtime>) -> IOResult<Self> {
        Self::start_with_shutdown(conf, rt, Arc::new(CompioShutdown::new()))
    }

    pub(super) fn start_with_shutdown(
        conf: &ServerConf,
        rt: Arc<Runtime>,
        shutdown: Arc<CompioShutdown>,
    ) -> IOResult<Self> {
        conf.validate()?;
        let cpus = effective_cpus(conf)?;
        let reaper = start_compio_reaper(shutdown.clone())?;
        log::info!(
            "Starting Compio RPC backend for {}: shards={}, cpus={:?}, ring_capacity={}, command_capacity={}, max_connections_per_shard={}",
            conf.name,
            cpus.len(),
            cpus,
            conf.compio_ring_capacity,
            conf.compio_command_capacity,
            conf.compio_max_connections_per_shard
        );
        let mut shards = Vec::with_capacity(cpus.len());
        for (shard_id, cpu) in cpus.into_iter().enumerate() {
            let shard = match CompioShard::start(
                ShardConfig {
                    shard_id,
                    cpu,
                    command_capacity: conf.compio_command_capacity,
                    ring_capacity: conf.compio_ring_capacity,
                    event_interval: conf.compio_event_interval,
                    max_connections: conf.compio_max_connections_per_shard,
                    max_frame_size: conf.compio_max_frame_size,
                    close_idle: conf.close_idle,
                    timeout: Duration::from_millis(conf.timeout_ms),
                    async_read: conf.compio_async_read,
                    splice_read: conf.compio_splice_read,
                    linked_splice_read: conf.compio_linked_splice_read,
                    max_read_ops: conf.compio_max_read_ops_per_shard,
                    max_read_bytes: conf.compio_max_read_bytes_per_shard,
                    io_stage_metrics_enabled: conf.io_stage_metrics_enabled,
                },
                rt.clone(),
            ) {
                Ok(shard) => shard,
                Err(failure) => {
                    if let Some(shard) = failure.shard {
                        shards.push(shard);
                    }
                    submit_compio_reaper(&reaper, shards, shutdown);
                    return Err(failure.error);
                }
            };
            shards.push(shard);
        }
        shutdown.started();
        Ok(Self {
            shards: Some(shards),
            next: AtomicUsize::new(0),
            reaper: Some(reaper),
            shutdown,
        })
    }

    pub(super) fn try_attach(&self, mut stream: TcpStream, mut handler: M) -> IOResult<()> {
        let shards = self
            .shards
            .as_ref()
            .expect("Compio server is used after shutdown");
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        let mut last = IOError::create("no Compio shard was available");
        for offset in 0..shards.len() {
            let shard = &shards[(start + offset) % shards.len()];
            match shard.try_attach(stream, handler) {
                Ok(()) => return Ok(()),
                Err((error, returned_stream, returned_handler)) => {
                    last = error;
                    stream = returned_stream;
                    handler = returned_handler;
                }
            }
        }
        Err(last)
    }
}

impl<M: MessageHandler> Drop for CompioServer<M> {
    fn drop(&mut self) {
        let Some(shards) = self.shards.take() else {
            return;
        };
        if let Some(reaper) = self.reaper.take() {
            submit_compio_reaper(&reaper, shards, self.shutdown.clone());
        } else {
            // A server without a pre-created reaper has not transferred socket
            // ownership. Detach rather than joining from an arbitrary Drop site.
            self.shutdown.complete();
        }
    }
}

fn start_compio_reaper<M: MessageHandler>(
    shutdown: Arc<CompioShutdown>,
) -> IOResult<Sender<CompioShardBatch<M>>> {
    let (sender, receiver): (Sender<CompioShardBatch<M>>, Receiver<CompioShardBatch<M>>) =
        flume::bounded(1);
    // Create the reaper before any shard or socket exists. A reaper creation
    // failure therefore remains a pre-ownership startup failure and can safely
    // fall back to Tokio.
    thread::Builder::new()
        .name("orpc-compio-reaper".to_string())
        .spawn(move || {
            let mut shards = match receiver.recv() {
                Ok(shards) => shards,
                Err(_) => {
                    shutdown.complete();
                    return;
                }
            };
            // Signal every shard before joining any one of them, so all
            // connections drain concurrently under one shared grace period.
            for shard in &shards {
                if let Err(error) = shard.request_shutdown() {
                    log::warn!("signal Compio shard shutdown: {error}");
                }
            }
            for shard in &mut shards {
                if let Err(error) = shard.join() {
                    log::warn!("join Compio shard shutdown: {error}");
                }
            }
            shutdown.complete();
        })
        .map_err(|error| IOError::create(format!("spawn Compio shard reaper: {error}")))?;
    Ok(sender)
}

fn submit_compio_reaper<M: MessageHandler>(
    reaper: &Sender<CompioShardBatch<M>>,
    shards: CompioShardBatch<M>,
    shutdown: Arc<CompioShutdown>,
) {
    shutdown.started();
    match reaper.try_send(shards) {
        Ok(()) => {}
        Err(TrySendError::Full(shards) | TrySendError::Disconnected(shards)) => {
            // The reaper queue has exactly one lifecycle message. A failure
            // means the dedicated thread is gone; never block or join here.
            drop(shards);
            shutdown.complete();
            log::warn!("Compio shard reaper is unavailable during shutdown");
        }
    }
}

fn effective_cpus(conf: &ServerConf) -> IOResult<Vec<usize>> {
    let allowed = allowed_cpus()?;
    if conf.compio_cpus.is_empty() {
        if allowed.len() < conf.compio_shards {
            return Err(IOError::create(format!(
                "Compio requested {} shards but process affinity exposes only {} CPUs",
                conf.compio_shards,
                allowed.len()
            )));
        }
        return Ok(allowed.into_iter().take(conf.compio_shards).collect());
    }

    let mut seen = std::collections::HashSet::new();
    for cpu in &conf.compio_cpus {
        if !allowed.contains(cpu) {
            return Err(IOError::create(format!(
                "Compio CPU {cpu} is outside the process affinity mask"
            )));
        }
        if !seen.insert(*cpu) {
            return Err(IOError::create(format!(
                "Compio CPU {cpu} is assigned to more than one shard"
            )));
        }
    }
    Ok(conf.compio_cpus.clone())
}

fn allowed_cpus() -> IOResult<Vec<usize>> {
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let result =
        unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
    if result != 0 {
        return Err(IOError::create(format!(
            "read process CPU affinity: {}",
            std::io::Error::last_os_error()
        )));
    }
    let cpus = (0..libc::CPU_SETSIZE as usize)
        .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &set) })
        .collect::<Vec<_>>();
    if cpus.is_empty() {
        return Err(IOError::create("process CPU affinity is empty"));
    }
    Ok(cpus)
}

fn shard_main<M: MessageHandler>(
    config: ShardConfig,
    rt: Arc<Runtime>,
    receiver: Receiver<ShardCommand<M>>,
    started: mpsc::Sender<IOResult<()>>,
) -> IOResult<()> {
    let mut proactor = ProactorBuilder::new();
    proactor
        .capacity(config.ring_capacity)
        .coop_taskrun(true)
        .taskrun_flag(true)
        // Compio may need a driver fallback for an unrelated io_uring opcode
        // rejected by seccomp or an older kernel. Keep one driver-owned fallback
        // worker per shard. Eligible same-shard file reads must never use it.
        .thread_pool_limit(1);
    if config.async_read {
        proactor.detect_opcode_support(OpCodeFlag::Read);
    }
    if config.splice_read {
        proactor.detect_opcode_support(OpCodeFlag::Splice);
    }
    let mut cpus = std::collections::HashSet::new();
    cpus.insert(config.cpu);
    let runtime = match RuntimeBuilder::new()
        .with_proactor(proactor)
        .thread_affinity(cpus)
        .event_interval(config.event_interval)
        .sync_queue_size(config.command_capacity)
        .local_queue_size(config.command_capacity)
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = started.send(Err(IOError::create(format!(
                "create Compio shard runtime: {error}"
            ))));
            return Ok(());
        }
    };
    if (config.async_read || config.splice_read) && !runtime.driver_type().is_iouring() {
        let _ = started.send(Err(IOError::create(
            "Compio asynchronous read and splice require the io_uring driver",
        )));
        return Ok(());
    }
    if config.async_read {
        log::info!(
            "Compio shard {} started for asynchronous file reads: driver={:?}, read_ops={}, read_bytes={}, splice_read={}",
            config.shard_id,
            runtime.driver_type(),
            config.max_read_ops,
            config.max_read_bytes,
            config.splice_read
        );
    }
    let _ = started.send(Ok(()));
    let registry = Rc::new(ConnectionRegistry::new());
    runtime.block_on(async move {
        let shard_metrics =
            CompioShardMetrics::new(config.io_stage_metrics_enabled, config.shard_id);
        let rpc_metrics = RpcConnectionMetrics::new(
            config.io_stage_metrics_enabled,
            crate::server::NetworkBackend::Compio,
        );
        let admission = config.async_read.then(|| {
            CompioShardReadAdmission::new(
                config.max_read_ops,
                config.max_read_bytes,
                shard_metrics.clone(),
            )
        });
        let cancellation = CompioShardReadCancellation::new();
        let splice_pool = config
            .splice_read
            .then(|| CompioSplicePool::new(config.max_read_ops));
        while let Ok(command) = receiver.recv_async().await {
            match command {
                ShardCommand::Attach(attachment) => {
                    let registry = registry.clone();
                    let rt = rt.clone();
                    let admission = admission.clone();
                    let cancellation = cancellation.clone();
                    let splice_pool = splice_pool.clone();
                    let shard_metrics = shard_metrics.clone();
                    let rpc_metrics = rpc_metrics.clone();
                    compio::runtime::spawn(async move {
                        let stream = match compio::net::TcpStream::from_std(attachment.stream) {
                            Ok(stream) => stream,
                            Err(error) => {
                                log::warn!("attach socket to Compio shard failed: {error}");
                                return;
                            }
                        };
                        let fd = stream.as_raw_fd();
                        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
                        if flags < 0
                            || (flags & libc::O_NONBLOCK == 0
                                && unsafe {
                                    libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK)
                                } < 0)
                        {
                            log::warn!(
                                "attach socket to Compio shard failed: {}",
                                std::io::Error::last_os_error()
                            );
                            return;
                        }
                        let metrics_guard = shard_metrics
                            .as_ref()
                            .map(CompioShardMetrics::connection_guard);
                        let _guard = registry.register(fd, attachment.permit, metrics_guard);
                        if let Err(error) = connection_loop(
                            stream,
                            Arc::new(attachment.handler),
                            rt,
                            CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                                admission,
                                cancellation,
                                splice_pool,
                                config.max_frame_size,
                                config.linked_splice_read,
                            ),
                            config,
                            rpc_metrics,
                            shard_metrics,
                        )
                        .await
                        {
                            log::debug!("Compio RPC connection ended: {error}");
                        }
                    })
                    .detach();
                }
                ShardCommand::Shutdown => {
                    if let Some(admission) = &admission {
                        admission.close();
                    }
                    cancellation.cancel_all();
                    if let Some(pool) = &splice_pool {
                        pool.close();
                    }
                    registry.shutdown_all();
                    // Waking reads and writes with SHUT_RDWR lets detached
                    // connection tasks observe the close and release their
                    // owned buffers. The bounded grace period keeps shutdown
                    // deterministic if a driver or peer is stalled.
                    for _ in 0..500 {
                        if registry.is_empty() {
                            break;
                        }
                        compio::time::sleep(Duration::from_millis(10)).await;
                    }
                    break;
                }
            }
        }
    });
    Ok(())
}

#[derive(Default)]
struct ConnectionRegistry {
    next_id: std::cell::Cell<u64>,
    connections: RefCell<HashMap<u64, RawFd>>,
}

impl ConnectionRegistry {
    fn new() -> Self {
        Self::default()
    }

    fn register(
        self: &Rc<Self>,
        fd: RawFd,
        permit: ConnectionPermit,
        metrics_guard: Option<GaugeGuard>,
    ) -> ConnectionGuard {
        let id = self.next_id.get().wrapping_add(1);
        self.next_id.set(id);
        self.connections.borrow_mut().insert(id, fd);
        ConnectionGuard {
            registry: self.clone(),
            id,
            _permit: permit,
            _metrics_guard: metrics_guard,
        }
    }

    fn remove(&self, id: u64) {
        self.connections.borrow_mut().remove(&id);
    }

    fn is_empty(&self) -> bool {
        self.connections.borrow().is_empty()
    }

    fn shutdown_all(&self) {
        for fd in self.connections.borrow().values() {
            unsafe {
                libc::shutdown(*fd, libc::SHUT_RDWR);
            }
        }
    }
}

struct ConnectionGuard {
    registry: Rc<ConnectionRegistry>,
    id: u64,
    _permit: ConnectionPermit,
    _metrics_guard: Option<GaugeGuard>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.registry.remove(self.id);
    }
}

async fn connection_loop<M: MessageHandler>(
    stream: compio::net::TcpStream,
    handler: Arc<M>,
    rt: Arc<Runtime>,
    compio_io: CompioConnectionIo,
    config: ShardConfig,
    rpc_metrics: Option<RpcConnectionMetrics>,
    shard_metrics: Option<CompioShardMetrics>,
) -> IOResult<()> {
    use futures::future::{select, Either};

    let fd = stream.as_raw_fd();
    let progress = CompioReadProgress::new();
    let operation = request_loop(
        stream,
        handler,
        rt,
        &compio_io,
        config,
        progress.clone(),
        rpc_metrics,
        shard_metrics,
    );
    let watchdog = receive_watchdog(fd, progress, config.close_idle, config.timeout);
    futures::pin_mut!(operation);
    futures::pin_mut!(watchdog);

    match select(operation, watchdog).await {
        Either::Left((result, _)) => result,
        Either::Right((kind, operation)) => {
            // The watchdog calls shutdown before returning. Await the read
            // future to recover Compio's operation-owned buffer before closing
            // the connection; the stream is never reused after this boundary.
            let _ = operation.await;
            match kind {
                ReceiveTimeoutKind::Idle => Ok(()),
                ReceiveTimeoutKind::PartialFrame => Err(IOError::create(format!(
                    "Compio frame receive timed out after {:?} with a partial frame",
                    config.timeout
                ))),
            }
        }
    }
}

async fn request_loop<M: MessageHandler>(
    stream: compio::net::TcpStream,
    handler: Arc<M>,
    rt: Arc<Runtime>,
    compio_io: &CompioConnectionIo,
    config: ShardConfig,
    progress: CompioReadProgress,
    rpc_metrics: Option<RpcConnectionMetrics>,
    shard_metrics: Option<CompioShardMetrics>,
) -> IOResult<()> {
    let frame = CompioRpcFrame::with_metrics(config.max_frame_size, rpc_metrics.clone())?;
    let (mut reader, mut writer) = stream.into_split();
    let mut connection_state = M::CompioState::default();
    loop {
        let Some(mut request) = frame
            .read(&mut reader, &progress, config.timeout, config.close_idle)
            .await?
        else {
            return Ok(());
        };
        if progress.is_expired() {
            return Err(IOError::create(
                "Compio frame read completed after its receive deadline",
            ));
        }
        if request.protocol.is_heartbeat() {
            continue;
        }
        request.set_time();
        let total = rpc_metrics
            .as_ref()
            .filter(|_| request.stage_metrics_sampled())
            .and_then(|metrics| metrics.timer_since(RpcStage::Total, request.time));
        let response = dispatch_compio(
            &rt,
            &handler,
            compio_io,
            request,
            config.max_frame_size,
            rpc_metrics.clone(),
            shard_metrics.clone(),
            &mut connection_state,
        )
        .await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                drop(total);
                if let Some(metrics) = &rpc_metrics {
                    metrics.record_request(false);
                }
                return Err(error);
            }
        };
        let result = if response.not_empty() {
            let requires_completion = response.requires_compio_completion();
            let (message, read_payload) = response.into_parts();
            let mut result = match read_payload {
                Some(CompioReadPayload::Buffered(mut guard)) => {
                    let (result, reusable_buffer) =
                        frame.write_read(&mut writer, message, &mut guard).await;
                    // Keep the byte permit and frame prefix owner alive until the
                    // complete scalar or fallback socket write future finishes. The
                    // completed allocation can then return to the connection pool.
                    guard.recycle(reusable_buffer);
                    result
                }
                Some(CompioReadPayload::Splice(mut payload)) => {
                    frame.write_splice(&mut writer, message, &mut payload).await
                }
                None => {
                    let (result, _) = frame.write(&mut writer, message).await;
                    result
                }
            };
            if requires_completion {
                if let Err(error) = handler.compio_complete(&result, &mut connection_state) {
                    result = Err(error);
                }
            }
            result
        } else {
            Ok(())
        };
        drop(total);
        if let Some(metrics) = &rpc_metrics {
            metrics.record_request(result.is_ok());
        }
        result?;
        // The next frame starts with a fresh idle interval after handler and
        // response work completes, matching the Tokio StreamHandler contract.
    }
}

async fn receive_watchdog(
    fd: RawFd,
    progress: CompioReadProgress,
    close_idle: bool,
    timeout: Duration,
) -> ReceiveTimeoutKind {
    let poll_interval = timeout
        .max(Duration::from_millis(1))
        .min(Duration::from_secs(1));
    loop {
        compio::time::sleep(poll_interval).await;
        if let Some(kind) = progress.timeout_kind(timeout, close_idle) {
            progress.expire();
            // The timeout is terminal for this connection. Shut both directions
            // so a stalled response splice/readiness future can complete and be
            // awaited before its pipe and admission owners are released.
            unsafe {
                libc::shutdown(fd, libc::SHUT_RDWR);
            }
            return kind;
        }
    }
}

async fn dispatch_compio<M: MessageHandler>(
    rt: &Arc<Runtime>,
    handler: &Arc<M>,
    compio_io: &CompioConnectionIo,
    request: Message,
    max_frame_size: usize,
    rpc_metrics: Option<RpcConnectionMetrics>,
    shard_metrics: Option<CompioShardMetrics>,
    connection_state: &mut M::CompioState,
) -> IOResult<CompioResponse> {
    let sampled = request.stage_metrics_sampled();
    let timing_metrics = rpc_metrics.as_ref().filter(|_| sampled).cloned();
    if let Some(metrics) = &timing_metrics {
        metrics.observe_since(RpcStage::DispatchWait, request.time);
    }
    let protocol = request.protocol;
    let handler_result = {
        let _execution = timing_metrics
            .as_ref()
            .map(|metrics| metrics.timer(RpcStage::HandlerExecution));
        handler
            .compio_handle(request, compio_io, connection_state)
            .await
    };
    let response = match handler_result {
        Ok(CompioDispatch::Fallback(request)) => {
            if let Some(metrics) = &shard_metrics {
                metrics.record_dispatch(CompioDispatchRoute::Fallback);
            }
            CompioResponse::from_message(
                dispatch(rt, handler, request, max_frame_size, timing_metrics.clone()).await?,
            )
        }
        Ok(CompioDispatch::Handled(response)) => {
            if let Some(metrics) = &shard_metrics {
                metrics.record_dispatch(CompioDispatchRoute::Handled);
            }
            response
        }
        Ok(CompioDispatch::Abort(error)) => {
            if let Some(metrics) = &shard_metrics {
                metrics.record_dispatch(CompioDispatchRoute::Abort);
            }
            return Err(error);
        }
        Err(error) => {
            if let Some(metrics) = &rpc_metrics {
                metrics.record_error(RpcStage::HandlerExecution);
            }
            if let Some(metrics) = &shard_metrics {
                metrics.record_dispatch(CompioDispatchRoute::Abort);
            }
            let io_error = IOError::create(error.to_string());
            handler.compio_abort_pending(&io_error, connection_state)?;
            CompioResponse::from_message(Builder::protocol(protocol).build().error_ext(&error))
        }
    };

    let external_payload_len = response.payload_len();
    let pending_completion = response.requires_compio_completion();
    let (message, read_payload) = response.into_parts();
    let response_limit = max_frame_size.min(MAX_FRAME_SIZE as usize);
    let declared_size =
        (crate::message::PROTOCOL_USIZE + message.header_len() + external_payload_len)
            .saturating_sub(std::mem::size_of::<i32>());
    if declared_size > response_limit {
        let error = CommonErrorExt::from(format!(
            "request({}) response frame is {} bytes, over the {} byte limit",
            message.req_id(),
            declared_size,
            response_limit
        ));
        if pending_completion {
            let abort = Err(IOError::with_msg(
                std::io::Error::other(error.to_string()),
                "Compio response rejected before splice submission",
            ));
            handler.compio_complete(&abort, connection_state)?;
        }
        return Ok(CompioResponse::from_message(message.error_ext(&error)));
    }
    Ok(CompioResponse::from_parts(message, read_payload))
}

async fn dispatch<M: MessageHandler>(
    rt: &Arc<Runtime>,
    handler: &Arc<M>,
    request: Message,
    max_frame_size: usize,
    metrics: Option<RpcConnectionMetrics>,
) -> IOResult<Message> {
    if let Some(metrics) = &metrics {
        metrics.observe_since(RpcStage::DispatchWait, request.time);
    }
    let response = if handler.is_sync(&request) {
        let blocking_wait = metrics
            .as_ref()
            .map(|metrics| metrics.timer(RpcStage::BlockingPoolWait));
        let execution_metrics = metrics.clone();
        let join = if let Some(handler_rt) = handler.get_rt(&request) {
            let handler = handler.clone();
            handler_rt.spawn_blocking(move || {
                drop(blocking_wait);
                let _execution = execution_metrics
                    .as_ref()
                    .map(|metrics| metrics.timer(RpcStage::HandlerExecution));
                call_sync(handler, request)
            })
        } else {
            let handler = handler.clone();
            rt.spawn_blocking(move || {
                drop(blocking_wait);
                let _execution = execution_metrics
                    .as_ref()
                    .map(|metrics| metrics.timer(RpcStage::HandlerExecution));
                call_sync(handler, request)
            })
        };
        join.await?
    } else {
        let handler = handler.clone();
        rt.spawn(async move {
            let _execution = metrics
                .as_ref()
                .map(|metrics| metrics.timer(RpcStage::HandlerExecution));
            let protocol = request.protocol;
            match handler.async_handle(request).await {
                Ok(response) => response,
                Err(error) => Builder::protocol(protocol).build().error_ext(&error),
            }
        })
        .await?
    };

    let response_limit = max_frame_size.min(MAX_FRAME_SIZE as usize);
    let declared_size = response
        .total_len()
        .saturating_sub(std::mem::size_of::<i32>());
    if declared_size > response_limit {
        let error = CommonErrorExt::from(format!(
            "request({}) response frame is {} bytes, over the {} byte limit",
            response.req_id(),
            declared_size,
            response_limit
        ));
        Ok(response.error_ext(&error))
    } else {
        Ok(response)
    }
}

fn call_sync<M: MessageHandler>(handler: Arc<M>, request: Message) -> Message {
    match handler.handle(&request) {
        Ok(response) => response,
        Err(error) => request.error_ext(&error),
    }
}

#[cfg(test)]
mod tests {
    use super::{dispatch_compio, CompioServer};
    use crate::handler::{HandlerService, MessageHandler};
    use crate::message::{Builder, Message};
    use crate::server::compio_read::{
        CompioShardReadAdmission, CompioShardReadCancellation, CompioSplicePool,
    };
    use crate::server::{
        CompioConnectionIo, CompioDispatch, CompioReadResult, CompioResponse, ServerConf,
    };
    use crate::NetworkBackend;
    use bytes::BytesMut;
    use curvine_core_error::CommonErrorExt;
    use curvine_io::{DataSlice, IOResult};
    use curvine_net::net::NetUtils;
    use curvine_runtime::runtime::{RpcRuntime, Runtime};
    use std::future::Future;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Arc};
    use std::thread;
    use std::time::{Duration, Instant};

    struct EchoOnBlockingThread {
        executed_on: mpsc::Sender<String>,
    }

    impl MessageHandler for EchoOnBlockingThread {
        type Error = CommonErrorExt;
        type CompioState = ();

        fn handle(&self, message: &Message) -> Result<Message, Self::Error> {
            assert!(message.time.is_some());
            self.executed_on
                .send(thread::current().name().unwrap_or("unnamed").to_string())
                .unwrap();
            Ok(message.success_with_data(
                None,
                DataSlice::Buffer(BytesMut::from(message.data.as_slice())),
            ))
        }
    }

    struct AbandonedCompioTransaction {
        pending: Arc<AtomicBool>,
    }

    impl MessageHandler for AbandonedCompioTransaction {
        type Error = CommonErrorExt;
        type CompioState = ();

        fn handle(&self, message: &Message) -> Result<Message, Self::Error> {
            Ok(message.success())
        }

        #[allow(clippy::manual_async_fn)]
        fn compio_handle(
            &self,
            _message: Message,
            _io: &CompioConnectionIo,
            _state: &mut (),
        ) -> impl Future<Output = Result<CompioDispatch, Self::Error>> {
            let pending = self.pending.clone();
            async move {
                assert!(pending.swap(true, Ordering::AcqRel) == false);
                Err(CommonErrorExt::from(
                    "abandoned after pending transaction creation".to_string(),
                ))
            }
        }

        fn compio_abort_pending(
            &self,
            _error: &curvine_io::IOError,
            _state: &mut (),
        ) -> IOResult<()> {
            assert!(self.pending.swap(false, Ordering::AcqRel));
            Ok(())
        }
    }

    struct OversizedLinkedResponse {
        path: String,
        pending: Arc<AtomicBool>,
    }

    impl MessageHandler for OversizedLinkedResponse {
        type Error = CommonErrorExt;
        type CompioState = ();

        fn handle(&self, message: &Message) -> Result<Message, Self::Error> {
            Ok(message.success())
        }

        #[allow(clippy::manual_async_fn)]
        fn compio_handle(
            &self,
            message: Message,
            io: &CompioConnectionIo,
            _state: &mut (),
        ) -> impl Future<Output = Result<CompioDispatch, Self::Error>> {
            let path = self.path.clone();
            let pending = self.pending.clone();
            async move {
                let response = message.success();
                let read = io
                    .read_local_file_selected(
                        Some(std::fs::File::open(path).unwrap()),
                        0,
                        16 * 1024,
                        false,
                        &response,
                    )
                    .await
                    .unwrap();
                let CompioReadResult::Splice(read) = read else {
                    panic!("test did not select linked splice")
                };
                let (payload, _) = read.into_parts();
                assert!(pending
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok());
                Ok(CompioDispatch::Handled(
                    CompioResponse::with_splice_payload(response, payload),
                ))
            }
        }

        fn compio_complete(&self, result: &IOResult<()>, _state: &mut ()) -> IOResult<()> {
            assert!(result.is_err());
            assert!(self.pending.swap(false, Ordering::AcqRel));
            Ok(())
        }
    }

    struct EchoService {
        executed_on: mpsc::Sender<String>,
    }

    impl HandlerService for EchoService {
        type Item = EchoOnBlockingThread;

        fn get_message_handler(&self, _: Option<curvine_net::net::ConnState>) -> Self::Item {
            EchoOnBlockingThread {
                executed_on: self.executed_on.clone(),
            }
        }
    }

    fn server_conf() -> ServerConf {
        let mut conf = ServerConf::with_hostname("127.0.0.1", 0);
        conf.network_backend = NetworkBackend::Compio;
        conf.compio_cpus = vec![unsafe { libc::sched_getcpu().max(0) as usize }];
        conf.compio_shards = 1;
        conf.compio_ring_capacity = 64;
        conf.compio_event_interval = 32;
        conf.compio_command_capacity = 8;
        conf.compio_max_connections_per_shard = 8;
        conf.compio_max_frame_size = 1024 * 1024;
        conf.close_idle = false;
        conf
    }

    #[test]
    fn abandoned_pending_transaction_is_aborted_on_handler_error() {
        let pending = Arc::new(AtomicBool::new(false));
        let handler = Arc::new(AbandonedCompioTransaction {
            pending: pending.clone(),
        });
        let rt = Arc::new(Runtime::new("compio-abandoned-pending", 1, 1));
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(async move {
                let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                    None,
                    CompioShardReadCancellation::new(),
                    None,
                    1024 * 1024,
                    true,
                );
                let response = dispatch_compio(
                    &rt,
                    &handler,
                    &io,
                    Builder::new_rpc(7).req_id(94).build(),
                    1024 * 1024,
                    None,
                    None,
                    &mut (),
                )
                .await
                .unwrap();
                assert!(response.not_empty());
                assert!(!response.requires_compio_completion());
                assert!(!pending.load(Ordering::Acquire));
            });
    }

    #[test]
    fn oversized_linked_response_aborts_pending_transaction_before_send() {
        let path = curvine_runtime::common::Utils::test_file();
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, vec![0x7bu8; 16 * 1024]).unwrap();
        let pending = Arc::new(AtomicBool::new(false));
        let handler = Arc::new(OversizedLinkedResponse {
            path: path.clone(),
            pending: pending.clone(),
        });
        let rt = Arc::new(Runtime::new("compio-oversized-linked", 1, 1));
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(async move {
                let admission = CompioShardReadAdmission::new(1, 16 * 1024, None);
                let pool = CompioSplicePool::new(1);
                let io = CompioConnectionIo::with_linked_splice_pool_and_frame_size(
                    Some(admission.clone()),
                    CompioShardReadCancellation::new(),
                    Some(pool.clone()),
                    1024 * 1024,
                    true,
                );
                let response = dispatch_compio(
                    &rt,
                    &handler,
                    &io,
                    Builder::new_rpc(7).req_id(93).build(),
                    1024,
                    None,
                    None,
                    &mut (),
                )
                .await
                .unwrap();
                assert!(!response.requires_compio_completion());
                assert!(response.not_empty());
                assert!(!pending.load(Ordering::Acquire));
                assert_eq!(pool.available_pipe_count(), 0);
                assert_eq!(admission.available_operations(), 1);
                assert_eq!(admission.available_bytes(), 16 * 1024);
            });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn tokio_blocking_handler_round_trips_owned_payload() {
        let rt = Arc::new(Runtime::new("compio-bridge-test", 1, 2));
        let server = CompioServer::start(&server_conf(), rt).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let (executed_tx, executed_rx) = mpsc::channel();
        server
            .try_attach(
                stream,
                EchoOnBlockingThread {
                    executed_on: executed_tx,
                },
            )
            .unwrap();

        let request = Builder::new_rpc(7)
            .req_id(91)
            .seq_id(3)
            .data(DataSlice::Buffer(BytesMut::from(&b"local file bytes"[..])))
            .build();
        let mut encoded = BytesMut::new();
        request.encode(&mut encoded).unwrap();
        client.write_all(&encoded[..17]).unwrap();
        client.write_all(&encoded[17..]).unwrap();

        let mut protocol = [0u8; crate::message::PROTOCOL_USIZE];
        client.read_exact(&mut protocol).unwrap();
        let mut protocol_buf = BytesMut::from(&protocol[..]);
        let (decoded, header_len, data_len) = Message::decode_protocol(&mut protocol_buf).unwrap();
        assert_eq!(decoded.req_id, 91);
        assert_eq!(decoded.seq_id, 3);
        assert_eq!(header_len, 0);
        let mut data = vec![0; data_len as usize];
        client.read_exact(&mut data).unwrap();
        assert_eq!(data, b"local file bytes");
        assert!(!executed_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .starts_with("orpc-compio-"));
    }

    #[test]
    fn idle_connection_survives_when_idle_close_is_disabled() {
        let rt = Arc::new(Runtime::new("compio-idle-test", 1, 2));
        let mut conf = server_conf();
        conf.timeout_ms = 40;
        conf.close_idle = false;
        let server = CompioServer::start(&conf, rt).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let (executed_tx, executed_rx) = mpsc::channel();
        server
            .try_attach(
                stream,
                EchoOnBlockingThread {
                    executed_on: executed_tx,
                },
            )
            .unwrap();

        thread::sleep(Duration::from_millis(120));
        let request = Builder::new_rpc(7)
            .req_id(77)
            .data(DataSlice::Buffer(BytesMut::from(&b"idle"[..])))
            .build();
        let mut encoded = BytesMut::new();
        request.encode(&mut encoded).unwrap();
        client.write_all(&encoded).unwrap();

        let mut protocol = [0u8; crate::message::PROTOCOL_USIZE];
        client.read_exact(&mut protocol).unwrap();
        let mut protocol_buf = BytesMut::from(&protocol[..]);
        let (response, _, data_len) = Message::decode_protocol(&mut protocol_buf).unwrap();
        assert_eq!(response.req_id, 77);
        let mut data = vec![0; data_len as usize];
        client.read_exact(&mut data).unwrap();
        assert_eq!(data, b"idle");
        executed_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let started = Instant::now();
        drop(server);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "Compio server drop must not join shards on the caller thread"
        );
    }

    #[test]
    fn partial_frame_expires_without_reusing_connection() {
        let rt = Arc::new(Runtime::new("compio-partial-test", 1, 2));
        let mut conf = server_conf();
        conf.timeout_ms = 40;
        conf.close_idle = false;
        let server = CompioServer::start(&conf, rt).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let (executed_tx, executed_rx) = mpsc::channel();
        server
            .try_attach(
                stream,
                EchoOnBlockingThread {
                    executed_on: executed_tx,
                },
            )
            .unwrap();

        client.write_all(&[1, 2, 3, 4, 5]).unwrap();
        let started = Instant::now();
        let mut response = [0; 1];
        match client.read(&mut response) {
            Ok(0) => {}
            Err(error) if matches!(error.kind(), std::io::ErrorKind::ConnectionReset) => {}
            other => panic!("partial Compio frame should close the stream, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(
            executed_rx.try_recv().is_err(),
            "the partial frame must not reach the business handler"
        );
    }

    #[test]
    fn shard_connection_limit_rejects_excess_attachment() {
        let rt = Arc::new(Runtime::new("compio-limit-test", 1, 2));
        let mut conf = server_conf();
        conf.compio_max_connections_per_shard = 1;
        let server = CompioServer::start(&conf, rt).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (executed_tx, _executed_rx) = mpsc::channel();

        let _client_one = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream_one, _) = listener.accept().unwrap();
        stream_one.set_nonblocking(true).unwrap();
        server
            .try_attach(
                stream_one,
                EchoOnBlockingThread {
                    executed_on: executed_tx.clone(),
                },
            )
            .unwrap();

        let _client_two = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream_two, _) = listener.accept().unwrap();
        stream_two.set_nonblocking(true).unwrap();
        let error = server
            .try_attach(
                stream_two,
                EchoOnBlockingThread {
                    executed_on: executed_tx,
                },
            )
            .unwrap_err();
        assert!(error.to_string().contains("connection limit"));
    }

    #[test]
    fn rpc_server_stop_waits_for_compio_shards() {
        let rt = Arc::new(Runtime::new("compio-stop-test", 1, 2));
        let port = NetUtils::hold_available_port();
        let mut conf = server_conf();
        conf.port = port;
        conf.compio_async_read = true;
        conf.compio_max_read_ops_per_shard = 8;
        conf.compio_max_read_bytes_per_shard = 32 * 1024 * 1024;
        let (executed_tx, _executed_rx) = mpsc::channel();
        let server = crate::server::RpcServer::with_rt(
            rt.clone(),
            conf,
            EchoService {
                executed_on: executed_tx,
            },
        );
        let stop = server.stop_handle();
        let mut state = server.start();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(2), state.wait_running())
                .await
                .unwrap()
                .unwrap();
            stop.notify_one();
            tokio::time::timeout(Duration::from_secs(6), state.wait_stop())
                .await
                .expect("RpcServer Stop must wait for Compio teardown without blocking")
                .unwrap();
        });
    }

    #[test]
    fn compio_startup_failure_falls_back_before_accepting_bytes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let rt = Arc::new(Runtime::new("compio-fallback-test", 1, 2));
        let port = NetUtils::hold_available_port();
        let mut conf = server_conf();
        conf.port = port;
        conf.compio_cpus = vec![libc::CPU_SETSIZE as usize];
        let (executed_tx, _executed_rx) = mpsc::channel();
        let service = EchoService {
            executed_on: executed_tx,
        };
        let server = crate::server::RpcServer::with_rt(rt.clone(), conf, service);
        let mut state = server.new_state_listener();
        rt.block_on(async {
            let task = rt.spawn(async move { server.run().await.unwrap() });
            tokio::time::timeout(Duration::from_secs(2), state.wait_running())
                .await
                .unwrap()
                .unwrap();

            let mut client = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            let request = Builder::new_rpc(7).req_id(1234).build();
            let mut encoded = BytesMut::new();
            request.encode(&mut encoded).unwrap();
            client.write_all(&encoded).await.unwrap();
            let mut protocol = [0u8; crate::message::PROTOCOL_USIZE];
            client.read_exact(&mut protocol).await.unwrap();
            let mut protocol_buf = BytesMut::from(&protocol[..]);
            let (response, header_len, data_len) =
                Message::decode_protocol(&mut protocol_buf).unwrap();
            assert_eq!(response.req_id, 1234);
            assert_eq!(header_len, 0);
            assert_eq!(data_len, 0);
            task.abort();
            let _ = task.await;
        });
    }
}
