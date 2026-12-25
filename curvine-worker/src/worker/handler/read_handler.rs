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

use crate::worker::block::BlockStore;
use crate::worker::handler::ReadContext;
use crate::worker::storage::BlockReadContext;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::worker::storage::PositionalReadPlan;
use crate::worker::worker_metrics::{WorkerReadStage, WorkerReadStageMetrics};
use crate::worker::{Worker, WorkerMetrics};
use curvine_core_error::ErrorExt;
use curvine_core_error::{err_box, ternary, try_option_mut, CommonResult};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_io::{CacheManager, ReadAheadTask};
use curvine_proto::{BlockReadResponse, DataHeaderProto};
use curvine_rpc::message::{Builder, Message, RequestStatus};
use curvine_runtime::common::{ByteUnit, TimeSpent};
use log::{info, warn};
use std::fs::File;
use std::mem;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
pub(crate) struct CompioReadPlan {
    pub(crate) positional: PositionalReadPlan,
    pub(crate) file_seed: Option<File>,
    pub(crate) dir_id: u32,
    pub(crate) path: String,
}

pub struct ReadHandler {
    pub(crate) store: BlockStore,
    pub(crate) os_cache: CacheManager,
    pub(crate) context: Option<ReadContext>,
    pub(crate) file: Option<BlockReadContext>,
    pub(crate) last_task: Option<ReadAheadTask>,
    pub(crate) io_slow_us: u64,
    pub(crate) enable_send_file: bool,
    pub(crate) compio_async_read: bool,
    pub(crate) compio_file_seed: Option<File>,
    pub(crate) compio_read_started: bool,
    pub(crate) metrics: &'static WorkerMetrics,
    compio_stage_metrics: Option<WorkerReadStageMetrics>,
    tokio_sendfile_stage_metrics: Option<WorkerReadStageMetrics>,
    tokio_buffered_stage_metrics: Option<WorkerReadStageMetrics>,
}

impl ReadHandler {
    pub const MAX_READ_AHEAD: i64 = 16 * 1024 * 1024;

    fn can_short_circuit(logical_len: i64, physical_len: i64) -> bool {
        physical_len >= logical_len
    }

    fn record_read_error(metrics: &WorkerMetrics, dir_id: u32, e: &impl std::fmt::Display) {
        let dir_id = dir_id.to_string();
        warn!("Read from storage dir {} failed: {}", dir_id, e);
        metrics
            .read_error_count
            .with_label_values(&[dir_id.as_str()])
            .inc();
    }

    pub fn new(
        store: BlockStore,
        read_enable_send_file: bool,
        compio_async_read: bool,
    ) -> CommonResult<Self> {
        let metrics = Worker::get_metrics()?;
        let conf = Worker::get_conf()?;
        Ok(Self {
            store,
            os_cache: CacheManager::with_place(),
            context: None,
            file: None,
            last_task: None,
            io_slow_us: conf.worker.io_slow_us(),
            enable_send_file: read_enable_send_file && conf.worker.enable_send_file,
            compio_async_read,
            compio_file_seed: None,
            compio_read_started: false,
            metrics,
            compio_stage_metrics: metrics.read_stage_metrics("compio_same_shard"),
            tokio_sendfile_stage_metrics: metrics.read_stage_metrics("tokio_sendfile"),
            tokio_buffered_stage_metrics: metrics.read_stage_metrics("tokio_buffered"),
        })
    }

    pub fn open(&mut self, msg: &Message) -> FsResult<Message> {
        let mut context = ReadContext::from_req(msg)?;
        let conf = Worker::get_conf()?;
        let max_block_size = conf.master.max_block_size;
        let stored = self.store.get_block(context.block_id).map_err(|e| {
            FsError::block_not_found(context.block_id)
                .ctx(format!("worker block store lookup failed: {}", e))
        })?;

        // The Master/client length is the logical boundary. Worker metadata
        // may briefly describe an older physical generation.
        let logical_len = context.len;
        if logical_len < 0 || logical_len > max_block_size {
            return err_box!(
                "Advertised block length {} is outside 0..={}",
                logical_len,
                max_block_size
            );
        }
        if context.off < 0 {
            return err_box!(
                "Invalid read offset: {}, block length: {}",
                context.off,
                logical_len
            );
        }
        if context.off > logical_len {
            return err_box!(
                "The length of the requested data exceeds the maximum length of the block file,             request off {}, file len {}",
                context.off,
                logical_len
            );
        }

        if context.chunk_size <= 0 {
            return err_box!("chunk_size must be greater than 0");
        }

        if context.chunk_size as i64 > Self::MAX_READ_AHEAD {
            return err_box!(
                "chunk_size {} exceeds maximum allowed value {}",
                context.chunk_size,
                Self::MAX_READ_AHEAD
            );
        }

        if context.enable_read_ahead && context.read_ahead_len > Self::MAX_READ_AHEAD {
            return err_box!(
                "The pre-read size exceeds the maximum value allowed by the system.                 The current value is {}. The maximum allowed value is: {}",
                context.read_ahead_len,
                Self::MAX_READ_AHEAD
            );
        }

        // Short-circuit local reads cannot synthesize sparse tails; force the
        // remote path when logical length exceeds physical worker bytes.
        let sc_path = if context.short_circuit {
            self.store
                .short_circuit_by_id(context.block_id)?
                .filter(|(_, _, physical_len)| Self::can_short_circuit(logical_len, *physical_len))
        } else {
            None
        };

        let (meta, is_short_circuit, path, file) = if let Some((meta, path, _)) = sc_path {
            (meta, true, path, None)
        } else {
            // Opening validates the block file (e.g. truncation); record the
            // failure on the worker before returning it to the client.
            let (meta, file) = self
                .store
                .open_reader_by_id(context.block_id, context.off, logical_len)
                .inspect_err(|e| Self::record_read_error(self.metrics, stored.dir_id(), e))?;
            let path = file.path().to_string();
            (meta, false, path, Some(file))
        };
        let label = if is_short_circuit { "local" } else { "remote" };
        context.dir_id = meta.dir_id();

        self.os_cache = CacheManager::new(
            context.enable_read_ahead,
            context.read_ahead_len,
            context.drop_cache_len,
            context.chunk_size as i64,
        );

        let log_msg = format!(
            "Read {}-block start req_id: {}, path: {:?}, chunk_size: {}, read len: {}, read_ahead: {}-{}",
            label,
            context.req_id,
            path,
            context.chunk_size,
            ByteUnit::byte_to_string(context.len as u64),
            self.os_cache.enable,
            self.os_cache.read_ahead_len
        );

        let response = BlockReadResponse {
            id: context.block_id,
            len: logical_len,
            path: ternary!(is_short_circuit, Some(path), None),
            storage_type: meta.storage_type().into(),
        };

        let compio_file_seed = if self.compio_async_read {
            match &file {
                Some(file) if file.supports_positional_read() => file.local_file_seed()?,
                _ => None,
            }
        } else {
            None
        };
        if self.compio_async_read {
            if compio_file_seed.is_some() {
                self.metrics.compio_read_sessions.inc();
            } else if file.is_some() {
                self.metrics.compio_sync_read_fallbacks.inc();
            }
        }
        self.compio_file_seed = compio_file_seed;
        self.compio_read_started = false;
        self.last_task = None;
        let _ = mem::replace(&mut self.file, file);
        let _ = self.context.replace(context);

        self.metrics.read_blocks.with_label_values(&[label]).inc();
        info!("{}", log_msg);

        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn check_context(context: &ReadContext, msg: &Message) -> FsResult<()> {
        if context.req_id != msg.req_id() {
            return err_box!(
                "Request id mismatch, expected {}, actual {}",
                context.req_id,
                msg.req_id()
            );
        }
        Ok(())
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn compio_read_eligible(&self, msg: &Message) -> bool {
        self.compio_async_read
            && self
                .context
                .as_ref()
                .is_some_and(|context| context.req_id == msg.req_id())
            && self
                .file
                .as_ref()
                .is_some_and(BlockReadContext::supports_positional_read)
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn prepare_compio_read(
        &mut self,
        msg: &Message,
    ) -> FsResult<Option<CompioReadPlan>> {
        let _plan_timer = self
            .compio_stage_metrics
            .as_ref()
            .filter(|_| msg.stage_metrics_sampled())
            .map(|metrics| metrics.timer(WorkerReadStage::Plan));
        if !self.compio_async_read {
            return Ok(None);
        }
        let Some(file) = self.file.as_ref() else {
            return Ok(None);
        };
        let Some(context) = self.context.as_ref() else {
            return Ok(None);
        };
        if !file.supports_positional_read() {
            return Ok(None);
        }
        Self::check_context(context, msg)?;

        let offset = if msg.header_len() > 0 {
            Some(msg.parse_header::<DataHeaderProto>()?.offset)
        } else {
            None
        };
        let positional = file.prepare_positional_read(offset, context.chunk_size)?;
        let file_seed = if self.compio_read_started {
            None
        } else {
            let Some(seed) = self.compio_file_seed.take() else {
                return err_box!(
                    "Compio read session for block {} has no local file descriptor",
                    context.block_id
                );
            };
            Some(seed)
        };

        self.last_task = file.read_ahead_at(&self.os_cache, &positional, self.last_task.take());
        self.compio_read_started = true;
        Ok(Some(CompioReadPlan {
            positional,
            file_seed,
            dir_id: context.dir_id,
            path: file.path().to_string(),
        }))
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn finish_compio_read(
        &mut self,
        msg: &Message,
        plan: &CompioReadPlan,
        bytes: bytes::BytesMut,
        used_us: u64,
    ) -> FsResult<Message> {
        let len = bytes.len();
        self.finish_compio_read_payload(msg, plan, len, used_us)?;
        Ok(msg.success_with_data(None, curvine_io::DataSlice::Buffer(bytes)))
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn finish_compio_splice_read(
        &mut self,
        msg: &Message,
        plan: &CompioReadPlan,
        len: usize,
        used_us: u64,
        response: Message,
    ) -> FsResult<Message> {
        self.commit_compio_splice_read(msg, plan, len, used_us)?;
        Ok(response)
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn commit_compio_splice_read(
        &mut self,
        msg: &Message,
        plan: &CompioReadPlan,
        len: usize,
        used_us: u64,
    ) -> FsResult<()> {
        self.finish_compio_read_payload(msg, plan, len, used_us)?;
        self.metrics.record_compio_splice_read(len);
        Ok(())
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn finish_compio_read_payload(
        &mut self,
        msg: &Message,
        plan: &CompioReadPlan,
        len: usize,
        used_us: u64,
    ) -> FsResult<()> {
        let response_timer = self
            .compio_stage_metrics
            .as_ref()
            .filter(|_| msg.stage_metrics_sampled())
            .map(|metrics| metrics.timer(WorkerReadStage::ResponseBuild));
        let context = try_option_mut!(self.context);
        Self::check_context(context, msg)?;
        let file = try_option_mut!(self.file);
        file.commit_positional_read(&plan.positional, len)?;

        if used_us >= self.io_slow_us {
            warn!(
                "Slow read data from disk cost: {}us (threshold={}us), path: {} ",
                used_us, self.io_slow_us, plan.path
            );
        }
        self.metrics.record_compio_read(len, used_us);
        if msg.stage_metrics_sampled() {
            if let Some(metrics) = &self.compio_stage_metrics {
                metrics.record_bytes(len);
            }
        }
        drop(response_timer);
        Ok(())
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn record_compio_splice_read_fallback(&self) {
        self.metrics.compio_splice_read_fallbacks.inc();
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn record_compio_read_error(
        &self,
        plan: &CompioReadPlan,
        error: &impl std::fmt::Display,
    ) {
        Self::record_read_error(self.metrics, plan.dir_id, error);
        self.metrics.compio_read_error_count.inc();
    }

    pub fn read(&mut self, msg: &Message) -> FsResult<Message> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);
        let enable_send_file = self.enable_send_file && file.supports_send_file();
        let stage_metrics = if msg.stage_metrics_sampled() {
            if enable_send_file {
                self.tokio_sendfile_stage_metrics.clone()
            } else {
                self.tokio_buffered_stage_metrics.clone()
            }
        } else {
            None
        };
        let plan_timer = stage_metrics
            .as_ref()
            .map(|metrics| metrics.timer(WorkerReadStage::Plan));

        if msg.header_len() > 0 {
            let header: DataHeaderProto = msg.parse_header()?;
            file.seek_to(header.offset)?;
        }

        let spend = TimeSpent::new();
        if let Some(local) = file.as_local_mut() {
            self.last_task = local.read_ahead(&self.os_cache, self.last_task.take());
        }

        drop(plan_timer);
        let file_read_timer = stage_metrics
            .as_ref()
            .map(|metrics| metrics.timer(WorkerReadStage::FileRead));
        let region = match file.read_region(enable_send_file, context.chunk_size) {
            Ok(region) => region,
            Err(e) => {
                Self::record_read_error(self.metrics, context.dir_id, &e);
                if file.checksum_mismatch() {
                    self.store.report_corrupt(context.block_id, file.path());
                }
                return Err(e.into());
            }
        };

        drop(file_read_timer);
        let response_timer = stage_metrics
            .as_ref()
            .map(|metrics| metrics.timer(WorkerReadStage::ResponseBuild));
        let used = spend.used_us();
        if used >= self.io_slow_us {
            warn!(
                "Slow read data from disk cost: {}us (threshold={}us), path: {} ",
                used,
                self.io_slow_us,
                file.path()
            );
        }
        self.metrics.record_tokio_read(region.len(), used);
        if let Some(metrics) = &stage_metrics {
            metrics.record_bytes(region.len());
        }
        let response = msg.success_with_data(None, region);
        drop(response_timer);

        Ok(response)
    }

    pub fn complete(&mut self, msg: &Message) -> FsResult<Message> {
        let _block_id = match &self.context {
            Some(v) => {
                Self::check_context(v, msg)?;
                v.block_id
            }
            None => -1,
        };

        self.file = None;
        self.compio_file_seed = None;
        self.compio_read_started = false;
        self.last_task = None;

        info!("Read block end for req_id {}", msg.req_id());
        Ok(msg.success())
    }

    pub fn handle(&mut self, msg: &Message) -> FsResult<Message> {
        let request_status = msg.request_status();

        match request_status {
            RequestStatus::Open => self.open(msg),

            RequestStatus::Running => self.read(msg),

            RequestStatus::Complete => self.complete(msg),

            _ => err_box!("Unsupported request type"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ReadHandler;

    #[test]
    fn short_circuit_requires_live_physical_coverage() {
        assert!(ReadHandler::can_short_circuit(20, 50));
        assert!(!ReadHandler::can_short_circuit(50, 20));
    }
}
