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
use crate::worker::storage::Dataset;
use curvine_core_error::CommonResult;
use curvine_metrics::{
    Counter, CounterSum, CounterVec, Gauge, GaugeVec, Histogram, HistogramVec, Metrics,
    Metrics as m,
};
use std::fmt::{Debug, Formatter};
use std::time::Instant;

const WORKER_STAGE_BUCKETS_US: &[f64] = &[
    1.0,
    2.0,
    5.0,
    10.0,
    20.0,
    50.0,
    100.0,
    200.0,
    500.0,
    1_000.0,
    2_000.0,
    5_000.0,
    10_000.0,
    50_000.0,
    100_000.0,
    500_000.0,
    1_000_000.0,
];

#[derive(Clone, Copy)]
pub(crate) enum WorkerReadStage {
    Plan,
    FileRead,
    ResponseBuild,
}

impl WorkerReadStage {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Plan => "read_plan",
            Self::FileRead => "file_read",
            Self::ResponseBuild => "response_build",
        }
    }
}

#[derive(Clone)]
pub(crate) struct WorkerReadStageMetrics {
    plan: Histogram,
    file_read: Histogram,
    response_build: Histogram,
    bytes: Counter,
}

impl WorkerReadStageMetrics {
    pub(crate) fn timer(&self, stage: WorkerReadStage) -> WorkerReadMetricTimer {
        WorkerReadMetricTimer::new(match stage {
            WorkerReadStage::Plan => self.plan.clone(),
            WorkerReadStage::FileRead => self.file_read.clone(),
            WorkerReadStage::ResponseBuild => self.response_build.clone(),
        })
    }

    pub(crate) fn record_bytes(&self, bytes: usize) {
        self.bytes.inc_by(bytes as i64);
    }
}

pub(crate) struct WorkerReadMetricTimer {
    start: Instant,
    histogram: Histogram,
}

impl WorkerReadMetricTimer {
    fn new(histogram: Histogram) -> Self {
        Self {
            start: Instant::now(),
            histogram,
        }
    }
}

impl Drop for WorkerReadMetricTimer {
    fn drop(&mut self) {
        self.histogram
            .observe(self.start.elapsed().as_micros() as f64);
    }
}

pub struct WorkerMetrics {
    store: BlockStore,

    pub(crate) write_bytes: CounterVec,
    pub(crate) write_time_us: CounterVec,
    pub(crate) write_count: CounterVec,
    pub(crate) write_blocks: CounterVec,
    pub(crate) slow_write_count: CounterVec,
    pub(crate) write_error_count: CounterVec,

    pub(crate) read_bytes: CounterSum,
    pub(crate) read_time_us: CounterSum,
    pub(crate) read_count: CounterSum,
    tokio_read_bytes: Counter,
    tokio_read_time_us: Counter,
    tokio_read_count: Counter,
    pub(crate) read_blocks: CounterVec,
    pub(crate) read_error_count: CounterVec,
    pub(crate) compio_read_sessions: Counter,
    pub(crate) compio_sync_read_fallbacks: Counter,
    pub(crate) compio_splice_read_fallbacks: Counter,
    pub(crate) compio_splice_read_count: Counter,
    pub(crate) compio_splice_read_bytes: Counter,
    pub(crate) compio_read_count: Counter,
    pub(crate) compio_read_bytes: Counter,
    pub(crate) compio_read_time_us: Counter,
    pub(crate) compio_read_error_count: Counter,
    io_stage_metrics_enabled: bool,
    read_stage_duration_us: Option<HistogramVec>,
    read_response_bytes_total: Option<CounterVec>,
    pub(crate) checksum_invalidated_count: Counter,
    pub(crate) truncated_invalidated_count: Counter,

    pub(crate) block_store_stripe_lock_wait_us: HistogramVec,
    pub(crate) block_dataset_write_lock_wait_us: HistogramVec,
    pub(crate) block_dataset_write_lock_hold_us: HistogramVec,
    pub(crate) file_layout_operation_us: HistogramVec,

    pub(crate) capacity: Gauge,
    pub(crate) available: Gauge,
    pub(crate) fs_used: Gauge,
    pub(crate) storage_failed: Gauge,
    pub(crate) num_blocks: Gauge,
    pub(crate) store_total_disks: Gauge,
    pub(crate) num_blocks_to_delete: Gauge,

    /// Per-directory free-space ratio (0.1 = 10%). Pre-reserved, pre-guard.
    pub(crate) disk_free_ratio: GaugeVec,
    /// Writes rejected because storage admission reported insufficient capacity.
    pub(crate) disk_full_rejected_writes: Counter,
}

impl WorkerMetrics {
    pub fn new(store: BlockStore, io_stage_metrics_enabled: bool) -> CommonResult<Self> {
        let tokio_read_bytes = Counter::new(
            "tokio_read_bytes_source",
            "Unexported Tokio Worker read byte source",
        )?;
        let tokio_read_time_us = Counter::new(
            "tokio_read_time_us_source",
            "Unexported Tokio Worker read time source",
        )?;
        let tokio_read_count = Counter::new(
            "tokio_read_count_source",
            "Unexported Tokio Worker read count source",
        )?;
        let compio_read_count = m::new_counter(
            "compio_read_count",
            "Running reads completed through same-shard Compio I/O",
        )?;
        let compio_read_bytes = m::new_counter(
            "compio_read_bytes",
            "Bytes read through same-shard Compio I/O",
        )?;
        let compio_read_time_us = m::new_counter(
            "compio_read_time_us",
            "Storage completion time for same-shard Compio reads in microseconds",
        )?;
        let read_count = m::new_counter_sum(
            "read_count",
            "Number of reads",
            tokio_read_count.clone(),
            compio_read_count.clone(),
        )?;
        let read_bytes = m::new_counter_sum(
            "read_bytes",
            "worker read total bytes",
            tokio_read_bytes.clone(),
            compio_read_bytes.clone(),
        )?;
        let read_time_us = m::new_counter_sum(
            "read_time_us",
            "Microseconds spent read",
            tokio_read_time_us.clone(),
            compio_read_time_us.clone(),
        )?;
        let wm = Self {
            store,

            write_bytes: m::new_counter_vec(
                "write_bytes",
                "worker writes total bytes",
                &["dir_id"],
            )?,
            write_time_us: m::new_counter_vec(
                "write_time_us",
                "Microseconds spent writing",
                &["dir_id"],
            )?,
            write_count: m::new_counter_vec(
                "write_count",
                "Number of writes",
                &["dir_id"],
            )?,
            write_blocks: m::new_counter_vec("write_blocks", "write_blocks", &["dir_id", "type"])?,
            slow_write_count: m::new_counter_vec(
                "slow_write_count",
                "Writes slower than the io_slow_threshold",
                &["dir_id"],
            )?,
            write_error_count: m::new_counter_vec(
                "write_error_count",
                "Writes that failed with an IO error",
                &["dir_id"],
            )?,

            read_bytes,
            read_time_us,
            read_count,
            tokio_read_bytes,
            tokio_read_time_us,
            tokio_read_count,
            read_blocks: m::new_counter_vec("read_blocks", "read_blocks", &["type"])?,
            read_error_count: m::new_counter_vec(
                "read_error_count",
                "Reads that failed with an IO error",
                &["dir_id"],
            )?,
            compio_read_sessions: m::new_counter(
                "compio_read_sessions",
                "Read sessions eligible for same-shard Compio I/O",
            )?,
            compio_sync_read_fallbacks: m::new_counter(
                "compio_sync_read_fallbacks",
                "Compio read sessions that retained the synchronous fallback",
            )?,
            compio_splice_read_fallbacks: m::new_counter(
                "compio_splice_read_fallbacks",
                "Eligible Compio splice reads that retained the buffered same-shard path",
            )?,
            compio_splice_read_count: m::new_counter(
                "compio_splice_read_count",
                "Reads staged through the Compio file-to-pipe splice route",
            )?,
            compio_splice_read_bytes: m::new_counter(
                "compio_splice_read_bytes",
                "Payload bytes staged through the Compio file-to-pipe splice route",
            )?,
            compio_read_count,
            compio_read_bytes,
            compio_read_time_us,
            compio_read_error_count: m::new_counter(
                "compio_read_error_count",
                "Same-shard Compio file read or completion errors",
            )?,
            io_stage_metrics_enabled,
            read_stage_duration_us: if io_stage_metrics_enabled {
                Some(m::new_histogram_vec_with_buckets(
                    "worker_read_stage_duration_us",
                    "Worker read-path stage duration in microseconds",
                    &["path", "stage"],
                    WORKER_STAGE_BUCKETS_US,
                )?)
            } else {
                None
            },
            read_response_bytes_total: if io_stage_metrics_enabled {
                Some(m::new_counter_vec(
                    "worker_read_response_bytes_total",
                    "Worker read bytes materialized or handed to the response path",
                    &["path"],
                )?)
            } else {
                None
            },
            checksum_invalidated_count: m::new_counter(
                "checksum_invalidated_count",
                "Blocks removed after failing checksum verification",
            )?,
            truncated_invalidated_count: m::new_counter(
                "truncated_invalidated_count",
                "Blocks removed because their file is shorter than the committed length",
            )?,

            block_store_stripe_lock_wait_us: m::new_histogram_vec(
                "block_store_stripe_lock_wait_us",
                "Microseconds waiting for a block-store stripe lock",
                &["operation"],
            )?,
            block_dataset_write_lock_wait_us: m::new_histogram_vec(
                "block_dataset_write_lock_wait_us",
                "Microseconds waiting for the block-dataset write lock",
                &["operation"],
            )?,
            block_dataset_write_lock_hold_us: m::new_histogram_vec(
                "block_dataset_write_lock_hold_us",
                "Microseconds holding the block-dataset write lock",
                &["operation"],
            )?,
            file_layout_operation_us: m::new_histogram_vec(
                "file_layout_operation_us",
                "Microseconds spent in file-layout operations outside the dataset lock",
                &["operation"],
            )?,

            capacity: m::new_gauge("capacity", "Total storage capacity")?,
            available: m::new_gauge("available", "Total available space")?,
            fs_used: m::new_gauge("fs_used", "Space used by the file system")?,
            storage_failed: m::new_gauge("failed_disks", "Abnormal storage number")?,
            num_blocks: m::new_gauge("num_blocks", "The total number of blocks")?,
            store_total_disks: m::new_gauge("total_disks", "Total number of storage disks")?,
            num_blocks_to_delete: m::new_gauge(
                "num_blocks_to_delete",
                "Number of blocks pending deletion on the worker",
            )?,

            disk_free_ratio: m::new_gauge_vec(
                "disk_free_ratio",
                "Per-disk free-space ratio in basis points (10000 = 100%, 1000 = 10%); pre-reserved, pre-guard",
                &["dir_id", "dir_path", "storage_type"],
            )?,
            disk_full_rejected_writes: m::new_counter(
                "disk_full_rejected_writes",
                "Writes rejected because the storage layer reported insufficient capacity",
            )?,
        };

        Ok(wm)
    }

    pub(crate) fn record_tokio_read(&self, bytes: usize, used_us: u64) {
        self.tokio_read_bytes.inc_by(bytes as i64);
        self.tokio_read_time_us.inc_by(used_us as i64);
        self.tokio_read_count.inc();
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn record_compio_read(&self, bytes: usize, used_us: u64) {
        self.compio_read_bytes.inc_by(bytes as i64);
        self.compio_read_time_us.inc_by(used_us as i64);
        self.compio_read_count.inc();
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    pub(crate) fn record_compio_splice_read(&self, bytes: usize) {
        self.compio_splice_read_bytes.inc_by(bytes as i64);
        self.compio_splice_read_count.inc();
    }

    pub(crate) fn read_stage_metrics(&self, path: &'static str) -> Option<WorkerReadStageMetrics> {
        if !self.io_stage_metrics_enabled {
            return None;
        }
        let duration = self.read_stage_duration_us.as_ref()?;
        let bytes = self.read_response_bytes_total.as_ref()?;
        Some(WorkerReadStageMetrics {
            plan: duration.with_label_values(&[path, WorkerReadStage::Plan.as_str()]),
            file_read: duration.with_label_values(&[path, WorkerReadStage::FileRead.as_str()]),
            response_build: duration
                .with_label_values(&[path, WorkerReadStage::ResponseBuild.as_str()]),
            bytes: bytes.with_label_values(&[path]),
        })
    }

    /// Exact generic totals exported as scrape-time sums of Tokio and Compio
    /// source counters.
    pub fn read_count(&self) -> i64 {
        self.read_count.get()
    }

    pub fn read_bytes(&self) -> i64 {
        self.read_bytes.get()
    }

    pub fn read_time_us(&self) -> i64 {
        self.read_time_us.get()
    }

    /// Number of completed Running requests that used the same-shard Compio
    /// data path. Exposed for local qualification and E2E assertions.
    pub fn compio_read_count(&self) -> i64 {
        self.compio_read_count.get()
    }

    pub fn compio_read_session_count(&self) -> i64 {
        self.compio_read_sessions.get()
    }

    pub fn compio_sync_read_fallback_count(&self) -> i64 {
        self.compio_sync_read_fallbacks.get()
    }

    pub fn compio_splice_read_fallback_count(&self) -> i64 {
        self.compio_splice_read_fallbacks.get()
    }

    /// Number of reads whose payload was exactly staged through file->pipe.
    /// Socket delivery is tracked separately by RPC response metrics.
    pub fn compio_splice_read_count(&self) -> i64 {
        self.compio_splice_read_count.get()
    }

    /// Payload bytes exactly staged through file->pipe, before socket drain.
    pub fn compio_splice_read_bytes(&self) -> i64 {
        self.compio_splice_read_bytes.get()
    }

    pub fn compio_read_bytes(&self) -> i64 {
        self.compio_read_bytes.get()
    }

    pub fn compio_read_time_us(&self) -> i64 {
        self.compio_read_time_us.get()
    }

    pub fn compio_read_error_count(&self) -> i64 {
        self.compio_read_error_count.get()
    }

    pub fn text_output(&self) -> CommonResult<String> {
        let state = self.store.read()?;

        self.capacity.set(state.capacity());
        self.available.set(state.available());
        self.fs_used.set(state.fs_used());
        self.num_blocks.set(state.num_blocks() as i64);
        self.num_blocks_to_delete
            .set(state.num_blocks_to_delete() as i64);

        self.storage_failed.set(state.failed_storage_count() as i64);

        self.store_total_disks.set(state.storage_count() as i64);

        for d in state.dir_free_ratios() {
            let dir_id = d.dir_id.to_string();
            // Gauge is i64-only; report the ratio in basis points (ratio * 10000).
            self.disk_free_ratio
                .with_label_values(&[&dir_id, &d.dir_path, d.storage_type.as_str_name()])
                .set((d.free_ratio * 10000.0) as i64);
        }

        #[cfg(feature = "spdk")]
        if let Some(env) = curvine_storage_spdk::SpdkEnv::global_including_shutdown() {
            env.publish_metrics();
        }

        Metrics::text_output()
    }
}

impl Debug for WorkerMetrics {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "WorkerMetrics")
    }
}
