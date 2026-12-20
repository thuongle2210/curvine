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

use crate::server::NetworkBackend;
use curvine_core_error::CommonResult;
use curvine_metrics::{Counter, CounterVec, Gauge, GaugeVec, Histogram, HistogramVec, Metrics};
use once_cell::sync::Lazy;
use std::time::Instant;

/// Expensive per-request histograms are sampled deterministically. Exact
/// counters, errors, response bytes, io_uring and splice transfer events, and
/// gauges stay unsampled so path/capacity validation remains exact.
pub(crate) const STAGE_SAMPLE_RATE: usize = 256;

const STAGE_DURATION_BUCKETS_US: &[f64] = &[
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

static RPC_METRICS: Lazy<RpcMetrics> =
    Lazy::new(|| RpcMetrics::new().expect("RPC stage metrics must register"));

struct RpcMetrics {
    stage_duration_us: HistogramVec,
    stage_errors_total: CounterVec,
    network_write_duration_us: HistogramVec,
    response_bytes_total: CounterVec,
    requests_total: CounterVec,
    compio_dispatch_total: CounterVec,
    compio_shard_connections: GaugeVec,
    compio_read_active: GaugeVec,
    compio_read_queued: GaugeVec,
    compio_read_queued_max: GaugeVec,
    compio_read_admission_waits_total: CounterVec,
    compio_read_admission_saturation_total: CounterVec,
    compio_read_admission_wait_duration_us: HistogramVec,
    compio_io_uring_events_total: CounterVec,
    compio_read_stage_duration_us: HistogramVec,
    compio_splice_events_total: CounterVec,
}

impl RpcMetrics {
    fn new() -> CommonResult<Self> {
        Ok(Self {
            stage_duration_us: Metrics::new_histogram_vec_with_buckets(
                "rpc_stage_duration_us",
                "RPC server stage duration in microseconds; stages are bounded, non-cardinality labels",
                &["backend", "stage"],
                STAGE_DURATION_BUCKETS_US,
            )?,
            stage_errors_total: Metrics::new_counter_vec(
                "rpc_stage_errors_total",
                "RPC server stage errors by bounded backend and stage",
                &["backend", "stage"],
            )?,
            network_write_duration_us: Metrics::new_histogram_vec_with_buckets(
                "rpc_network_write_duration_us",
                "RPC response network-write duration in microseconds",
                &["backend", "mode"],
                STAGE_DURATION_BUCKETS_US,
            )?,
            response_bytes_total: Metrics::new_counter_vec(
                "rpc_response_bytes_total",
                "RPC response payload bytes by backend and actual response mode",
                &["backend", "mode"],
            )?,
            requests_total: Metrics::new_counter_vec(
                "rpc_requests_total",
                "RPC requests observed by bounded backend and outcome",
                &["backend", "outcome"],
            )?,
            compio_dispatch_total: Metrics::new_counter_vec(
                "rpc_compio_dispatch_total",
                "Compio request dispatch outcome by shard and route",
                &["shard", "route"],
            )?,
            compio_shard_connections: Metrics::new_gauge_vec(
                "compio_shard_connections",
                "Current Compio connections attached to one shard",
                &["shard"],
            )?,
            compio_read_active: Metrics::new_gauge_vec(
                "compio_shard_read_active",
                "Current same-shard read admission usage: resource=operations|bytes",
                &["shard", "resource"],
            )?,
            compio_read_queued: Metrics::new_gauge_vec(
                "compio_shard_read_queued",
                "Current reads waiting for one Compio admission resource",
                &["shard", "resource"],
            )?,
            compio_read_queued_max: Metrics::new_gauge_vec(
                "compio_shard_read_queued_max",
                "Observed maximum reads waiting for one Compio admission resource",
                &["shard", "resource"],
            )?,
            compio_read_admission_waits_total: Metrics::new_counter_vec(
                "compio_read_admission_waits_total",
                "Compio read acquisitions that had to wait for admission",
                &["shard", "resource"],
            )?,
            compio_read_admission_saturation_total: Metrics::new_counter_vec(
                "compio_read_admission_saturation_total",
                "Compio read admission attempts that observed no permits",
                &["shard", "resource"],
            )?,
            compio_read_admission_wait_duration_us: Metrics::new_histogram_vec_with_buckets(
                "compio_read_admission_wait_duration_us",
                "Compio read admission wait duration in microseconds",
                &["shard", "resource"],
                STAGE_DURATION_BUCKETS_US,
            )?,
            compio_io_uring_events_total: Metrics::new_counter_vec(
                "compio_io_uring_events_total",
                "Compio same-shard io_uring file operations by event",
                &["shard", "event"],
            )?,
            compio_read_stage_duration_us: Metrics::new_histogram_vec_with_buckets(
                "compio_read_stage_duration_us",
                "Compio same-shard read submission and completion duration in microseconds",
                &["shard", "stage"],
                STAGE_DURATION_BUCKETS_US,
            )?,
            compio_splice_events_total: Metrics::new_counter_vec(
                "compio_splice_transfer_events_total",
                "Compio splice transfer events by bounded shard, phase, and event",
                &["shard", "phase", "event"],
            )?,
        })
    }

    fn force(enabled: bool) -> Option<&'static Self> {
        enabled.then(|| &*RPC_METRICS)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RpcStage {
    Receive,
    DispatchWait,
    AdmissionWait,
    BlockingPoolWait,
    HandlerExecution,
    ResponseSerialize,
    Total,
}

impl RpcStage {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Receive => "receive",
            Self::DispatchWait => "dispatch_wait",
            Self::AdmissionWait => "admission_wait",
            Self::BlockingPoolWait => "blocking_pool_wait",
            Self::HandlerExecution => "handler_execution",
            Self::ResponseSerialize => "response_serialize",
            Self::Total => "worker_total",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RpcWriteMode {
    Memory,
    Sendfile,
    Splice,
    Empty,
}

impl RpcWriteMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Sendfile => "sendfile",
            Self::Splice => "splice",
            Self::Empty => "empty",
        }
    }
}

/// Child metrics are resolved when a server connection is created, not once
/// per request. Disabled instrumentation carries only `None` on the hot path
/// and creates neither timestamps nor metric handles.
#[derive(Clone)]
pub(crate) struct RpcConnectionMetrics {
    receive: Histogram,
    dispatch_wait: Histogram,
    admission_wait: Histogram,
    blocking_pool_wait: Histogram,
    handler_execution: Histogram,
    response_serialize: Histogram,
    total: Histogram,
    receive_error: Counter,
    dispatch_error: Counter,
    network_error: Counter,
    network_memory: Histogram,
    network_sendfile: Histogram,
    network_splice: Histogram,
    network_empty: Histogram,
    response_memory_bytes: Counter,
    response_sendfile_bytes: Counter,
    response_splice_bytes: Counter,
    response_empty_bytes: Counter,
    request_success: Counter,
    request_error: Counter,
}

impl RpcConnectionMetrics {
    pub(crate) fn new(enabled: bool, backend: NetworkBackend) -> Option<Self> {
        Self::with_backend(enabled, backend.as_str())
    }

    fn with_backend(enabled: bool, backend: &'static str) -> Option<Self> {
        let metrics = RpcMetrics::force(enabled)?;
        Some(Self {
            receive: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::Receive.as_str()]),
            dispatch_wait: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::DispatchWait.as_str()]),
            admission_wait: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::AdmissionWait.as_str()]),
            blocking_pool_wait: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::BlockingPoolWait.as_str()]),
            handler_execution: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::HandlerExecution.as_str()]),
            response_serialize: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::ResponseSerialize.as_str()]),
            total: metrics
                .stage_duration_us
                .with_label_values(&[backend, RpcStage::Total.as_str()]),
            receive_error: metrics
                .stage_errors_total
                .with_label_values(&[backend, "receive"]),
            dispatch_error: metrics
                .stage_errors_total
                .with_label_values(&[backend, "dispatch"]),
            network_error: metrics
                .stage_errors_total
                .with_label_values(&[backend, "network_write"]),
            network_memory: metrics
                .network_write_duration_us
                .with_label_values(&[backend, RpcWriteMode::Memory.as_str()]),
            network_sendfile: metrics
                .network_write_duration_us
                .with_label_values(&[backend, RpcWriteMode::Sendfile.as_str()]),
            network_splice: metrics
                .network_write_duration_us
                .with_label_values(&[backend, RpcWriteMode::Splice.as_str()]),
            network_empty: metrics
                .network_write_duration_us
                .with_label_values(&[backend, RpcWriteMode::Empty.as_str()]),
            response_memory_bytes: metrics
                .response_bytes_total
                .with_label_values(&[backend, RpcWriteMode::Memory.as_str()]),
            response_sendfile_bytes: metrics
                .response_bytes_total
                .with_label_values(&[backend, RpcWriteMode::Sendfile.as_str()]),
            response_splice_bytes: metrics
                .response_bytes_total
                .with_label_values(&[backend, RpcWriteMode::Splice.as_str()]),
            response_empty_bytes: metrics
                .response_bytes_total
                .with_label_values(&[backend, RpcWriteMode::Empty.as_str()]),
            request_success: metrics
                .requests_total
                .with_label_values(&[backend, "success"]),
            request_error: metrics
                .requests_total
                .with_label_values(&[backend, "error"]),
        })
    }

    pub(crate) fn should_sample(req_id: i64, seq_id: i32) -> bool {
        let request = (req_id as u64) ^ (seq_id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        request
            .wrapping_mul(0xbf58_476d_1ce4_e5b9)
            .is_multiple_of(STAGE_SAMPLE_RATE as u64)
    }

    pub(crate) fn sample_message(&self, message: &crate::message::Message) -> bool {
        Self::should_sample(message.req_id(), message.seq_id())
    }

    pub(crate) fn mark_sampled(&self, message: &mut crate::message::Message) -> bool {
        let sampled = self.sample_message(message);
        message.set_stage_metrics_sampled(sampled);
        sampled
    }

    pub(crate) fn timer(&self, stage: RpcStage) -> RpcMetricTimer {
        RpcMetricTimer::new(self.histogram(stage))
    }

    pub(crate) fn observe_since(&self, stage: RpcStage, start: Option<Instant>) {
        if let Some(start) = start {
            self.histogram(stage)
                .observe(start.elapsed().as_micros() as f64);
        }
    }

    pub(crate) fn timer_since(
        &self,
        stage: RpcStage,
        start: Option<Instant>,
    ) -> Option<RpcMetricTimer> {
        start.map(|start| RpcMetricTimer::from_start(self.histogram(stage), start))
    }

    pub(crate) fn network_timer(&self, mode: RpcWriteMode) -> RpcMetricTimer {
        RpcMetricTimer::new(self.network_histogram(mode))
    }

    pub(crate) fn record_response_bytes(&self, mode: RpcWriteMode, bytes: usize) {
        self.response_counter(mode).inc_by(bytes as i64);
    }

    pub(crate) fn record_request(&self, success: bool) {
        if success {
            self.request_success.inc();
        } else {
            self.request_error.inc();
        }
    }

    pub(crate) fn record_error(&self, stage: RpcStage) {
        match stage {
            RpcStage::Receive => self.receive_error.inc(),
            RpcStage::DispatchWait
            | RpcStage::AdmissionWait
            | RpcStage::BlockingPoolWait
            | RpcStage::HandlerExecution
            | RpcStage::ResponseSerialize
            | RpcStage::Total => self.dispatch_error.inc(),
        }
    }

    pub(crate) fn record_network_error(&self) {
        self.network_error.inc();
    }

    fn histogram(&self, stage: RpcStage) -> Histogram {
        match stage {
            RpcStage::Receive => self.receive.clone(),
            RpcStage::DispatchWait => self.dispatch_wait.clone(),
            RpcStage::AdmissionWait => self.admission_wait.clone(),
            RpcStage::BlockingPoolWait => self.blocking_pool_wait.clone(),
            RpcStage::HandlerExecution => self.handler_execution.clone(),
            RpcStage::ResponseSerialize => self.response_serialize.clone(),
            RpcStage::Total => self.total.clone(),
        }
    }

    fn network_histogram(&self, mode: RpcWriteMode) -> Histogram {
        match mode {
            RpcWriteMode::Memory => self.network_memory.clone(),
            RpcWriteMode::Sendfile => self.network_sendfile.clone(),
            RpcWriteMode::Splice => self.network_splice.clone(),
            RpcWriteMode::Empty => self.network_empty.clone(),
        }
    }

    fn response_counter(&self, mode: RpcWriteMode) -> &Counter {
        match mode {
            RpcWriteMode::Memory => &self.response_memory_bytes,
            RpcWriteMode::Sendfile => &self.response_sendfile_bytes,
            RpcWriteMode::Splice => &self.response_splice_bytes,
            RpcWriteMode::Empty => &self.response_empty_bytes,
        }
    }
}

#[derive(Clone)]
pub(crate) struct CompioShardMetrics {
    shard: String,
    connections: Gauge,
    active_operations: Gauge,
    active_bytes: Gauge,
    queued_operations: Gauge,
    queued_bytes: Gauge,
    queued_operations_max: Gauge,
    queued_bytes_max: Gauge,
    operation_waits: Counter,
    byte_waits: Counter,
    operation_saturation: Counter,
    byte_saturation: Counter,
    operation_wait_duration: Histogram,
    byte_wait_duration: Histogram,
    io_submit: Counter,
    io_complete: Counter,
    io_error: Counter,
    read_submit: Histogram,
    read_complete: Histogram,
    dispatch_handled: Counter,
    dispatch_fallback: Counter,
    dispatch_abort: Counter,
    splice_events: CounterVec,
}

impl CompioShardMetrics {
    pub(crate) fn new(enabled: bool, shard: usize) -> Option<Self> {
        let metrics = RpcMetrics::force(enabled)?;
        let shard = shard.to_string();
        Some(Self {
            shard: shard.clone(),
            connections: metrics
                .compio_shard_connections
                .with_label_values(&[&shard]),
            active_operations: metrics
                .compio_read_active
                .with_label_values(&[&shard, "operations"]),
            active_bytes: metrics
                .compio_read_active
                .with_label_values(&[&shard, "bytes"]),
            queued_operations: metrics
                .compio_read_queued
                .with_label_values(&[&shard, "operations"]),
            queued_bytes: metrics
                .compio_read_queued
                .with_label_values(&[&shard, "bytes"]),
            queued_operations_max: metrics
                .compio_read_queued_max
                .with_label_values(&[&shard, "operations"]),
            queued_bytes_max: metrics
                .compio_read_queued_max
                .with_label_values(&[&shard, "bytes"]),
            operation_waits: metrics
                .compio_read_admission_waits_total
                .with_label_values(&[&shard, "operations"]),
            byte_waits: metrics
                .compio_read_admission_waits_total
                .with_label_values(&[&shard, "bytes"]),
            operation_saturation: metrics
                .compio_read_admission_saturation_total
                .with_label_values(&[&shard, "operations"]),
            byte_saturation: metrics
                .compio_read_admission_saturation_total
                .with_label_values(&[&shard, "bytes"]),
            operation_wait_duration: metrics
                .compio_read_admission_wait_duration_us
                .with_label_values(&[&shard, "operations"]),
            byte_wait_duration: metrics
                .compio_read_admission_wait_duration_us
                .with_label_values(&[&shard, "bytes"]),
            io_submit: metrics
                .compio_io_uring_events_total
                .with_label_values(&[&shard, "submit"]),
            io_complete: metrics
                .compio_io_uring_events_total
                .with_label_values(&[&shard, "complete"]),
            io_error: metrics
                .compio_io_uring_events_total
                .with_label_values(&[&shard, "error"]),
            read_submit: metrics
                .compio_read_stage_duration_us
                .with_label_values(&[&shard, "submission"]),
            read_complete: metrics
                .compio_read_stage_duration_us
                .with_label_values(&[&shard, "completion"]),
            dispatch_handled: metrics
                .compio_dispatch_total
                .with_label_values(&[&shard, "handled"]),
            dispatch_fallback: metrics
                .compio_dispatch_total
                .with_label_values(&[&shard, "fallback"]),
            dispatch_abort: metrics
                .compio_dispatch_total
                .with_label_values(&[&shard, "abort"]),
            splice_events: metrics.compio_splice_events_total.clone(),
        })
    }

    pub(crate) fn connection_guard(&self) -> GaugeGuard {
        GaugeGuard::new(self.connections.clone(), 1)
    }

    pub(crate) fn active_guard(&self, resource: CompioReadResource, amount: usize) -> GaugeGuard {
        let gauge = match resource {
            CompioReadResource::Operations => self.active_operations.clone(),
            CompioReadResource::Bytes => self.active_bytes.clone(),
        };
        GaugeGuard::new(gauge, amount as i64)
    }

    pub(crate) fn admission_wait(&self, resource: CompioReadResource) -> AdmissionWait {
        let (queued, queued_max, waits, saturation, duration) = match resource {
            CompioReadResource::Operations => (
                &self.queued_operations,
                &self.queued_operations_max,
                &self.operation_waits,
                &self.operation_saturation,
                &self.operation_wait_duration,
            ),
            CompioReadResource::Bytes => (
                &self.queued_bytes,
                &self.queued_bytes_max,
                &self.byte_waits,
                &self.byte_saturation,
                &self.byte_wait_duration,
            ),
        };
        waits.inc();
        saturation.inc();
        queued.inc();
        if queued.get() > queued_max.get() {
            queued_max.set(queued.get());
        }
        AdmissionWait {
            start: Instant::now(),
            queued: queued.clone(),
            duration: duration.clone(),
        }
    }

    pub(crate) fn record_io_submit(&self) {
        self.io_submit.inc();
    }

    pub(crate) fn record_io_complete(&self) {
        self.io_complete.inc();
    }

    pub(crate) fn io_completion_timer(&self) -> RpcMetricTimer {
        RpcMetricTimer::new(self.read_complete.clone())
    }

    pub(crate) fn io_submission_timer(&self) -> RpcMetricTimer {
        RpcMetricTimer::new(self.read_submit.clone())
    }

    pub(crate) fn record_io_error(&self) {
        self.io_error.inc();
    }

    pub(crate) fn record_dispatch(&self, route: CompioDispatchRoute) {
        match route {
            CompioDispatchRoute::Handled => self.dispatch_handled.inc(),
            CompioDispatchRoute::Fallback => self.dispatch_fallback.inc(),
            CompioDispatchRoute::Abort => self.dispatch_abort.inc(),
        }
    }

    pub(crate) fn record_splice_event(&self, phase: &'static str, event: &'static str) {
        self.splice_events
            .with_label_values(&[self.shard.as_str(), phase, event])
            .inc();
    }

    #[cfg(test)]
    pub(crate) fn splice_event_count(&self, phase: &'static str, event: &'static str) -> i64 {
        self.splice_events
            .with_label_values(&[self.shard.as_str(), phase, event])
            .get()
    }
}

#[derive(Clone, Copy)]
pub(crate) enum CompioReadResource {
    Operations,
    Bytes,
}

#[derive(Clone, Copy)]
pub(crate) enum CompioDispatchRoute {
    Handled,
    Fallback,
    Abort,
}

pub(crate) struct GaugeGuard {
    gauge: Gauge,
    amount: i64,
}

impl GaugeGuard {
    fn new(gauge: Gauge, amount: i64) -> Self {
        gauge.add(amount);
        Self { gauge, amount }
    }
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.gauge.sub(self.amount);
    }
}

pub(crate) struct AdmissionWait {
    start: Instant,
    queued: Gauge,
    duration: Histogram,
}

impl Drop for AdmissionWait {
    fn drop(&mut self) {
        self.queued.dec();
        self.duration
            .observe(self.start.elapsed().as_micros() as f64);
    }
}

pub(crate) struct RpcMetricTimer {
    start: Instant,
    histogram: Histogram,
}

impl RpcMetricTimer {
    pub(crate) fn new(histogram: Histogram) -> Self {
        Self::from_start(histogram, Instant::now())
    }

    fn from_start(histogram: Histogram, start: Instant) -> Self {
        Self { start, histogram }
    }
}

impl Drop for RpcMetricTimer {
    fn drop(&mut self) {
        self.histogram
            .observe(self.start.elapsed().as_micros() as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CompioReadResource, CompioShardMetrics, RpcConnectionMetrics, RpcStage, STAGE_SAMPLE_RATE,
    };
    use crate::server::NetworkBackend;

    #[test]
    fn disabled_metrics_create_no_hot_path_context() {
        assert!(RpcConnectionMetrics::new(false, NetworkBackend::Tokio).is_none());
        assert!(CompioShardMetrics::new(false, 0).is_none());
    }

    #[test]
    fn sampling_is_deterministic_and_one_in_rate() {
        assert!(
            RpcConnectionMetrics::should_sample(1, 2) == RpcConnectionMetrics::should_sample(1, 2)
        );
        let sampled = (0..1024)
            .filter(|seq| RpcConnectionMetrics::should_sample(17, *seq))
            .count();
        assert_eq!(sampled, 1024 / STAGE_SAMPLE_RATE);
    }

    #[test]
    fn enabled_timer_records_exactly_once() {
        let metrics = RpcConnectionMetrics::with_backend(true, "unit-test").unwrap();
        let before = metrics.receive.get_sample_count();
        drop(metrics.timer(RpcStage::Receive));
        assert_eq!(metrics.receive.get_sample_count(), before + 1);
    }

    #[test]
    fn compio_pressure_guards_balance_and_waits_are_recorded() {
        let metrics = CompioShardMetrics::new(true, 987).unwrap();
        let operations_before = metrics.active_operations.get();
        let queued_before = metrics.queued_operations.get();
        let waits_before = metrics.operation_waits.get();
        let splice_before = metrics.splice_event_count("socket_splice", "operation");
        {
            let _active = metrics.active_guard(CompioReadResource::Operations, 1);
            assert_eq!(metrics.active_operations.get(), operations_before + 1);
            {
                let _wait = metrics.admission_wait(CompioReadResource::Operations);
                assert_eq!(metrics.queued_operations.get(), queued_before + 1);
            }
            assert_eq!(metrics.queued_operations.get(), queued_before);
        }
        assert_eq!(metrics.active_operations.get(), operations_before);
        assert_eq!(metrics.operation_waits.get(), waits_before + 1);
        metrics.record_splice_event("socket_splice", "operation");
        assert_eq!(
            metrics.splice_event_count("socket_splice", "operation"),
            splice_before + 1
        );
    }
}
