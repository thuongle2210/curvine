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
use curvine_net::net::{InetAddr, NetUtils};
use curvine_runtime::runtime::Runtime;
use curvine_sys::pipe::PipePool;
use std::sync::Arc;
use std::thread;

#[derive(Debug, Clone)]
pub struct ServerConf {
    pub name: String,

    pub io_threads: usize,
    pub worker_threads: usize,

    /// Optional network implementation. Tokio remains the production default.
    pub network_backend: NetworkBackend,
    /// Explicit Compio owner CPUs. When empty, `compio_shards` CPUs are selected
    /// from the process affinity mask.
    pub compio_cpus: Vec<usize>,
    /// Number of Compio shards when `compio_cpus` is empty.
    pub compio_shards: usize,
    pub compio_command_capacity: usize,
    pub compio_ring_capacity: u32,
    pub compio_event_interval: usize,
    pub compio_max_connections_per_shard: usize,
    pub compio_max_frame_size: usize,
    /// Use the Compio network shard's io_uring ring for eligible local reads.
    pub compio_async_read: bool,
    /// Use the Compio shard's Linux splice path for eligible same-shard reads.
    /// Disabled by default and independent of the legacy `enable_splice` path.
    pub compio_splice_read: bool,
    /// Submit the file-to-pipe and pipe-to-socket splice operations as one
    /// io_uring linked pair. Disabled by default and requires splice reads.
    pub compio_linked_splice_read: bool,
    /// In-flight file reads admitted by one shard.
    pub compio_max_read_ops_per_shard: usize,
    /// Read plus undrained response memory admitted by one shard.
    pub compio_max_read_bytes_per_shard: usize,

    pub hostname: String,
    pub port: u16,
    pub buffer_size: usize,

    pub timeout_ms: u64,
    pub keepalive: bool,

    pub close_idle: bool,

    pub enable_read_ahead: bool,
    pub read_ahead_len: u64,

    pub enable_splice: bool,
    // Pipe size
    pub pipe_buf_size: usize,
    // Initial number of pipeline resource pools
    pub pipe_pool_init_cap: usize,
    // Maximum number of pipeline resource pools
    pub pipe_pool_max_cap: usize,
    // In the pipeline resource pool, the pipeline idle recycling time.
    pub pipe_pool_idle_time: usize,

    pub enable_send_file: bool,
    /// Enable diagnostic RPC/read-stage timing and Compio shard pressure metrics.
    ///
    /// Disabled by default because these measurements perform per-request work
    /// on the data-plane hot path, including shared Compio-shard atomic updates.
    pub io_stage_metrics_enabled: bool,
}

impl ServerConf {
    pub fn with_hostname(hostname: impl Into<String>, port: u16) -> Self {
        let cpus = thread::available_parallelism().unwrap().get();
        ServerConf {
            name: "rpc-server".to_string(),
            io_threads: 32,
            worker_threads: cpus * 2,
            network_backend: NetworkBackend::Tokio,
            compio_cpus: Vec::new(),
            compio_shards: 1,
            compio_command_capacity: 1024,
            compio_ring_capacity: 4096,
            compio_event_interval: 128,
            compio_max_connections_per_shard: 1024,
            compio_max_frame_size: crate::message::MAX_FRAME_SIZE as usize,
            compio_async_read: false,
            compio_splice_read: false,
            compio_linked_splice_read: false,
            compio_max_read_ops_per_shard: 256,
            compio_max_read_bytes_per_shard: 256 * 1024 * 1024,
            hostname: hostname.into(),
            port,
            buffer_size: 128 * 1024,
            timeout_ms: 120_000,
            keepalive: true,
            close_idle: true,

            enable_read_ahead: true,
            read_ahead_len: 4 * 1024 * 1024,

            enable_splice: false,
            pipe_buf_size: 64 * 1024,
            pipe_pool_init_cap: 0,
            pipe_pool_max_cap: 2000,
            pipe_pool_idle_time: 0,

            enable_send_file: true,
            io_stage_metrics_enabled: false,
        }
    }

    pub fn with_port(port: u16) -> Self {
        let hostname = NetUtils::get_hostname().unwrap_or("0.0.0.0".to_string());
        ServerConf::with_hostname(hostname, port)
    }

    pub fn create_runtime(&self) -> Runtime {
        Runtime::new(&self.name, self.io_threads, self.worker_threads)
    }

    pub fn validate(&self) -> curvine_io::IOResult<()> {
        self.network_backend.validate()?;
        if self.compio_async_read && self.network_backend != NetworkBackend::Compio {
            return err_box!("Compio asynchronous read requires the Compio network backend");
        }
        if self.compio_splice_read && self.network_backend != NetworkBackend::Compio {
            return err_box!("Compio splice read requires the Compio network backend");
        }
        if self.compio_splice_read && !self.compio_async_read {
            return err_box!("Compio splice read requires asynchronous Compio reads");
        }
        if self.compio_linked_splice_read && !self.compio_splice_read {
            return err_box!("Compio linked splice read requires Compio splice reads");
        }
        if self.network_backend == NetworkBackend::Compio {
            if self.timeout_ms == 0 {
                return err_box!("Compio RPC timeout_ms must be greater than zero");
            }
            let shard_count = if self.compio_cpus.is_empty() {
                self.compio_shards
            } else {
                self.compio_cpus.len()
            };
            if shard_count == 0 {
                return err_box!("Compio shard count must be greater than zero");
            }
            if self.compio_command_capacity == 0
                || self.compio_ring_capacity == 0
                || self.compio_event_interval == 0
                || self.compio_max_connections_per_shard == 0
            {
                return err_box!(
                    "Compio command, ring, event, and connection limits must be greater than zero"
                );
            }
            if self.compio_max_frame_size < crate::message::PROTOCOL_USIZE
                || self.compio_max_frame_size > crate::message::MAX_FRAME_SIZE as usize
            {
                return err_box!(
                    "Compio maximum frame size must be between {} and {}",
                    crate::message::PROTOCOL_USIZE,
                    crate::message::MAX_FRAME_SIZE
                );
            }
            if self.compio_async_read {
                const MIN_READ_BYTE_LIMIT: usize = 16 * 1024 * 1024;
                let ring_file_reserve = (self.compio_ring_capacity as usize).max(2) / 2;
                if self.compio_max_read_ops_per_shard == 0
                    || self.compio_max_read_ops_per_shard > ring_file_reserve
                {
                    return err_box!(
                        "Compio asynchronous read operation limit must be between 1 and {} (half the ring capacity)",
                        ring_file_reserve
                    );
                }
                if self.compio_max_read_ops_per_shard > tokio::sync::Semaphore::MAX_PERMITS
                    || self.compio_max_read_bytes_per_shard > tokio::sync::Semaphore::MAX_PERMITS
                {
                    return err_box!(
                        "Compio asynchronous read limits exceed Tokio semaphore capacity"
                    );
                }
                if self.compio_max_read_bytes_per_shard < MIN_READ_BYTE_LIMIT {
                    return err_box!(
                        "Compio asynchronous read byte limit must be at least {} bytes",
                        MIN_READ_BYTE_LIMIT
                    );
                }
            }
        }
        Ok(())
    }

    pub fn bind_addr(&self) -> InetAddr {
        InetAddr::new(&self.hostname, self.port)
    }

    pub fn create_pipe_pool(&self) -> Option<Arc<PipePool>> {
        if self.enable_splice {
            let pool = PipePool::new(
                self.pipe_pool_init_cap,
                self.pipe_pool_max_cap,
                self.pipe_buf_size,
            );
            Some(Arc::new(pool))
        } else {
            None
        }
    }
}

impl Default for ServerConf {
    fn default() -> Self {
        let hostname = NetUtils::local_hostname();
        let port = NetUtils::get_available_port();
        Self::with_hostname(hostname, port)
    }
}

#[cfg(all(test, feature = "compio-net", target_os = "linux"))]
mod tests {
    use super::ServerConf;
    use crate::NetworkBackend;

    #[test]
    fn splice_read_is_opt_in_and_requires_compio_async_read() {
        let mut conf = ServerConf::with_port(0);
        assert!(!conf.compio_splice_read);
        assert!(!conf.compio_linked_splice_read);
        conf.compio_linked_splice_read = true;
        assert!(conf
            .validate()
            .unwrap_err()
            .to_string()
            .contains("requires Compio splice reads"));
        conf.compio_linked_splice_read = false;
        conf.compio_splice_read = true;
        assert!(conf
            .validate()
            .unwrap_err()
            .to_string()
            .contains("Compio network backend"));

        conf.network_backend = NetworkBackend::Compio;
        assert!(conf
            .validate()
            .unwrap_err()
            .to_string()
            .contains("asynchronous Compio reads"));

        conf.compio_async_read = true;
        assert!(conf.validate().is_ok());
    }

    #[test]
    fn asynchronous_read_reserves_ring_capacity_and_backend() {
        let mut conf = ServerConf::with_port(0);
        conf.network_backend = NetworkBackend::Compio;
        conf.compio_async_read = true;
        conf.compio_ring_capacity = 16;
        conf.compio_max_read_ops_per_shard = 8;
        assert!(conf.validate().is_ok());

        conf.compio_max_read_ops_per_shard = 9;
        assert!(conf.validate().unwrap_err().to_string().contains("half"));

        conf.compio_async_read = true;
        conf.network_backend = NetworkBackend::Tokio;
        assert!(conf
            .validate()
            .unwrap_err()
            .to_string()
            .contains("Compio network backend"));
    }
}
