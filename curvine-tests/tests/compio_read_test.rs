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

#![cfg(target_os = "linux")]

use bytes::BytesMut;
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_rpc::NetworkBackend;
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;

#[test]
fn tokio_client_reads_through_compio_worker_with_sync_local_file_io() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf: &mut ClusterConf| {
            conf.worker.network_backend = NetworkBackend::Compio;
            conf.worker.compio_shards = 1;
            conf.worker.compio_ring_capacity = 64;
            conf.worker.compio_command_capacity = 16;
            conf.worker.compio_event_interval = 32;
            conf.worker.compio_max_connections_per_shard = 32;
            // The Compio response frame only owns memory buffers. Keep this on
            // so the test also verifies that WorkerService disables sendfile
            // for this backend without changing the operator's preference.
            conf.worker.enable_send_file = true;
            conf.client.short_circuit = false;
            conf.client.read_chunk_size = 64 * 1024;
            conf.client.read_chunk_num = 4;
            conf.client.read_pipeline_depth = 4;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let rt = cluster.clone_client_rt();
    rt.block_on(async {
        let fs = testing.get_fs(Some(rt.clone()), Some(testing.get_active_cluster_conf()?))?;
        let path = Path::from_str("/compio_sync_local_read.data")?;
        let expected = (0..(1024 * 1024 + 17))
            .map(|index| ((index * 31 + 7) & 0xff) as u8)
            .collect::<Vec<_>>();

        let mut writer = fs.create(&path, true).await?;
        writer.write(&expected).await?;
        writer.complete().await?;

        let mut reader = fs.open(&path).await?;
        let mut actual = Vec::with_capacity(expected.len());
        let mut buffer = BytesMut::zeroed(48 * 1024);
        loop {
            let read = reader.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            actual.extend_from_slice(&buffer[..read]);
        }
        reader.complete().await?;
        assert_eq!(actual, expected);
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    drop(cluster);
    Ok(())
}
