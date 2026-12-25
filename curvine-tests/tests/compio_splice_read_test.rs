// Copyright 2026 OPPO.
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

use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_rpc::NetworkBackend;
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::worker::Worker;
use curvine_tests::Testing;

const READ_LEN: usize = 16 * 1024;
const READS_PER_JOB: usize = 2;
const JOBS: usize = 16;

#[test]
fn compio_splice_read_preserves_exact_bytes_counts_and_path() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf: &mut ClusterConf| {
            conf.worker.network_backend = NetworkBackend::Compio;
            conf.worker.compio_shards = 1;
            conf.worker.compio_ring_capacity = 4096;
            conf.worker.compio_command_capacity = 64;
            conf.worker.compio_event_interval = 128;
            conf.worker.compio_max_connections_per_shard = 32;
            conf.worker.compio_async_read = true;
            conf.worker.compio_splice_read = true;
            conf.worker.compio_linked_splice_read = true;
            conf.worker.compio_max_read_ops_per_shard = 256;
            conf.worker.compio_max_read_bytes_per_shard = "256MB".to_string();
            conf.worker.enable_send_file = true;
            conf.client.short_circuit = false;
            conf.client.read_chunk_size = READ_LEN;
            conf.client.read_chunk_size_str = "16KB".to_string();
            conf.client.read_chunk_num = 1;
            conf.client.read_pipeline_depth = 1;
            conf.client.read_parallel = 1;
            conf.client.enable_read_ahead = false;
            conf.client.read_ahead_len = 0;
            conf.client.read_ahead_len_str = "0".to_string();
            conf.client.enable_smart_prefetch = false;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let rt = cluster.clone_client_rt();
    rt.block_on(async {
        let fs = testing.get_fs(Some(rt.clone()), Some(testing.get_active_cluster_conf()?))?;
        let path = Path::from_str("/compio_splice_read.data")?;
        let expected = (0..4 * 1024 * 1024)
            .map(|index| ((index * 31 + 7) & 0xff) as u8)
            .collect::<Vec<_>>();
        let mut writer = fs.create(&path, true).await?;
        writer.write(&expected).await?;
        writer.complete().await?;

        let metrics = Worker::get_metrics()?;
        let reads_before = metrics.read_count();
        let bytes_before = metrics.read_bytes();
        let compio_reads_before = metrics.compio_read_count();
        let compio_bytes_before = metrics.compio_read_bytes();
        let sync_fallbacks_before = metrics.compio_sync_read_fallback_count();
        let splice_fallbacks_before = metrics.compio_splice_read_fallback_count();
        let splice_reads_before = metrics.compio_splice_read_count();
        let splice_bytes_before = metrics.compio_splice_read_bytes();
        let errors_before = metrics.compio_read_error_count();

        let results = futures::future::join_all((0..JOBS).map(|job| {
            let fs = &fs;
            let path = &path;
            let expected = &expected;
            async move {
                let first_chunks = expected.len() / READ_LEN - READS_PER_JOB + 1;
                let offset = ((job * 97 + 13) % first_chunks) * READ_LEN;
                let mut reader = fs.open(path).await?;
                reader.seek(offset as i64).await?;
                let consecutive = READS_PER_JOB * READ_LEN;
                let mut actual = vec![0u8; consecutive];
                assert_eq!(reader.read_full(&mut actual).await?, consecutive);
                assert_eq!(actual, expected[offset..offset + consecutive]);
                reader.complete().await?;
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            }
        }))
        .await;
        for result in results {
            result?;
        }

        let expected_reads = (JOBS * READS_PER_JOB) as i64;
        let expected_bytes = (JOBS * READS_PER_JOB * READ_LEN) as i64;
        assert_eq!(metrics.read_count() - reads_before, expected_reads);
        assert_eq!(metrics.read_bytes() - bytes_before, expected_bytes);
        assert_eq!(
            metrics.compio_read_count() - compio_reads_before,
            expected_reads
        );
        assert_eq!(
            metrics.compio_read_bytes() - compio_bytes_before,
            expected_bytes
        );
        assert_eq!(
            metrics.compio_sync_read_fallback_count(),
            sync_fallbacks_before
        );
        assert_eq!(
            metrics.compio_splice_read_fallback_count(),
            splice_fallbacks_before
        );
        assert_eq!(
            metrics.compio_splice_read_count() - splice_reads_before,
            expected_reads
        );
        assert_eq!(
            metrics.compio_splice_read_bytes() - splice_bytes_before,
            expected_bytes
        );
        assert_eq!(metrics.compio_read_error_count(), errors_before);
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    drop(cluster);
    Ok(())
}

#[test]
fn compio_splice_read_grows_pipe_for_256k_frame() -> CommonResult<()> {
    let chunk = 256 * 1024;
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(move |conf: &mut ClusterConf| {
            conf.worker.network_backend = NetworkBackend::Compio;
            conf.worker.compio_shards = 1;
            conf.worker.compio_ring_capacity = 4096;
            conf.worker.compio_command_capacity = 64;
            conf.worker.compio_event_interval = 128;
            conf.worker.compio_max_connections_per_shard = 32;
            conf.worker.compio_async_read = true;
            conf.worker.compio_splice_read = true;
            conf.worker.compio_max_read_ops_per_shard = 256;
            conf.worker.compio_max_read_bytes_per_shard = "256MB".to_string();
            conf.worker.enable_send_file = true;
            conf.client.short_circuit = false;
            conf.client.read_chunk_size = chunk;
            conf.client.read_chunk_size_str = "256KB".to_string();
            conf.client.read_chunk_num = 1;
            conf.client.read_pipeline_depth = 1;
            conf.client.read_parallel = 1;
            conf.client.enable_read_ahead = false;
            conf.client.read_ahead_len = 0;
            conf.client.read_ahead_len_str = "0".to_string();
            conf.client.enable_smart_prefetch = false;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let rt = cluster.clone_client_rt();
    rt.block_on(async {
        let fs = testing.get_fs(Some(rt.clone()), Some(testing.get_active_cluster_conf()?))?;
        let path = Path::from_str("/compio_splice_read_256k.data")?;
        let expected = (0..chunk * 2)
            .map(|index| ((index * 29 + 3) & 0xff) as u8)
            .collect::<Vec<_>>();
        let mut writer = fs.create(&path, true).await?;
        writer.write(&expected).await?;
        writer.complete().await?;

        let metrics = Worker::get_metrics()?;
        let reads_before = metrics.read_count();
        let bytes_before = metrics.read_bytes();
        let compio_reads_before = metrics.compio_read_count();
        let compio_bytes_before = metrics.compio_read_bytes();
        let sync_fallbacks_before = metrics.compio_sync_read_fallback_count();
        let splice_fallbacks_before = metrics.compio_splice_read_fallback_count();
        let splice_reads_before = metrics.compio_splice_read_count();
        let splice_bytes_before = metrics.compio_splice_read_bytes();
        let errors_before = metrics.compio_read_error_count();

        let mut reader = fs.open(&path).await?;
        let mut actual = vec![0u8; chunk];
        assert_eq!(reader.read_full(&mut actual).await?, chunk);
        assert_eq!(actual, expected[..chunk]);
        reader.complete().await?;

        assert_eq!(metrics.read_count() - reads_before, 1);
        assert_eq!(metrics.read_bytes() - bytes_before, chunk as i64);
        assert_eq!(metrics.compio_read_count() - compio_reads_before, 1);
        assert_eq!(
            metrics.compio_read_bytes() - compio_bytes_before,
            chunk as i64
        );
        assert_eq!(
            metrics.compio_sync_read_fallback_count(),
            sync_fallbacks_before
        );
        assert_eq!(
            metrics.compio_splice_read_fallback_count(),
            splice_fallbacks_before
        );
        assert_eq!(metrics.compio_splice_read_count() - splice_reads_before, 1);
        assert_eq!(
            metrics.compio_splice_read_bytes() - splice_bytes_before,
            chunk as i64
        );
        assert_eq!(metrics.compio_read_error_count(), errors_before);
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    drop(cluster);
    Ok(())
}
