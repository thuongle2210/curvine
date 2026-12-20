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
use curvine_model::FileAllocOpts;
use curvine_rpc::NetworkBackend;
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::worker::Worker;
use curvine_tests::Testing;

fn exported_counter(text: &str, name: &str) -> i64 {
    text.lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            if fields.next() == Some(name) {
                fields.next().and_then(|value| value.parse::<f64>().ok())
            } else {
                None
            }
        })
        .unwrap_or_else(|| panic!("metric {name} was not exported")) as i64
}

#[test]
fn tokio_client_reads_through_compio_worker_with_same_shard_local_file_io() -> CommonResult<()> {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf: &mut ClusterConf| {
            conf.worker.network_backend = NetworkBackend::Compio;
            conf.worker.compio_shards = 1;
            conf.worker.compio_ring_capacity = 64;
            conf.worker.compio_command_capacity = 16;
            conf.worker.compio_event_interval = 32;
            conf.worker.compio_max_connections_per_shard = 32;
            conf.worker.compio_async_read = true;
            conf.worker.compio_max_read_ops_per_shard = 8;
            conf.worker.compio_max_read_bytes_per_shard = "64MB".to_string();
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

        let (first_concurrent, second_concurrent) = futures::join!(
            async {
                let mut reader = fs.open(&path).await?;
                reader.seek(123_451).await?;
                let mut bytes = vec![0; 8193];
                reader.read_full(&mut bytes).await?;
                assert_eq!(bytes, expected[123_451..131_644]);
                reader.complete().await?;
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            },
            async {
                let mut reader = fs.open(&path).await?;
                reader.seek(655_337).await?;
                let mut bytes = vec![0; 9991];
                reader.read_full(&mut bytes).await?;
                assert_eq!(bytes, expected[655_337..665_328]);
                reader.complete().await?;
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            }
        );
        first_concurrent?;
        second_concurrent?;

        let metrics = Worker::get_metrics()?;
        let reads_before = metrics.read_count();
        let read_bytes_before = metrics.read_bytes();
        let read_time_before = metrics.read_time_us();
        let compio_reads_before = metrics.compio_read_count();
        let compio_bytes_before = metrics.compio_read_bytes();
        let compio_time_before = metrics.compio_read_time_us();
        let compio_sessions_before = metrics.compio_read_session_count();
        let compio_fallbacks_before = metrics.compio_sync_read_fallback_count();
        let splice_reads_before = metrics.compio_splice_read_count();
        let splice_bytes_before = metrics.compio_splice_read_bytes();

        let mut reader = fs.open(&path).await?;
        // Exercise explicit offsets and backward seeks through the same session.
        for (offset, len) in [(700_003, 3211), (17, 4093), (511_711, 9000)] {
            reader.seek(offset as i64).await?;
            let mut random = vec![0u8; len];
            assert_eq!(reader.read_full(&mut random).await?, len);
            assert_eq!(random, expected[offset..offset + len]);
        }
        reader.seek(0).await?;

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
        assert!(
            metrics.compio_read_session_count() > compio_sessions_before,
            "test did not establish an eligible Compio read session"
        );
        assert!(
            metrics.compio_read_count() > compio_reads_before,
            "test completed without the same-shard READ path"
        );
        assert_eq!(
            metrics.compio_sync_read_fallback_count(),
            compio_fallbacks_before,
            "eligible local-file session unexpectedly used the synchronous fallback"
        );
        assert_eq!(metrics.compio_splice_read_count(), splice_reads_before);
        assert_eq!(metrics.compio_splice_read_bytes(), splice_bytes_before);
        assert_eq!(
            metrics.read_count() - reads_before,
            metrics.compio_read_count() - compio_reads_before,
            "generic Compio read count was not derived exactly once"
        );
        assert_eq!(
            metrics.read_bytes() - read_bytes_before,
            metrics.compio_read_bytes() - compio_bytes_before,
            "generic Compio read bytes were not derived exactly once"
        );
        assert_eq!(
            metrics.read_time_us() - read_time_before,
            metrics.compio_read_time_us() - compio_time_before,
            "generic Compio read time was not derived exactly once"
        );
        let first_scrape = metrics.text_output()?;
        let repeated_scrape = metrics.text_output()?;
        for name in ["read_count", "read_bytes", "read_time_us"] {
            assert_eq!(
                exported_counter(&first_scrape, name),
                exported_counter(&repeated_scrape, name),
                "repeated scrape mutated {name}"
            );
        }
        assert_eq!(
            exported_counter(&first_scrape, "read_count"),
            metrics.read_count()
        );
        assert_eq!(
            exported_counter(&first_scrape, "read_bytes"),
            metrics.read_bytes()
        );
        assert_eq!(
            exported_counter(&first_scrape, "read_time_us"),
            metrics.read_time_us()
        );

        // Extend only the logical file length. The physical Worker bytes do not
        // cover the tail, so this must use the established sparse-tail fallback.
        let async_reads_before_sparse = metrics.compio_read_count();
        let reads_before_sparse = metrics.read_count();
        let read_bytes_before_sparse = metrics.read_bytes();
        let fallbacks_before_sparse = metrics.compio_sync_read_fallback_count();
        let sparse_len = expected.len() + 12_345;
        fs.resize(&path, FileAllocOpts::with_truncate(sparse_len as i64))
            .await?;
        let mut sparse_reader = fs.open(&path).await?;
        sparse_reader.seek(expected.len() as i64).await?;
        let mut sparse = vec![0xff; sparse_len - expected.len()];
        assert_eq!(sparse_reader.read_full(&mut sparse).await?, sparse.len());
        assert!(sparse.iter().all(|byte| *byte == 0));
        sparse_reader.complete().await?;
        assert!(
            metrics.compio_sync_read_fallback_count() > fallbacks_before_sparse,
            "sparse session was not classified as synchronous fallback"
        );
        assert_eq!(
            metrics.compio_read_count(),
            async_reads_before_sparse,
            "sparse fallback submitted a same-shard READ"
        );
        assert!(
            metrics.read_count() > reads_before_sparse,
            "Tokio fallback did not update the generic read source"
        );
        assert_eq!(
            metrics.read_bytes() - read_bytes_before_sparse,
            sparse.len() as i64,
            "Tokio fallback bytes were not represented by the generic total"
        );
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    drop(cluster);
    Ok(())
}
