// Copyright 2026 OPPO.
// Licensed under the Apache License, Version 2.0

#![cfg(target_os = "linux")]

use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_rpc::NetworkBackend;
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::worker::Worker;
use curvine_tests::Testing;

#[test]
fn compio_splice_read_reports_oversized_buffered_fallback() -> CommonResult<()> {
    let chunk = 2 * 1024 * 1024;
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(move |conf: &mut ClusterConf| {
            conf.worker.network_backend = NetworkBackend::Compio;
            conf.worker.compio_shards = 1;
            conf.worker.compio_ring_capacity = 4096;
            conf.worker.compio_event_interval = 128;
            conf.worker.compio_async_read = true;
            conf.worker.compio_splice_read = true;
            conf.worker.compio_max_read_ops_per_shard = 256;
            conf.worker.compio_max_read_bytes_per_shard = "256MB".to_string();
            conf.client.short_circuit = false;
            conf.client.read_chunk_size = chunk;
            conf.client.read_chunk_size_str = "2MB".to_string();
            conf.client.read_chunk_num = 1;
            conf.client.read_pipeline_depth = 1;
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
        let path = Path::from_str("/compio_splice_fallback.data")?;
        let expected = (0..chunk * 2)
            .map(|index| ((index * 19 + 5) & 0xff) as u8)
            .collect::<Vec<_>>();
        let mut writer = fs.create(&path, true).await?;
        writer.write(&expected).await?;
        writer.complete().await?;

        let metrics = Worker::get_metrics()?;
        let reads_before = metrics.compio_read_count();
        let bytes_before = metrics.compio_read_bytes();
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

        assert_eq!(metrics.compio_read_count() - reads_before, 1);
        assert_eq!(metrics.compio_read_bytes() - bytes_before, chunk as i64);
        assert_eq!(
            metrics.compio_sync_read_fallback_count(),
            sync_fallbacks_before
        );
        assert_eq!(
            metrics.compio_splice_read_fallback_count() - splice_fallbacks_before,
            1
        );
        assert_eq!(metrics.compio_splice_read_count(), splice_reads_before);
        assert_eq!(metrics.compio_splice_read_bytes(), splice_bytes_before);
        assert_eq!(metrics.compio_read_error_count(), errors_before);
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    drop(cluster);
    Ok(())
}
