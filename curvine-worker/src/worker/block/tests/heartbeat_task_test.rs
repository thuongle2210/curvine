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

use super::{BlockStore, HeartbeatTask};
use crate::worker::storage::{Dataset, QuarantineReleaseProof};
use bytes::BytesMut;
use curvine_config::{ClusterConf, WorkerConf};
use curvine_core_error::CommonResult;
use curvine_io::DataSlice;
use curvine_model::{
    BlockReportInfo, BlockReportStatus, DeleteBlockCmd, ExtendedBlock, FileType, StorageType,
    WorkerCommand,
};
use curvine_runtime::runtime::GroupExecutor;
use dashmap::{DashMap, DashSet};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

fn create_store() -> CommonResult<BlockStore> {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            dir_reserved: "0".to_string(),
            data_dir: vec!["[MEM:1KB]../testing/heartbeat-task".to_string()],
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    BlockStore::new("test", &conf)
}

#[test]
fn report_is_emitted_only_after_delete_completes() -> CommonResult<()> {
    let store = create_store()?;
    let executor = Arc::new(GroupExecutor::new("heartbeat-task-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    let pending = Arc::new(DashSet::new());
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();

    executor.spawn(move || {
        started_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    })?;
    started_rx.recv_timeout(Duration::from_secs(1)).unwrap();

    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![1],
        })],
        reports.clone(),
        pending.clone(),
    );

    // The master repeats DeleteBlock until it accepts the Deleted report.
    // A repeated command must not queue or count the same deletion twice.
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![1],
        })],
        reports.clone(),
        pending.clone(),
    );

    assert!(reports.is_empty(), "report must wait for physical deletion");
    assert!(pending.contains(&1));
    assert_eq!(store.read()?.num_blocks_to_delete(), 1);
    release_tx.send(()).unwrap();

    let deadline = Instant::now() + Duration::from_secs(1);
    while !reports.contains_key(&1) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }

    let report = reports.get(&1).expect("missing deleted report");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert_eq!(store.read()?.num_blocks_to_delete(), 0);
    assert!(
        pending.contains(&1),
        "pending state is cleared after master ACK"
    );
    // GroupExecutor's Drop waits for its worker threads; leaking this test-only
    // executor lets the process shutdown reclaim the idle thread deterministically.
    std::mem::forget(executor);
    Ok(())
}

/// A finalized, checksummed block whose data was then corrupted on disk.
fn corrupt_checksummed_block(name: &str, id: i64) -> CommonResult<(BlockStore, i64)> {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            dir_reserved: "0".to_string(),
            data_dir: vec![format!("[MEM:4MB]../testing/{name}")],
            block_checksum: true,
            block_checksum_verify: true,
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    let store = BlockStore::new("test", &conf)?;
    let data: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    let mut block = ExtendedBlock::with_mem(id, "1MB")?;
    let meta = store.open_block(&block)?;
    let mut writer = store.open_writer(&meta, 0)?;
    writer.write_region(&DataSlice::Buffer(BytesMut::from(&data[..])))?;
    writer.flush()?;
    drop(writer);
    block.len = data.len() as i64;
    let finalized = store.finalize_block(&block)?;

    let path = store.short_circuit(&finalized)?.unwrap();
    let mut corrupted = data;
    corrupted[10] ^= 0xff;
    std::fs::write(&path, &corrupted)?;
    Ok((store, block.len))
}

/// Wait until every job queued on the single-threaded `executor` has run.
fn drain(executor: &GroupExecutor) {
    let (tx, rx) = mpsc::channel();
    executor.spawn(move || tx.send(()).unwrap()).unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
}

#[test]
fn corrupt_block_is_removed_and_reported_as_corrupted() -> CommonResult<()> {
    let (store, len) = corrupt_checksummed_block("heartbeat-task-corrupt", 7)?;
    store.report_corrupt(7, "test");

    let executor = Arc::new(GroupExecutor::new("heartbeat-corrupt-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);

    let (_, report) = reports.remove(&7).expect("missing corrupted report");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert!(report.corrupted);
    assert_eq!(report.block_size, len);
    assert!(store.get_block(7).is_err());

    // The id stays fenced until master acknowledges the corrupted deletion.
    let block = ExtendedBlock::with_mem(7, "1MB")?;
    assert!(store.open_block(&block).is_err());
    let pending = DashSet::new();
    HeartbeatTask::acknowledge(&store, &pending, &[report]);
    store.open_block(&block)?;
    std::mem::forget(executor);
    Ok(())
}

#[test]
fn truncated_block_is_removed_and_reported_as_corrupted() -> CommonResult<()> {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            dir_reserved: "0".to_string(),
            data_dir: vec!["[MEM:4MB]../testing/heartbeat-task-truncated".to_string()],
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    let store = BlockStore::new("test", &conf)?;
    let mut block = ExtendedBlock::with_mem(9, "1MB")?;
    let meta = store.open_block(&block)?;
    let mut writer = store.open_writer(&meta, 0)?;
    writer.write_region(&DataSlice::Buffer(BytesMut::from(&[9u8; 4096][..])))?;
    writer.flush()?;
    drop(writer);
    block.len = 4096;
    let finalized = store.finalize_block(&block)?;
    let path = store.short_circuit(&finalized)?.unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(100)?;

    // A failed read open is all it takes to queue the block.
    assert!(store.open_reader_by_id(9, 0, 4096).is_err());

    let executor = Arc::new(GroupExecutor::new("heartbeat-truncated-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);

    let (_, report) = reports.remove(&9).expect("missing corrupted report");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert!(report.corrupted);
    assert_eq!(report.block_size, 4096);
    assert!(store.get_block(9).is_err());
    assert!(!std::path::Path::new(&path).exists());
    std::mem::forget(executor);
    Ok(())
}

#[test]
fn corrupt_block_held_by_a_writer_is_cleaned_up_once_released() -> CommonResult<()> {
    let (store, _) = corrupt_checksummed_block("heartbeat-task-corrupt-writer", 8)?;
    store.report_corrupt(8, "test");

    let executor = Arc::new(GroupExecutor::new("heartbeat-corrupt-writer-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    let lease = store.ordinary_write_lease(8)?;
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);
    assert!(reports.is_empty(), "a block with a writer must be kept");
    assert!(store.get_block(8).is_ok());

    // The writer goes away without replacing the block. No new read reports
    // it, yet the next heartbeat still removes it.
    drop(lease);
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);
    let report = reports.get(&8).expect("requeued block was not cleaned up");
    assert!(report.corrupted);
    assert!(store.get_block(8).is_err());
    std::mem::forget(executor);
    Ok(())
}

/// A quarantined block cannot be removed until released. Repeated
/// DeleteBlock commands must not reschedule it on every heartbeat.
#[test]
fn quarantined_block_delete_is_parked_not_rescheduled() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(9, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;
    assert!(store.get_raw_block_opt(9)?.unwrap().is_quarantined());

    let executor = Arc::new(GroupExecutor::new("heartbeat-task-quarantine", 1, 2));
    let reports = Arc::new(DashMap::new());
    let pending = Arc::new(DashSet::new());
    let cmd = || {
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![9],
        })]
    };

    // Heartbeat 1: the remove runs, is refused, and the id is parked.
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        cmd(),
        reports.clone(),
        pending.clone(),
    );
    drain(&executor);
    assert!(pending.contains(&9), "quarantined id must stay pending");
    assert!(reports.is_empty(), "must not report Deleted");
    assert_eq!(store.read()?.num_blocks_to_delete(), 0);

    // Heartbeat 2: same command; nothing must be scheduled again.
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        cmd(),
        reports.clone(),
        pending.clone(),
    );
    assert_eq!(
        store.read()?.num_blocks_to_delete(),
        0,
        "a parked quarantined block must not be rescheduled"
    );
    drain(&executor);
    assert!(reports.is_empty());
    assert!(store.get_raw_block_opt(9)?.unwrap().is_quarantined());
    std::mem::forget(executor);
    Ok(())
}

/// A real `HeartbeatTask` whose master is `localhost:1`: nothing listens,
/// so the RPC after the local steps fails fast and `run` tolerates it.
/// Callers must `mem::forget` the task (it owns a runtime).
fn heartbeat_task_against_unreachable_master(
    store: &BlockStore,
    report_blocks: Arc<DashMap<i64, BlockReportInfo>>,
    pending_deletes: Arc<DashSet<i64>>,
) -> CommonResult<HeartbeatTask> {
    use crate::worker::block::{BlockActor, BlockActorConfig};
    use curvine_model::WorkerAddress;
    use curvine_rpc::server::ServerState;
    use curvine_runtime::runtime::Runtime;
    use curvine_runtime::sync::StateCtl;

    let mut conf = ClusterConf::default();
    conf.master.rpc_port = 1;
    conf.client.conn_timeout_ms = 200;
    conf.client.conn_retry_max_duration_ms = 1;
    conf.client.rpc_timeout_ms = 200;
    conf.client.rpc_retry_max_duration_ms = 1;
    let rt = Arc::new(Runtime::new("heartbeat-unreachable-test", 1, 1));
    let worker_ctl = StateCtl::new(ServerState::Running as i8);
    let actor = BlockActor::new(
        rt,
        &conf,
        store.clone(),
        BlockActorConfig {
            worker_addr: WorkerAddress {
                worker_id: store.worker_id()?,
                hostname: "localhost".into(),
                ip_addr: "127.0.0.1".into(),
                rpc_port: 0,
                web_port: 0,
            },
            worker_session_id: "heartbeat-unreachable-test".into(),
            worker_ctl: worker_ctl.clone(),
            startup_time_ms: 0,
            transfer_task_types: vec![],
            report_blocks: report_blocks.clone(),
        },
    )?;
    Ok(HeartbeatTask {
        capacity_proof: Default::default(),
        registration: actor.clone(),
        executor: Arc::new(GroupExecutor::new("heartbeat-unreachable-test", 1, 2)),
        worker_ctl,
        client: actor.client.clone(),
        store: store.clone(),
        report_blocks,
        pending_deletes,
        block_report_limit: conf.master.block_report_limit,
        pending_quarantine_proofs: Default::default(),
    })
}

/// A newly quarantined block is reported once; the full report carries the same status.
#[test]
fn quarantined_block_is_reported_once_as_quarantined() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(11, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;

    let reports = DashMap::new();
    HeartbeatTask::report_quarantined_task(&store, &reports);
    let info = reports.get(&11).expect("quarantine must be reported");
    assert_eq!(info.status, BlockReportStatus::Quarantined);
    assert_eq!(info.storage_type, StorageType::SpdkDisk);
    assert!(!info.corrupted);
    drop(info);

    // Drained: a second heartbeat reports nothing new.
    reports.clear();
    HeartbeatTask::report_quarantined_task(&store, &reports);
    assert!(reports.is_empty(), "quarantine must be reported once");

    // Re-quarantine (retry path) queues it again.
    store.abort_block_uncertain(&block)?;
    HeartbeatTask::report_quarantined_task(&store, &reports);
    assert_eq!(
        reports.get(&11).unwrap().status,
        BlockReportStatus::Quarantined
    );
    Ok(())
}

/// The heartbeat tick itself must retry remembered quarantines: after a
/// failed lease-drop retry it is the only path left without a client.
/// Drives `HeartbeatTask::run` against an unreachable master; the RPC
/// failure after the retry is tolerated by `run`.
#[test]
fn heartbeat_tick_retries_remembered_uncertain_blocks() -> CommonResult<()> {
    use curvine_runtime::runtime::LoopTask;

    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(11, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;

    // Eager quarantine fails; the store remembers the block.
    store.set_force_transient_abort_failure_for_test(true);
    assert!(store.abort_block_uncertain(&block).is_err());
    store.note_uncertain_unquarantined(block.id);
    assert_eq!(store.uncertain_unquarantined_for_test(), vec![block.id]);

    let task = heartbeat_task_against_unreachable_master(
        &store,
        Arc::new(DashMap::new()),
        Arc::new(DashSet::new()),
    )?;

    // Tick 1: the store is still failing; the entry must survive.
    store.set_force_transient_abort_failure_for_test(true);
    task.run()?;
    assert_eq!(store.uncertain_unquarantined_for_test(), vec![block.id]);
    assert_eq!(
        store.get_raw_block_opt(block.id)?.map(|m| *m.state()),
        Some(curvine_storage_local::BlockState::Writing)
    );

    // Tick 2: the attempt lands; the block is pinned and the set drained.
    task.run()?;
    assert_eq!(
        store.get_raw_block_opt(block.id)?.map(|m| *m.state()),
        Some(curvine_storage_local::BlockState::Quarantined),
        "a heartbeat tick must retry remembered quarantines"
    );
    assert!(store.uncertain_unquarantined_for_test().is_empty());
    // Queued for the incremental report in the same tick despite the failed RPC.
    assert_eq!(
        task.report_blocks.get(&block.id).map(|r| r.status),
        Some(BlockReportStatus::Quarantined),
        "run() must queue newly quarantined blocks for the report"
    );
    std::mem::forget(task);
    Ok(())
}

fn proof_for(store: &BlockStore, id: i64) -> CommonResult<QuarantineReleaseProof> {
    let meta = store.get_raw_block_opt(id)?.expect("block exists");
    Ok(QuarantineReleaseProof {
        block_id: id,
        bdev_offset: meta.bdev_offset,
        size: meta.physical_bytes(),
    })
}

/// A quarantined block whose delete was parked: the matching proof releases
/// the extent and queues a `Deleted` report; the master's ack then clears
/// the parked id, so the delete completes without operator action.
#[test]
fn matching_proof_releases_parked_block_and_reports_deleted() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(21, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;
    let proof = proof_for(&store, 21)?;

    let executor = Arc::new(GroupExecutor::new("heartbeat-release", 1, 2));
    let reports = Arc::new(DashMap::new());
    let pending_deletes = Arc::new(DashSet::new());
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![21],
        })],
        reports.clone(),
        pending_deletes.clone(),
    );
    drain(&executor);
    assert!(
        pending_deletes.contains(&21),
        "delete parked on the quarantine"
    );
    assert!(reports.is_empty());

    let pending_proofs = std::sync::Mutex::new(Vec::new());
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![proof], &reports);

    assert!(store.get_raw_block_opt(21)?.is_none(), "block released");
    assert!(pending_proofs.lock().unwrap().is_empty(), "proof consumed");
    // Taken the way `get_report_blocks` hands it to the heartbeat.
    let (_, report) = reports.remove(&21).expect("Deleted report queued");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert!(!report.corrupted);

    // The master acknowledges the report: the parked id is forgotten and a
    // repeat of the command schedules nothing.
    HeartbeatTask::acknowledge(&store, &pending_deletes, &[report]);
    assert!(!pending_deletes.contains(&21));
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![21],
        })],
        reports.clone(),
        pending_deletes.clone(),
    );
    drain(&executor);
    assert_eq!(store.read()?.num_blocks_to_delete(), 0);
    std::mem::forget(executor);
    Ok(())
}

/// A proof that arrives while the block is still `Writing` (the eager
/// quarantine failed and is remembered) is kept, not dropped; once the
/// retry lands the quarantine the next tick releases it.
#[test]
fn proof_before_quarantine_landed_waits_for_the_retry() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(22, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.set_force_transient_abort_failure_for_test(true);
    assert!(store.abort_block_uncertain(&block).is_err());
    store.note_uncertain_unquarantined(22);
    let proof = proof_for(&store, 22)?;

    let reports = DashMap::new();
    let pending_proofs = std::sync::Mutex::new(Vec::new());
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![proof], &reports);
    assert_eq!(
        store.get_raw_block_opt(22)?.map(|m| *m.state()),
        Some(curvine_storage_local::BlockState::Writing),
        "a Writing block is never released"
    );
    assert_eq!(pending_proofs.lock().unwrap().len(), 1, "proof kept");
    assert!(reports.is_empty());

    // The remembered quarantine lands (what the tick does first), then the
    // kept proof releases the block.
    store.retry_uncertain_unquarantined();
    assert!(store.get_raw_block_opt(22)?.unwrap().is_quarantined());
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![], &reports);
    assert!(store.get_raw_block_opt(22)?.is_none());
    assert!(pending_proofs.lock().unwrap().is_empty());
    assert_eq!(reports.get(&22).unwrap().status, BlockReportStatus::Deleted);
    Ok(())
}

/// A proof whose identity no longer matches is dropped and touches nothing:
/// gone block, foreign offset, and a second proof for an already released
/// block.
#[test]
fn stale_proofs_are_dropped_without_touching_blocks() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(23, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;
    let exact = proof_for(&store, 23)?;

    let reports = DashMap::new();
    let pending_proofs = std::sync::Mutex::new(Vec::new());
    let wrong_offset = QuarantineReleaseProof {
        bdev_offset: exact.bdev_offset + 4096,
        ..exact
    };
    let unknown = QuarantineReleaseProof {
        block_id: 99,
        ..exact
    };
    HeartbeatTask::settle_proofs(
        &store,
        &pending_proofs,
        vec![wrong_offset, unknown],
        &reports,
    );
    assert!(
        pending_proofs.lock().unwrap().is_empty(),
        "stale proofs dropped"
    );
    assert!(reports.is_empty());
    assert!(store.get_raw_block_opt(23)?.unwrap().is_quarantined());

    // Two identical proofs (a write and a flush timed out on the same
    // block): the first releases, the second is stale.
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![exact, exact], &reports);
    assert!(store.get_raw_block_opt(23)?.is_none());
    assert!(pending_proofs.lock().unwrap().is_empty());
    assert_eq!(reports.len(), 1);
    Ok(())
}

/// Leases are not exclusive: writer A timed out and its command is terminal,
/// but writer B still holds the block. The proof must wait until B's lease
/// is gone, and the allocator must not hand the extent out before that.
#[test]
fn proof_waits_while_another_writer_holds_the_block() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(25, 4096, StorageType::SpdkDisk, FileType::File);
    let meta = store.open_block(&block)?;
    let lease_a = store.ordinary_write_lease(25)?.expect("lease A");
    let lease_b = store.ordinary_write_lease(25)?.expect("lease B");
    // A's command timed out: eager quarantine, then A's handler goes away.
    store.abort_block_uncertain(&block)?;
    drop(lease_a);
    let proof = proof_for(&store, 25)?;

    let reports = DashMap::new();
    let pending_proofs = std::sync::Mutex::new(Vec::new());
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![proof], &reports);
    assert!(
        store.get_raw_block_opt(25)?.unwrap().is_quarantined(),
        "B still holds the block: must not release"
    );
    assert_eq!(pending_proofs.lock().unwrap().len(), 1, "proof kept");
    assert!(reports.is_empty());
    let other = ExtendedBlock::new(26, 4096, StorageType::SpdkDisk, FileType::File);
    assert_ne!(
        store.open_block(&other)?.bdev_offset,
        meta.bdev_offset,
        "the held extent must not be reallocated"
    );

    // B is done: the kept proof releases on the next tick.
    drop(lease_b);
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![], &reports);
    assert!(
        store.get_raw_block_opt(25)?.is_none(),
        "released once B left"
    );
    assert!(pending_proofs.lock().unwrap().is_empty());
    assert_eq!(reports.get(&25).unwrap().status, BlockReportStatus::Deleted);
    Ok(())
}

/// Writer B also timed out: its lease is gone, but its command is not
/// genuinely terminal yet (outstanding count > 0). A's proof must wait for
/// B's own completion.
#[test]
fn proof_waits_while_another_timed_out_command_is_outstanding() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(27, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;
    let proof = proof_for(&store, 27)?;
    // B armed its completion before dropping its lease.
    store.set_outstanding_uncertain_for_test(27, 1);

    let reports = DashMap::new();
    let pending_proofs = std::sync::Mutex::new(Vec::new());
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![proof], &reports);
    assert!(store.get_raw_block_opt(27)?.unwrap().is_quarantined());
    assert_eq!(pending_proofs.lock().unwrap().len(), 1, "proof kept");

    // B's command completes genuinely (its own proof follows); A's proof
    // may now release, B's is then stale.
    store.set_outstanding_uncertain_for_test(27, 0);
    HeartbeatTask::settle_proofs(&store, &pending_proofs, vec![proof], &reports);
    assert!(store.get_raw_block_opt(27)?.is_none());
    assert!(pending_proofs.lock().unwrap().is_empty());
    assert_eq!(reports.len(), 1);
    Ok(())
}

/// `run` settles proofs after retrying remembered quarantines, so a proof
/// that arrived before the quarantine landed releases in the same tick that
/// lands it.
#[test]
fn heartbeat_tick_lands_quarantine_then_releases_on_kept_proof() -> CommonResult<()> {
    use curvine_runtime::runtime::LoopTask;

    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(24, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.set_force_transient_abort_failure_for_test(true);
    assert!(store.abort_block_uncertain(&block).is_err());
    store.note_uncertain_unquarantined(24);
    let proof = proof_for(&store, 24)?;

    let reports = Arc::new(DashMap::new());
    let task = heartbeat_task_against_unreachable_master(
        &store,
        reports.clone(),
        Arc::new(DashSet::new()),
    )?;
    task.pending_quarantine_proofs.lock().unwrap().push(proof);

    task.run()?;
    assert!(
        store.get_raw_block_opt(24)?.is_none(),
        "the tick must land the quarantine and then release on the proof"
    );
    assert!(store.uncertain_unquarantined_for_test().is_empty());
    assert_eq!(reports.get(&24).unwrap().status, BlockReportStatus::Deleted);
    std::mem::forget(task);
    Ok(())
}
