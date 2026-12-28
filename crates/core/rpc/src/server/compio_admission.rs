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

//! What the connections of one Compio shard share for their file reads: the
//! limits, and buffers to read into again.

use bytes::BytesMut;
use curvine_io::{IOError, IOResult};
use std::cell::{OnceCell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

/// The largest buffer a shard keeps for later reads, and how much it keeps in
/// all. Kept buffers are not part of the byte budget.
const MAX_SPARE_BUFFER: usize = 4 * 1024 * 1024;
const MAX_SPARE_BYTES: usize = 32 * 1024 * 1024;

/// Reads in flight and bytes held by read buffers. Waiters are served in order,
/// and a waiter that is dropped takes nothing.
pub(super) struct ReadAdmission {
    operations: Semaphore,
    bytes: Arc<Semaphore>,
    max_bytes: usize,
    spare: RefCell<SpareBuffers>,
}

#[derive(Default)]
struct SpareBuffers {
    buffers: Vec<BytesMut>,
    bytes: usize,
}

impl ReadAdmission {
    pub(super) fn new(max_operations: usize, max_bytes: usize) -> Self {
        Self {
            operations: Semaphore::new(max_operations),
            bytes: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
            spare: RefCell::default(),
        }
    }

    /// The limits of the calling shard thread. The first call on a thread sets
    /// them; a shard thread serves one server.
    pub(super) fn of_current_shard(max_operations: usize, max_bytes: usize) -> Rc<Self> {
        thread_local!(static SHARD: OnceCell<Rc<ReadAdmission>> = const { OnceCell::new() });
        SHARD.with(|shard| {
            let new = || Rc::new(Self::new(max_operations, max_bytes));
            shard.get_or_init(new).clone()
        })
    }

    /// Reserve `len` bytes, until the permit is dropped.
    pub(super) async fn bytes(&self, len: usize) -> IOResult<OwnedSemaphorePermit> {
        let permits = u32::try_from(len)
            .ok()
            .filter(|_| len <= self.max_bytes)
            .ok_or_else(|| {
                IOError::create(format!(
                    "a read of {len} bytes is over the shard's budget of {} bytes",
                    self.max_bytes
                ))
            })?;
        let permit = self.bytes.clone().acquire_many_owned(permits).await;
        permit.map_err(|_| IOError::create("read admission is closed"))
    }

    /// An empty buffer for a read of `len` bytes: a kept one that is not much
    /// larger than that, or a new one.
    pub(super) fn buffer(&self, len: usize) -> BytesMut {
        let mut spare = self.spare.borrow_mut();
        // The latest first, as it is the most likely to be in the CPU cache.
        let fits = |buffer: &BytesMut| (len..=len.saturating_mul(2)).contains(&buffer.capacity());
        match spare.buffers.iter().rposition(fits) {
            Some(index) => {
                let buffer = spare.buffers.swap_remove(index);
                spare.bytes -= buffer.capacity();
                buffer
            }
            None => BytesMut::with_capacity(len),
        }
    }

    /// Keep a buffer whose response has been sent, if there is room.
    pub(super) fn recycle(&self, mut buffer: BytesMut) {
        buffer.clear();
        let capacity = buffer.capacity();
        let mut spare = self.spare.borrow_mut();
        if capacity == 0 || capacity > MAX_SPARE_BUFFER || spare.bytes + capacity > MAX_SPARE_BYTES
        {
            return;
        }
        spare.bytes += capacity;
        spare.buffers.push(buffer);
    }

    /// Take one of the in-flight reads.
    pub(super) async fn operation(&self) -> IOResult<SemaphorePermit<'_>> {
        let permit = self.operations.acquire().await;
        permit.map_err(|_| IOError::create("read admission is closed"))
    }
}

#[cfg(test)]
mod tests {
    use super::{ReadAdmission, MAX_SPARE_BUFFER, MAX_SPARE_BYTES};
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use crate::server::CompioConnectionIo;
    use bytes::BytesMut;
    use std::fs::File;
    use std::future::Future;
    use std::rc::Rc;
    use std::time::Duration;

    /// Whether `future` is still waiting after a while. It is dropped then.
    async fn waits<T>(future: impl Future<Output = T>) -> bool {
        compio::time::timeout(Duration::from_millis(50), future)
            .await
            .is_err()
    }

    fn connection(reads: &Rc<ReadAdmission>, path: &std::path::Path) -> CompioConnectionIo {
        let io = CompioConnectionIo::new(reads.clone());
        io.attach_file(File::open(path).unwrap());
        io
    }

    #[test]
    fn a_read_waits_for_the_bytes_of_unsent_responses() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        runtime.block_on(async {
            let reads = Rc::new(ReadAdmission::new(4, 8));
            let (first, second) = (connection(&reads, &path), connection(&reads, &path));
            assert_eq!(
                &first.read_local_file(0, 6, 6).await.unwrap()[..],
                b"012345"
            );

            // What the response holds counts, also beyond the bytes of the file.
            assert!(waits(second.read_local_file(0, 1, 3)).await);
            assert_eq!(&second.read_local_file(0, 2, 2).await.unwrap()[..], b"01");

            second.release_reads();
            assert!(waits(second.read_local_file(0, 8, 8)).await);
            first.release_reads();
            // The abandoned waits took nothing.
            assert_eq!(second.read_local_file(0, 8, 8).await.unwrap().len(), 8);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_read_waits_for_a_free_operation() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        runtime.block_on(async {
            let reads = Rc::new(ReadAdmission::new(1, 64));
            let io = connection(&reads, &path);
            let in_flight = reads.operation().await.unwrap();
            assert!(waits(io.read_local_file(0, 4, 4)).await);
            drop(in_flight);
            assert_eq!(&io.read_local_file(0, 4, 4).await.unwrap()[..], b"0123");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_read_over_the_budget_is_refused() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        runtime.block_on(async {
            let io = connection(&Rc::new(ReadAdmission::new(1, 4)), &path);
            let error = io.read_local_file(0, 5, 5).await.unwrap_err();
            assert!(error.to_string().contains("over the shard's budget"));
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_recycled_buffer_serves_a_read_of_about_its_size() {
        let reads = ReadAdmission::new(1, 1);
        let mut first = reads.buffer(1000);
        first.extend_from_slice(b"sent");
        let address = first.as_ptr();
        reads.recycle(first);

        // Too large to lend to a small read, too small for a larger one.
        assert_ne!(reads.buffer(100).as_ptr(), address);
        assert_ne!(reads.buffer(1001).as_ptr(), address);
        let again = reads.buffer(600);
        assert_eq!((again.as_ptr(), again.len()), (address, 0));
        // It is lent once.
        assert_ne!(reads.buffer(1000).as_ptr(), address);
    }

    #[test]
    fn the_kept_buffers_are_bounded() {
        let reads = ReadAdmission::new(1, 1);
        reads.recycle(BytesMut::with_capacity(MAX_SPARE_BUFFER + 1));
        assert_eq!(reads.spare.borrow().bytes, 0);

        for _ in 0..2 * MAX_SPARE_BYTES / MAX_SPARE_BUFFER {
            reads.recycle(BytesMut::with_capacity(MAX_SPARE_BUFFER));
        }
        assert_eq!(reads.spare.borrow().bytes, MAX_SPARE_BYTES);
        assert_eq!(reads.buffer(MAX_SPARE_BUFFER).capacity(), MAX_SPARE_BUFFER);
        assert_eq!(
            reads.spare.borrow().bytes,
            MAX_SPARE_BYTES - MAX_SPARE_BUFFER
        );
    }

    #[test]
    fn each_shard_thread_has_its_own_limits() {
        let of_this_thread = || ReadAdmission::of_current_shard(1, 1);
        assert!(Rc::ptr_eq(&of_this_thread(), &of_this_thread()));
        let here = Rc::as_ptr(&of_this_thread()) as usize;
        let there = std::thread::spawn(move || {
            let there = of_this_thread();
            Rc::as_ptr(&there) as usize != here
        });
        assert!(there.join().unwrap());
    }
}
