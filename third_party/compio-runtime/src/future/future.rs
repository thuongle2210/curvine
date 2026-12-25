//! Future for submitting operations to the runtime.

use std::{
    cell::RefCell,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use compio_buf::BufResult;
use compio_driver::{Extra, Key, OpCode, Proactor, PushEntry};
use futures_util::future::FusedFuture;

use crate::{
    CancelToken,
    future::{poll_task, poll_task_with_extra, submit_raw},
    waker::{get_ext, get_waker},
};

pub(crate) trait ContextExt {
    /// Remove all wrapped [`ExtWaker`] and return the underlying waker.
    ///
    /// This is the same as calling [`Context::waker`] if the waker was never
    /// wrapped.
    fn get_waker(&self) -> &Waker;

    /// Get the cancel token
    fn get_cancel(&mut self) -> Option<&CancelToken>;

    /// Set the ext data associated with the waker to an [`Extra`].
    fn as_extra(&mut self, default: impl FnOnce() -> Extra) -> Option<Extra>;
}

impl ContextExt for Context<'_> {
    fn get_waker(&self) -> &Waker {
        get_waker(self.waker())
    }

    fn get_cancel(&mut self) -> Option<&CancelToken> {
        get_ext(self.waker())?.get_cancel()
    }

    fn as_extra(&mut self, default: impl FnOnce() -> Extra) -> Option<Extra> {
        let ext = get_ext(self.waker())?;
        let mut extra = default();
        ext.set_extra(&mut extra);
        Some(extra)
    }
}

pin_project_lite::pin_project! {
    /// Returned [`Future`] for [`Runtime::submit`].
    ///
    /// When this is dropped and the operation hasn't finished yet, it will try to
    /// cancel the operation.
    ///
    /// By default, this implements `Future<Output = BufResult<usize, T>>`. If
    /// [`Extra`] is needed, call [`.with_extra()`] to get a `Submit<T, Extra>`
    /// which implements `Future<Output = (BufResult<usize, T>, Extra)>`.
    ///
    /// [`.with_extra()`]: Submit::with_extra
    pub struct Submit<T: OpCode, E = ()> {
        driver: Rc<RefCell<Proactor>>,
        state: Option<State<T, E>>,
    }

    impl<T: OpCode, E> PinnedDrop for Submit<T, E> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            if let Some(State::Submitted { key, .. }) = this.state.take() {
                this.driver.borrow_mut().cancel(key);
            }
        }
    }
}

pin_project_lite::pin_project! {
    /// A single future for an io_uring linked pair.
    ///
    /// The future retains each operation key and returns both terminal CQEs.
    /// Cancellation is registered by the runtime before this future is returned;
    /// resulting terminal CQEs wake the future, which stays pending until both
    /// operations complete so their owned resources remain live.
    pub struct LinkedSubmit<T: OpCode, U: OpCode> {
        driver: Rc<RefCell<Proactor>>,
        first: Option<Key<T>>,
        second: Option<Key<U>>,
        first_result: Option<BufResult<usize, T>>,
        second_result: Option<BufResult<usize, U>>,
        complete: bool,
    }

    impl<T: OpCode, U: OpCode> PinnedDrop for LinkedSubmit<T, U> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            let mut driver = this.driver.borrow_mut();
            if let Some(key) = this.first.take() {
                driver.cancel(key);
            }
            if let Some(key) = this.second.take() {
                driver.cancel(key);
            }
        }
    }
}

enum State<T: OpCode, E> {
    Idle { op: T },
    Submitted { key: Key<T>, _p: PhantomData<E> },
}

impl<T: OpCode, E> State<T, E> {
    fn submitted(key: Key<T>) -> Self {
        State::Submitted {
            key,
            _p: PhantomData,
        }
    }
}

impl<T: OpCode> Submit<T, ()> {
    pub(crate) fn new(driver: Rc<RefCell<Proactor>>, op: T) -> Self {
        Submit {
            driver,
            state: Some(State::Idle { op }),
        }
    }

    /// Convert this future to one that returns [`Extra`] along with the result.
    ///
    /// This is useful if you need to access extra information provided by the
    /// runtime upon completion of the operation.
    pub fn with_extra(mut self) -> Submit<T, Extra> {
        let driver = self.driver.clone();
        let Some(state) = self.state.take() else {
            return Submit {
                driver,
                state: None,
            };
        };
        let state = match state {
            State::Submitted { key, .. } => State::Submitted {
                key,
                _p: PhantomData,
            },
            State::Idle { op } => State::Idle { op },
        };
        Submit {
            driver,
            state: Some(state),
        }
    }
}

impl<T: OpCode, U: OpCode> LinkedSubmit<T, U> {
    pub(crate) fn new(driver: Rc<RefCell<Proactor>>, first: Key<T>, second: Key<U>) -> Self {
        Self {
            driver,
            first: Some(first),
            second: Some(second),
            first_result: None,
            second_result: None,
            complete: false,
        }
    }
}

impl<T: OpCode + 'static, U: OpCode + 'static> Future for LinkedSubmit<T, U> {
    type Output = (BufResult<usize, T>, BufResult<usize, U>);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        assert!(!*this.complete, "Cannot poll after ready");

        if let Some(key) = this.first.take() {
            match poll_task(&mut this.driver.borrow_mut(), cx.get_waker(), key) {
                PushEntry::Pending(key) => *this.first = Some(key),
                PushEntry::Ready(result) => *this.first_result = Some(result),
            }
        }
        if let Some(key) = this.second.take() {
            match poll_task(&mut this.driver.borrow_mut(), cx.get_waker(), key) {
                PushEntry::Pending(key) => *this.second = Some(key),
                PushEntry::Ready(result) => *this.second_result = Some(result),
            }
        }

        match (this.first_result.take(), this.second_result.take()) {
            (Some(first), Some(second)) => {
                *this.complete = true;
                Poll::Ready((first, second))
            }
            (first, second) => {
                *this.first_result = first;
                *this.second_result = second;
                Poll::Pending
            }
        }
    }
}

impl<T: OpCode, U: OpCode> FusedFuture for LinkedSubmit<T, U>
where
    LinkedSubmit<T, U>: Future,
{
    fn is_terminated(&self) -> bool {
        self.complete
    }
}

impl<T: OpCode + 'static> Future for Submit<T, ()> {
    type Output = BufResult<usize, T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();

        loop {
            match this.state.take().expect("Cannot poll after ready") {
                State::Submitted { key, .. } => {
                    let entry = poll_task(&mut this.driver.borrow_mut(), cx.get_waker(), key);
                    match entry {
                        PushEntry::Pending(key) => {
                            *this.state = Some(State::submitted(key));
                            return Poll::Pending;
                        }
                        PushEntry::Ready(res) => return Poll::Ready(res),
                    }
                }
                State::Idle { op } => {
                    let extra = cx.as_extra(|| this.driver.borrow().default_extra());
                    let entry = submit_raw(&mut this.driver.borrow_mut(), op, extra);
                    match entry {
                        PushEntry::Pending(key) => {
                            // TODO: Should we register it only the first time or every time it's
                            // being polled?
                            if let Some(cancel) = cx.get_cancel() {
                                cancel.register(&key);
                            };

                            *this.state = Some(State::submitted(key))
                        }
                        PushEntry::Ready(res) => {
                            return Poll::Ready(res);
                        }
                    }
                }
            }
        }
    }
}

impl<T: OpCode + 'static> Future for Submit<T, Extra> {
    type Output = (BufResult<usize, T>, Extra);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();

        loop {
            match this.state.take().expect("Cannot poll after ready") {
                State::Submitted { key, .. } => {
                    let entry =
                        poll_task_with_extra(&mut this.driver.borrow_mut(), cx.get_waker(), key);
                    match entry {
                        PushEntry::Pending(key) => {
                            *this.state = Some(State::submitted(key));
                            return Poll::Pending;
                        }
                        PushEntry::Ready(res) => return Poll::Ready(res),
                    }
                }
                State::Idle { op } => {
                    let extra = cx.as_extra(|| this.driver.borrow().default_extra());
                    let entry = submit_raw(&mut this.driver.borrow_mut(), op, extra);
                    match entry {
                        PushEntry::Pending(key) => {
                            if let Some(cancel) = cx.get_cancel() {
                                cancel.register(&key);
                            }

                            *this.state = Some(State::submitted(key))
                        }
                        PushEntry::Ready(res) => {
                            return Poll::Ready((res, this.driver.borrow().default_extra()));
                        }
                    }
                }
            }
        }
    }
}

impl<T: OpCode, E> FusedFuture for Submit<T, E>
where
    Submit<T, E>: Future,
{
    fn is_terminated(&self) -> bool {
        self.state.is_none()
    }
}
