//! Async adapters for synchronous KV stores (tokio feature).

use crate::async_runtime::{BoxFuture, BoxStream};
use crate::error::{Error, Result};
use crate::kv::async_kv::{AsyncKVStore, AsyncKVTransaction};
use crate::kv::async_kv::{FinishingWorkerTask, WorkerFinish, WorkerTask, WorkerTaskResult};
use crate::kv::{KVStore, KVTransaction, KeySearchCancellation, KeySearchPage, KeySearchRequest};
use crate::types::{Key, TxnMode, Value};
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_core::stream::Stream;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

const IDLE_WORKER_CAP: usize = 4;

struct WorkerDone {
    finished: Mutex<bool>,
    cv: Condvar,
}

impl WorkerDone {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            finished: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn finish(&self) {
        let mut finished = self.finished.lock().expect("worker finish poisoned");
        *finished = true;
        self.cv.notify_all();
    }

    fn wait(&self) {
        let mut finished = self.finished.lock().expect("worker finish poisoned");
        while !*finished {
            finished = self.cv.wait(finished).expect("worker finish poisoned");
        }
    }
}

struct WorkerDoneGuard(Arc<WorkerDone>);

impl Drop for WorkerDoneGuard {
    fn drop(&mut self) {
        self.0.finish();
    }
}

struct ParkedWorker {
    sender: tokio::sync::mpsc::Sender<Command>,
    done: Arc<WorkerDone>,
}

type IdleWorkers = Arc<Mutex<Vec<ParkedWorker>>>;

/// Async adapter for a synchronous [`KVStore`].
pub struct AsyncKVStoreAdapter<S> {
    store: Arc<S>,
    default_mode: TxnMode,
    idle: IdleWorkers,
    /// Test-only pause while a worker still holds its store clone.
    release_delay: Duration,
}

impl<S> AsyncKVStoreAdapter<S> {
    /// Wraps a synchronous store with a default transaction mode.
    pub fn new(store: S) -> Self {
        Self::with_mode(store, TxnMode::ReadWrite)
    }

    /// Wraps a synchronous store with an explicit default transaction mode.
    pub fn with_mode(store: S, default_mode: TxnMode) -> Self {
        Self::from_arc(Arc::new(store), default_mode)
    }

    /// Wraps a shared synchronous store with an explicit default mode.
    pub fn from_arc(store: Arc<S>, default_mode: TxnMode) -> Self {
        Self::from_arc_with_release_delay(store, default_mode, Duration::ZERO)
    }

    fn from_arc_with_release_delay(
        store: Arc<S>,
        default_mode: TxnMode,
        release_delay: Duration,
    ) -> Self {
        Self {
            store,
            default_mode,
            idle: Arc::new(Mutex::new(Vec::new())),
            release_delay,
        }
    }

    /// Begins an async transaction using an explicit access mode.
    pub fn begin_async_with_mode<'a>(
        &'a self,
        mode: TxnMode,
    ) -> BoxFuture<'a, Result<AsyncKVTransactionAdapter>>
    where
        S: KVStore + Send + Sync + 'static,
    {
        let store = Arc::clone(&self.store);
        let idle = Arc::clone(&self.idle);
        let release_delay = self.release_delay;
        Box::pin(async move {
            if let Some(adapter) = recycle_worker(&idle, mode).await {
                return Ok(adapter);
            }
            let (command_tx, command_rx) = tokio::sync::mpsc::channel(32);
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
            let held_store = Arc::clone(&store);
            let done = WorkerDone::new();
            let guard = WorkerDoneGuard(Arc::clone(&done));
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                run_worker(held_store, mode, command_rx, ready_tx);
                if !release_delay.is_zero() {
                    std::thread::sleep(release_delay);
                }
                // Release the store clone before the exit guard notifies.
                drop(store);
            });

            match ready_rx.await {
                Ok(Ok(())) => Ok(AsyncKVTransactionAdapter::with_idle(command_tx, idle, done)),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(Error::TxnClosed),
            }
        })
    }

    /// Begins, runs, and commits or rolls back on one parked worker command.
    ///
    /// The task must not finish the transaction itself. The worker applies the
    /// returned [`WorkerFinish`] and parks the thread only when that finish
    /// succeeds.
    pub fn autocommit_worker_task<'a>(
        &'a self,
        mode: TxnMode,
        task: FinishingWorkerTask,
    ) -> BoxFuture<'a, Result<WorkerTaskResult>>
    where
        S: KVStore + Send + Sync + 'static,
    {
        let store = Arc::clone(&self.store);
        let idle = Arc::clone(&self.idle);
        let release_delay = self.release_delay;
        Box::pin(async move {
            let mut task = Some(task);
            if let Some(worker) = pop_idle_worker(&idle) {
                if worker.sender.is_closed() {
                    drop(worker.sender);
                    worker.done.wait();
                } else {
                    let sender = worker.sender.clone();
                    let response = match sender.reserve().await {
                        Ok(permit) => {
                            let (respond_to, response) = tokio::sync::oneshot::channel();
                            permit.send(Command::Autocommit {
                                mode,
                                task: task.take().expect("autocommit task"),
                                respond_to,
                            });
                            Some(response)
                        }
                        Err(_) => None,
                    };
                    drop(sender);
                    if let Some(response) = response {
                        let result = response.await.map_err(|_| Error::TxnClosed)?;
                        if result.is_ok() {
                            park_worker(Some(idle), worker.sender, Some(worker.done));
                        } else {
                            drop(worker.sender);
                            worker.done.wait();
                        }
                        return result;
                    }
                    drop(worker.sender);
                    worker.done.wait();
                }
            }
            let task = task.take().expect("autocommit task");
            let (command_tx, command_rx) = tokio::sync::mpsc::channel(32);
            let done = WorkerDone::new();
            let guard = WorkerDoneGuard(Arc::clone(&done));
            let held_store = Arc::clone(&store);
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                run_worker_parked(held_store, command_rx);
                if !release_delay.is_zero() {
                    std::thread::sleep(release_delay);
                }
                drop(store);
            });
            let (respond_to, response) = tokio::sync::oneshot::channel();
            command_tx
                .send(Command::Autocommit {
                    mode,
                    task,
                    respond_to,
                })
                .await
                .map_err(|_| Error::TxnClosed)?;
            let result = response.await.map_err(|_| Error::TxnClosed)?;
            if result.is_ok() {
                park_worker(Some(idle), command_tx, Some(done));
            } else {
                drop(command_tx);
                done.wait();
            }
            result
        })
    }

    /// Begins and runs one task on a worker, leaving that transaction open.
    ///
    /// The task must not commit or roll back. Later commands on the returned
    /// adapter finish the same transaction. A panic or a failed begin does not
    /// reuse the worker.
    pub fn open_and_run_worker_task<'a>(
        &'a self,
        mode: TxnMode,
        task: WorkerTask,
    ) -> BoxFuture<'a, Result<(AsyncKVTransactionAdapter, WorkerTaskResult)>>
    where
        S: KVStore + Send + Sync + 'static,
    {
        let store = Arc::clone(&self.store);
        let idle = Arc::clone(&self.idle);
        let release_delay = self.release_delay;
        Box::pin(async move {
            let mut task = Some(task);
            if let Some(worker) = pop_idle_worker(&idle) {
                if worker.sender.is_closed() {
                    drop(worker.sender);
                    worker.done.wait();
                } else {
                    let sender = worker.sender.clone();
                    let response = match sender.reserve().await {
                        Ok(permit) => {
                            let (respond_to, response) = tokio::sync::oneshot::channel();
                            permit.send(Command::OpenAndRun {
                                mode,
                                task: task.take().expect("open-and-run task"),
                                respond_to,
                            });
                            Some(response)
                        }
                        Err(_) => None,
                    };
                    drop(sender);
                    if let Some(response) = response {
                        match response.await {
                            Ok(Ok(result)) => {
                                return Ok((
                                    AsyncKVTransactionAdapter::with_idle(
                                        worker.sender,
                                        idle,
                                        worker.done,
                                    ),
                                    result,
                                ));
                            }
                            Ok(Err(err)) => {
                                drop(worker.sender);
                                worker.done.wait();
                                return Err(err);
                            }
                            Err(_) => {
                                drop(worker.sender);
                                worker.done.wait();
                                return Err(Error::TxnClosed);
                            }
                        }
                    }
                    drop(worker.sender);
                    worker.done.wait();
                }
            }
            let task = task.take().expect("open-and-run task");
            let (command_tx, command_rx) = tokio::sync::mpsc::channel(32);
            let done = WorkerDone::new();
            let guard = WorkerDoneGuard(Arc::clone(&done));
            let held_store = Arc::clone(&store);
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                run_worker_parked(held_store, command_rx);
                if !release_delay.is_zero() {
                    std::thread::sleep(release_delay);
                }
                drop(store);
            });
            let (respond_to, response) = tokio::sync::oneshot::channel();
            command_tx
                .send(Command::OpenAndRun {
                    mode,
                    task,
                    respond_to,
                })
                .await
                .map_err(|_| Error::TxnClosed)?;
            match response.await {
                Ok(Ok(result)) => Ok((
                    AsyncKVTransactionAdapter::with_idle(command_tx, idle, done),
                    result,
                )),
                Ok(Err(err)) => {
                    drop(command_tx);
                    done.wait();
                    Err(err)
                }
                Err(_) => {
                    drop(command_tx);
                    done.wait();
                    Err(Error::TxnClosed)
                }
            }
        })
    }
}

impl<S> Drop for AsyncKVStoreAdapter<S> {
    fn drop(&mut self) {
        // Only workers returned to this pool still hold the directory lock
        // without an owner. An open transaction keeps its own worker, and
        // waiting for that worker here cannot finish.
        let mut guard = match self.idle.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let parked = std::mem::take(&mut *guard);
        drop(guard);
        for worker in parked {
            drop(worker.sender);
            worker.done.wait();
        }
    }
}

impl<S> AsyncKVStore for AsyncKVStoreAdapter<S>
where
    S: KVStore + Send + Sync + 'static,
{
    type Transaction<'a>
        = AsyncKVTransactionAdapter
    where
        S: 'a;

    fn begin_async<'a>(&'a self) -> BoxFuture<'a, Result<Self::Transaction<'a>>> {
        self.begin_async_with_mode(self.default_mode)
    }
}

/// Async adapter for a synchronous [`KVTransaction`].
pub struct AsyncKVTransactionAdapter {
    command_tx: tokio::sync::mpsc::Sender<Command>,
    idle: Option<IdleWorkers>,
    done: Option<Arc<WorkerDone>>,
}

impl AsyncKVTransactionAdapter {
    /// Wraps a synchronous transaction worker that exits when the sender drops.
    #[cfg(test)]
    fn new(command_tx: tokio::sync::mpsc::Sender<Command>) -> Self {
        Self {
            command_tx,
            idle: None,
            done: None,
        }
    }

    fn with_idle(
        command_tx: tokio::sync::mpsc::Sender<Command>,
        idle: IdleWorkers,
        done: Arc<WorkerDone>,
    ) -> Self {
        Self {
            command_tx,
            idle: Some(idle),
            done: Some(done),
        }
    }
}

impl<'txn> AsyncKVTransaction<'txn> for AsyncKVTransactionAdapter {
    fn supports_worker_tasks(&self) -> bool {
        true
    }

    fn async_worker_task<'a>(
        &'a mut self,
        task: WorkerTask,
    ) -> BoxFuture<'a, Result<WorkerTaskResult>> {
        let commands = self.command_tx.clone();
        Box::pin(async move {
            let (respond_to, response) = tokio::sync::oneshot::channel();
            commands
                .send(Command::WorkerTask { task, respond_to })
                .await
                .map_err(|_| Error::TxnClosed)?;
            response.await.map_err(|_| Error::TxnClosed)?
        })
    }

    fn async_get<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Value>>> {
        let command_tx = self.command_tx.clone();
        let key = key.to_vec();
        Box::pin(async move {
            let (respond_to, response) = tokio::sync::oneshot::channel();
            command_tx
                .send(Command::Get { key, respond_to })
                .await
                .map_err(|_| Error::TxnClosed)?;
            response.await.map_err(|_| Error::TxnClosed)?
        })
    }

    fn async_put<'a>(&'a mut self, key: &'a [u8], value: &'a [u8]) -> BoxFuture<'a, Result<()>> {
        let command_tx = self.command_tx.clone();
        let key = key.to_vec();
        let value = value.to_vec();
        Box::pin(async move {
            let (respond_to, response) = tokio::sync::oneshot::channel();
            command_tx
                .send(Command::Put {
                    key,
                    value,
                    respond_to,
                })
                .await
                .map_err(|_| Error::TxnClosed)?;
            response.await.map_err(|_| Error::TxnClosed)?
        })
    }

    fn async_delete<'a>(&'a mut self, key: &'a [u8]) -> BoxFuture<'a, Result<()>> {
        let command_tx = self.command_tx.clone();
        let key = key.to_vec();
        Box::pin(async move {
            let (respond_to, response) = tokio::sync::oneshot::channel();
            command_tx
                .send(Command::Delete { key, respond_to })
                .await
                .map_err(|_| Error::TxnClosed)?;
            response.await.map_err(|_| Error::TxnClosed)?
        })
    }

    fn async_scan_prefix<'a>(&'a self, prefix: &'a [u8]) -> BoxStream<'a, Result<(Key, Value)>> {
        let (sender, receiver) = tokio::sync::mpsc::channel(32);
        let command_tx = self.command_tx.clone();
        let prefix = prefix.to_vec();
        let error_sender = sender.clone();

        match command_tx.try_send(Command::ScanPrefix { prefix, sender }) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                let _ = error_sender.try_send(Err(Error::TxnClosed));
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(command)) => {
                tokio::spawn(async move {
                    if command_tx.send(command).await.is_err() {
                        let _ = error_sender.send(Err(Error::TxnClosed)).await;
                    }
                });
            }
        }

        Box::pin(ReceiverStream { receiver })
    }

    fn async_search_keys<'a>(
        &'a self,
        request: KeySearchRequest,
    ) -> BoxFuture<'a, Result<KeySearchPage>> {
        self.async_search_keys_with_cancellation(request, KeySearchCancellation::default())
    }

    fn async_search_keys_with_cancellation<'a>(
        &'a self,
        request: KeySearchRequest,
        cancellation: KeySearchCancellation,
    ) -> BoxFuture<'a, Result<KeySearchPage>> {
        let command_tx = self.command_tx.clone();
        Box::pin(async move {
            let (respond_to, response) = tokio::sync::oneshot::channel();
            command_tx
                .send(Command::SearchKeys {
                    request,
                    cancellation,
                    respond_to,
                })
                .await
                .map_err(|_| Error::TxnClosed)?;
            response.await.map_err(|_| Error::TxnClosed)?
        })
    }

    fn async_commit(self) -> BoxFuture<'txn, Result<()>> {
        finish_worker(self, true)
    }

    fn async_rollback(self) -> BoxFuture<'txn, Result<()>> {
        finish_worker(self, false)
    }
}

enum Command {
    WorkerTask {
        task: WorkerTask,
        respond_to: tokio::sync::oneshot::Sender<Result<WorkerTaskResult>>,
    },
    Get {
        key: Vec<u8>,
        respond_to: tokio::sync::oneshot::Sender<Result<Option<Value>>>,
    },
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        respond_to: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Delete {
        key: Vec<u8>,
        respond_to: tokio::sync::oneshot::Sender<Result<()>>,
    },
    ScanPrefix {
        prefix: Vec<u8>,
        sender: tokio::sync::mpsc::Sender<Result<(Key, Value)>>,
    },
    SearchKeys {
        request: KeySearchRequest,
        cancellation: KeySearchCancellation,
        respond_to: tokio::sync::oneshot::Sender<Result<KeySearchPage>>,
    },
    Commit {
        respond_to: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Rollback {
        respond_to: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Recycle {
        mode: TxnMode,
        ready: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Begin, run, and finish without an open transaction on the worker.
    Autocommit {
        mode: TxnMode,
        task: FinishingWorkerTask,
        respond_to: tokio::sync::oneshot::Sender<Result<WorkerTaskResult>>,
    },
    /// Begin and run one task, then keep that transaction open for later commands.
    OpenAndRun {
        mode: TxnMode,
        task: WorkerTask,
        respond_to: tokio::sync::oneshot::Sender<Result<WorkerTaskResult>>,
    },
}

fn finish_worker(
    adapter: AsyncKVTransactionAdapter,
    commit: bool,
) -> BoxFuture<'static, Result<()>> {
    let command_tx = adapter.command_tx;
    let idle = adapter.idle;
    let done = adapter.done;
    Box::pin(async move {
        let (respond_to, response) = tokio::sync::oneshot::channel();
        let command = if commit {
            Command::Commit { respond_to }
        } else {
            Command::Rollback { respond_to }
        };
        command_tx
            .send(command)
            .await
            .map_err(|_| Error::TxnClosed)?;
        let result = response.await.map_err(|_| Error::TxnClosed)?;
        if result.is_ok() {
            park_worker(idle, command_tx, done);
        }
        result
    })
}

async fn recycle_worker(idle: &IdleWorkers, mode: TxnMode) -> Option<AsyncKVTransactionAdapter> {
    let ParkedWorker { sender, done } = idle.lock().expect("idle worker pool poisoned").pop()?;
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    if sender
        .send(Command::Recycle {
            mode,
            ready: ready_tx,
        })
        .await
        .is_err()
    {
        drop(sender);
        done.wait();
        return None;
    }
    match ready_rx.await {
        Ok(Ok(())) => Some(AsyncKVTransactionAdapter::with_idle(
            sender,
            Arc::clone(idle),
            done,
        )),
        _ => {
            drop(sender);
            done.wait();
            None
        }
    }
}

fn park_worker(
    idle: Option<IdleWorkers>,
    sender: tokio::sync::mpsc::Sender<Command>,
    done: Option<Arc<WorkerDone>>,
) {
    let (Some(idle), Some(done)) = (idle, done) else {
        return;
    };
    let mut pool = idle.lock().expect("idle worker pool poisoned");
    if pool.len() < IDLE_WORKER_CAP {
        pool.push(ParkedWorker { sender, done });
    }
}

fn pop_idle_worker(idle: &IdleWorkers) -> Option<ParkedWorker> {
    idle.lock().expect("idle worker pool poisoned").pop()
}

fn run_autocommit<S>(
    store: &S,
    mode: TxnMode,
    task: FinishingWorkerTask,
    respond_to: tokio::sync::oneshot::Sender<Result<WorkerTaskResult>>,
) -> bool
where
    S: KVStore,
{
    let mut txn = match store.begin(mode) {
        Ok(txn) => txn,
        Err(err) => {
            let _ = respond_to.send(Err(err));
            return false;
        }
    };
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| task(&mut txn)));
    match caught {
        Err(_) => {
            let _ = txn.rollback_self();
            let _ = respond_to.send(Err(Error::TxnClosed));
            false
        }
        Ok((WorkerFinish::Commit, result)) => match txn.commit_self() {
            Ok(()) => {
                let _ = respond_to.send(Ok(result));
                true
            }
            Err(err) => {
                let _ = respond_to.send(Err(err));
                false
            }
        },
        Ok((WorkerFinish::Rollback, result)) => match txn.rollback_self() {
            Ok(()) => {
                let _ = respond_to.send(Ok(result));
                true
            }
            Err(err) => {
                let _ = respond_to.send(Err(err));
                false
            }
        },
    }
}

fn run_worker_parked<S>(store: Arc<S>, mut command_rx: tokio::sync::mpsc::Receiver<Command>)
where
    S: KVStore,
{
    while let Some(command) = command_rx.blocking_recv() {
        match command {
            Command::Recycle { mode, ready } => {
                run_worker(store, mode, command_rx, ready);
                return;
            }
            Command::Autocommit {
                mode,
                task,
                respond_to,
            } => {
                if !run_autocommit(store.as_ref(), mode, task, respond_to) {
                    return;
                }
            }
            Command::OpenAndRun {
                mode,
                task,
                respond_to,
            } => {
                if !run_open_and_drive(store.as_ref(), mode, &mut command_rx, task, respond_to) {
                    return;
                }
            }
            _ => return,
        }
    }
}

fn run_worker<S>(
    store: Arc<S>,
    mode: TxnMode,
    mut command_rx: tokio::sync::mpsc::Receiver<Command>,
    ready_tx: tokio::sync::oneshot::Sender<Result<()>>,
) where
    S: KVStore,
{
    let mut mode = mode;
    let mut ready_tx = Some(ready_tx);
    loop {
        let mut txn = match store.begin(mode) {
            Ok(txn) => {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(()));
                }
                Some(txn)
            }
            Err(err) => {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(err));
                }
                return;
            }
        };
        match drive_open_transaction::<S>(&mut txn, &mut command_rx) {
            OpenDrive::Stop => return,
            OpenDrive::Finished => {}
        }
        loop {
            match command_rx.blocking_recv() {
                Some(Command::Recycle { mode: next, ready }) => {
                    mode = next;
                    ready_tx = Some(ready);
                    break;
                }
                Some(Command::Autocommit {
                    mode: auto_mode,
                    task,
                    respond_to,
                }) => {
                    if !run_autocommit(store.as_ref(), auto_mode, task, respond_to) {
                        return;
                    }
                }
                Some(Command::OpenAndRun {
                    mode: open_mode,
                    task,
                    respond_to,
                }) => {
                    if !run_open_and_drive(
                        store.as_ref(),
                        open_mode,
                        &mut command_rx,
                        task,
                        respond_to,
                    ) {
                        return;
                    }
                }
                _ => return,
            }
        }
    }
}

enum OpenDrive {
    Finished,
    Stop,
}

fn drive_open_transaction<'a, S>(
    txn: &mut Option<S::Transaction<'a>>,
    command_rx: &mut tokio::sync::mpsc::Receiver<Command>,
) -> OpenDrive
where
    S: KVStore,
{
    let mut ended = false;
    let mut fatal = false;
    while let Some(command) = command_rx.blocking_recv() {
        match command {
            Command::WorkerTask { task, respond_to } => {
                let result = match txn.as_mut() {
                    Some(transaction) => {
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| task(transaction)))
                            .map_err(|_| Error::TxnClosed)
                    }
                    None => Err(Error::TxnClosed),
                };
                let failed = result.is_err();
                let _ = respond_to.send(result);
                if failed {
                    // A failed callback may have changed the transaction.
                    // Roll it back once and do not reuse the worker.
                    fatal = true;
                    break;
                }
            }
            Command::Get { key, respond_to } => {
                let result = (|| {
                    let txn = txn.as_mut().ok_or(Error::TxnClosed)?;
                    txn.get(&key)
                })();
                let _ = respond_to.send(result);
            }
            Command::Put {
                key,
                value,
                respond_to,
            } => {
                let result = (|| {
                    let txn = txn.as_mut().ok_or(Error::TxnClosed)?;
                    txn.put(key, value)
                })();
                let _ = respond_to.send(result);
            }
            Command::Delete { key, respond_to } => {
                let result = (|| {
                    let txn = txn.as_mut().ok_or(Error::TxnClosed)?;
                    txn.delete(key)
                })();
                let _ = respond_to.send(result);
            }
            Command::ScanPrefix { prefix, sender } => {
                let result = (|| -> Result<()> {
                    let txn = txn.as_mut().ok_or(Error::TxnClosed)?;
                    let iter = txn.scan_prefix(&prefix)?;
                    for item in iter {
                        if sender.blocking_send(Ok(item)).is_err() {
                            return Ok(());
                        }
                    }
                    Ok(())
                })();
                if let Err(err) = result {
                    let _ = sender.blocking_send(Err(err));
                }
            }
            Command::SearchKeys {
                request,
                cancellation,
                respond_to,
            } => {
                let result = (|| {
                    let txn = txn.as_mut().ok_or(Error::TxnClosed)?;
                    txn.search_keys_with_cancellation(&request, &cancellation)
                })();
                let _ = respond_to.send(result);
            }
            Command::Commit { respond_to } => {
                let result = match txn.take() {
                    Some(txn) => txn.commit_self(),
                    None => Err(Error::TxnClosed),
                };
                let ok = result.is_ok();
                let _ = respond_to.send(result);
                if ok {
                    ended = true;
                } else {
                    fatal = true;
                }
                break;
            }
            Command::Rollback { respond_to } => {
                let result = match txn.take() {
                    Some(txn) => txn.rollback_self(),
                    None => Err(Error::TxnClosed),
                };
                let ok = result.is_ok();
                let _ = respond_to.send(result);
                if ok {
                    ended = true;
                } else {
                    fatal = true;
                }
                break;
            }
            Command::Recycle { ready, .. } => {
                let _ = ready.send(Err(Error::TxnClosed));
                fatal = true;
                break;
            }
            Command::Autocommit { respond_to, .. } => {
                let _ = respond_to.send(Err(Error::TxnClosed));
                fatal = true;
                break;
            }
            Command::OpenAndRun { respond_to, .. } => {
                let _ = respond_to.send(Err(Error::TxnClosed));
                fatal = true;
                break;
            }
        }
    }
    if fatal || !ended {
        if let Some(txn) = txn.take() {
            let _ = txn.rollback_self();
        }
        return OpenDrive::Stop;
    }
    OpenDrive::Finished
}

fn run_open_and_drive<S>(
    store: &S,
    mode: TxnMode,
    command_rx: &mut tokio::sync::mpsc::Receiver<Command>,
    task: WorkerTask,
    respond_to: tokio::sync::oneshot::Sender<Result<WorkerTaskResult>>,
) -> bool
where
    S: KVStore,
{
    let mut txn = match store.begin(mode) {
        Ok(txn) => Some(txn),
        Err(err) => {
            let _ = respond_to.send(Err(err));
            return false;
        }
    };
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let transaction = txn.as_mut().expect("open transaction");
        task(transaction)
    }));
    match caught {
        Err(_) => {
            if let Some(txn) = txn.take() {
                let _ = txn.rollback_self();
            }
            let _ = respond_to.send(Err(Error::TxnClosed));
            false
        }
        Ok(result) => {
            let _ = respond_to.send(Ok(result));
            match drive_open_transaction::<S>(&mut txn, command_rx) {
                OpenDrive::Finished => true,
                OpenDrive::Stop => false,
            }
        }
    }
}

struct ReceiverStream<T> {
    receiver: tokio::sync::mpsc::Receiver<T>,
}

impl<T> Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.receiver).poll_recv(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct RollbackCountingStore(Arc<AtomicUsize>);

    struct RollbackCountingTransaction(Arc<AtomicUsize>);

    impl<'a> KVTransaction<'a> for RollbackCountingTransaction {
        fn id(&self) -> crate::types::TxnId {
            crate::types::TxnId(1)
        }
        fn mode(&self) -> TxnMode {
            TxnMode::ReadWrite
        }
        fn get(&mut self, _key: &Key) -> Result<Option<Value>> {
            Ok(None)
        }
        fn put(&mut self, _key: Key, _value: Value) -> Result<()> {
            Ok(())
        }
        fn delete(&mut self, _key: Key) -> Result<()> {
            Ok(())
        }
        fn scan_prefix(
            &mut self,
            _prefix: &[u8],
        ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
            Ok(Box::new(std::iter::empty()))
        }
        fn scan_range(
            &mut self,
            _start: &[u8],
            _end: &[u8],
        ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
            Ok(Box::new(std::iter::empty()))
        }
        fn commit_self(self) -> Result<()> {
            panic!("failed worker task must not commit")
        }
        fn rollback_self(self) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    impl<'a> crate::txn::TxnManager<'a, RollbackCountingTransaction> for RollbackCountingStore {
        fn begin(&'a self, mode: TxnMode) -> Result<RollbackCountingTransaction> {
            KVStore::begin(self, mode)
        }
        fn commit(&'a self, txn: RollbackCountingTransaction) -> Result<()> {
            txn.commit_self()
        }
        fn rollback(&'a self, txn: RollbackCountingTransaction) -> Result<()> {
            txn.rollback_self()
        }
    }

    impl KVStore for RollbackCountingStore {
        type Transaction<'a> = RollbackCountingTransaction;
        type Manager<'a> = Self;

        fn txn_manager(&self) -> Self::Manager<'_> {
            Self(Arc::clone(&self.0))
        }
        fn begin(&self, _mode: TxnMode) -> Result<Self::Transaction<'_>> {
            Ok(RollbackCountingTransaction(Arc::clone(&self.0)))
        }
    }

    #[tokio::test]
    async fn async_begin_with_mode_opens_the_requested_transaction_mode() {
        let store =
            AsyncKVStoreAdapter::with_mode(crate::kv::memory::MemoryKV::new(), TxnMode::ReadWrite);
        let mut txn = store
            .begin_async_with_mode(TxnMode::ReadOnly)
            .await
            .expect("read-only transaction");
        let result = txn
            .async_worker_task(Box::new(|raw| Box::new(raw.mode())))
            .await
            .expect("worker task")
            .downcast::<TxnMode>()
            .unwrap_or_else(|_| panic!("transaction mode response type"));
        assert_eq!(*result, TxnMode::ReadOnly);
        txn.async_rollback().await.expect("rollback");
    }

    #[tokio::test]
    async fn worker_task_panic_closes_transaction_and_rolls_back_once() {
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(RollbackCountingStore(Arc::clone(&rollbacks)));
        let (commands, receiver) = tokio::sync::mpsc::channel(1);
        let (ready, started) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            run_worker(store, TxnMode::ReadWrite, receiver, ready)
        });
        started.await.unwrap().unwrap();
        let mut adapter = AsyncKVTransactionAdapter::new(commands);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            adapter.async_worker_task(Box::new(|_| panic!("controlled worker task failure"))),
        )
        .await
        .expect("worker task must report closure");
        assert!(matches!(result, Err(Error::TxnClosed)));
        assert!(matches!(
            adapter.async_get(b"key").await,
            Err(Error::TxnClosed)
        ));
        drop(adapter);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .expect("worker must finish");
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
        assert!(outcome.is_ok(), "worker must contain the callback panic");
    }

    #[tokio::test]
    async fn prefix_scan_reports_closed_worker_and_finishes() {
        let (commands, receiver) = tokio::sync::mpsc::channel(1);
        drop(receiver);
        let adapter = AsyncKVTransactionAdapter::new(commands);
        let mut stream = adapter.async_scan_prefix(b"key:");
        assert!(matches!(stream.next().await, Some(Err(Error::TxnClosed))));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn prefix_scan_waits_for_queue_capacity_and_preserves_rows() {
        let (commands, mut receiver) = tokio::sync::mpsc::channel(1);
        let (respond_to, _response) = tokio::sync::oneshot::channel();
        assert!(commands
            .try_send(Command::Get {
                key: b"existing".to_vec(),
                respond_to,
            })
            .is_ok());
        let adapter = AsyncKVTransactionAdapter::new(commands);
        let mut stream = adapter.async_scan_prefix(b"key:");
        assert!(matches!(receiver.recv().await, Some(Command::Get { .. })));
        let Some(Command::ScanPrefix { prefix, sender }) = receiver.recv().await else {
            panic!("expected queued prefix scan");
        };
        assert_eq!(prefix, b"key:");
        sender
            .send(Ok((b"key:1".to_vec(), b"value".to_vec())))
            .await
            .unwrap();
        drop(sender);
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            (b"key:1".to_vec(), b"value".to_vec())
        );
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn reused_worker_keeps_the_same_thread_across_commits() {
        let store = AsyncKVStoreAdapter::new(crate::kv::memory::MemoryKV::new());
        let mut first = store.begin_async().await.expect("first begin");
        let first_id = first
            .async_worker_task(Box::new(|_| Box::new(std::thread::current().id())))
            .await
            .expect("first thread")
            .downcast::<std::thread::ThreadId>()
            .expect("thread id");
        first.async_commit().await.expect("first commit");

        let mut second = store.begin_async().await.expect("second begin");
        let second_id = second
            .async_worker_task(Box::new(|_| Box::new(std::thread::current().id())))
            .await
            .expect("second thread")
            .downcast::<std::thread::ThreadId>()
            .expect("thread id");
        assert_eq!(*first_id, *second_id);
        second.async_rollback().await.expect("second rollback");
    }

    #[tokio::test]
    async fn dropping_the_adapter_waits_until_parked_workers_release_the_store() {
        let store = Arc::new(crate::kv::memory::MemoryKV::new());
        let weak = Arc::downgrade(&store);
        let adapter = AsyncKVStoreAdapter::from_arc_with_release_delay(
            store,
            TxnMode::ReadWrite,
            std::time::Duration::from_millis(200),
        );
        let txn = adapter.begin_async().await.expect("begin");
        txn.async_commit().await.expect("commit");
        let started = std::time::Instant::now();
        drop(adapter);
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(150),
            "drop returned before the parked worker released the store"
        );
        assert!(
            weak.upgrade().is_none(),
            "a parked worker still held the store"
        );
    }

    #[tokio::test]
    async fn dropping_the_adapter_leaves_an_open_transaction_running() {
        let adapter = AsyncKVStoreAdapter::new(crate::kv::memory::MemoryKV::new());
        let txn = adapter.begin_async().await.expect("begin");
        let started = std::time::Instant::now();
        drop(adapter);
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "drop waited for a transaction that is still open"
        );
        txn.async_rollback().await.expect("rollback");
    }

    #[tokio::test]
    async fn recycled_worker_sees_both_committed_puts() {
        let store = AsyncKVStoreAdapter::new(crate::kv::memory::MemoryKV::new());
        let mut first = store
            .begin_async_with_mode(TxnMode::ReadWrite)
            .await
            .expect("first begin");
        first.async_put(b"a", b"1").await.expect("put a");
        first.async_commit().await.expect("commit a");

        let mut second = store
            .begin_async_with_mode(TxnMode::ReadWrite)
            .await
            .expect("second begin");
        second.async_put(b"b", b"2").await.expect("put b");
        second.async_commit().await.expect("commit b");

        let reader = store
            .begin_async_with_mode(TxnMode::ReadOnly)
            .await
            .expect("read");
        assert_eq!(
            reader.async_get(b"a").await.expect("get a").as_deref(),
            Some(b"1".as_slice())
        );
        assert_eq!(
            reader.async_get(b"b").await.expect("get b").as_deref(),
            Some(b"2".as_slice())
        );
        reader.async_rollback().await.expect("rollback");
    }

    #[tokio::test]
    async fn dropped_transaction_is_not_recycled_with_its_writes() {
        let store = AsyncKVStoreAdapter::new(crate::kv::memory::MemoryKV::new());
        let mut txn = store.begin_async().await.expect("begin");
        txn.async_put(b"a", b"hidden").await.expect("put");
        drop(txn);

        let reader = store
            .begin_async_with_mode(TxnMode::ReadOnly)
            .await
            .expect("next");
        assert_eq!(reader.async_get(b"a").await.expect("get"), None);
        reader.async_rollback().await.expect("rollback");
    }

    #[tokio::test]
    async fn recycle_during_open_transaction_rolls_back_once_and_exits() {
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(RollbackCountingStore(Arc::clone(&rollbacks)));
        let (commands, receiver) = tokio::sync::mpsc::channel(32);
        let (ready, started) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            run_worker(store, TxnMode::ReadWrite, receiver, ready)
        });
        started.await.unwrap().unwrap();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        commands
            .send(Command::Recycle {
                mode: TxnMode::ReadOnly,
                ready: ready_tx,
            })
            .await
            .unwrap();
        assert!(matches!(ready_rx.await.unwrap(), Err(Error::TxnClosed)));
        drop(commands);
        tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .expect("worker exits")
            .expect("worker");
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn idle_worker_exits_on_a_non_recycle_command() {
        let store = Arc::new(crate::kv::memory::MemoryKV::new());
        let (commands, receiver) = tokio::sync::mpsc::channel(32);
        let (ready, started) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            run_worker(store, TxnMode::ReadWrite, receiver, ready)
        });
        started.await.unwrap().unwrap();
        let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
        commands
            .send(Command::Commit {
                respond_to: commit_tx,
            })
            .await
            .unwrap();
        commit_rx.await.unwrap().unwrap();
        let (get_tx, get_rx) = tokio::sync::oneshot::channel();
        commands
            .send(Command::Get {
                key: b"a".to_vec(),
                respond_to: get_tx,
            })
            .await
            .unwrap();
        assert!(get_rx.await.is_err());
        drop(commands);
        tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .expect("worker exits")
            .expect("worker");
    }

    #[tokio::test]
    async fn autocommit_reuses_one_thread_and_persists_only_commits() {
        let store = AsyncKVStoreAdapter::new(crate::kv::memory::MemoryKV::new());
        let first = store
            .autocommit_worker_task(
                TxnMode::ReadWrite,
                Box::new(|txn| {
                    txn.put(b"a".to_vec(), b"1".to_vec()).expect("put");
                    (WorkerFinish::Commit, Box::new(std::thread::current().id()))
                }),
            )
            .await
            .expect("commit autocommit");
        let first_id = first
            .downcast::<std::thread::ThreadId>()
            .expect("thread id");
        let second = store
            .autocommit_worker_task(
                TxnMode::ReadWrite,
                Box::new(|txn| {
                    txn.put(b"b".to_vec(), b"2".to_vec()).expect("put");
                    (
                        WorkerFinish::Rollback,
                        Box::new(std::thread::current().id()),
                    )
                }),
            )
            .await
            .expect("rollback autocommit");
        let second_id = second
            .downcast::<std::thread::ThreadId>()
            .expect("thread id");
        assert_eq!(*first_id, *second_id);

        let reader = store
            .begin_async_with_mode(TxnMode::ReadOnly)
            .await
            .expect("read");
        assert_eq!(
            reader.async_get(b"a").await.expect("get a").as_deref(),
            Some(b"1".as_slice())
        );
        assert_eq!(reader.async_get(b"b").await.expect("get b"), None);
        reader.async_rollback().await.expect("rollback");
    }

    #[tokio::test]
    async fn open_and_run_keeps_writes_until_rollback_and_reuses_the_worker() {
        let store = AsyncKVStoreAdapter::new(crate::kv::memory::MemoryKV::new());
        let (txn, first) = store
            .open_and_run_worker_task(
                TxnMode::ReadWrite,
                Box::new(|txn| {
                    txn.put(b"a".to_vec(), b"1".to_vec()).expect("put");
                    Box::new(std::thread::current().id())
                }),
            )
            .await
            .expect("open");
        let first_id = first
            .downcast::<std::thread::ThreadId>()
            .expect("thread id");
        assert_eq!(
            txn.async_get(b"a").await.expect("get a").as_deref(),
            Some(b"1".as_slice())
        );
        let reader = store
            .begin_async_with_mode(TxnMode::ReadOnly)
            .await
            .expect("concurrent read");
        assert_eq!(reader.async_get(b"a").await.expect("hidden get"), None);
        reader.async_rollback().await.expect("reader rollback");
        txn.async_rollback().await.expect("rollback a");

        let (txn, second) = store
            .open_and_run_worker_task(
                TxnMode::ReadWrite,
                Box::new(|txn| {
                    txn.put(b"b".to_vec(), b"2".to_vec()).expect("put");
                    Box::new(std::thread::current().id())
                }),
            )
            .await
            .expect("second open");
        let second_id = second
            .downcast::<std::thread::ThreadId>()
            .expect("thread id");
        assert_eq!(*first_id, *second_id);
        txn.async_commit().await.expect("commit b");

        let reader = store
            .begin_async_with_mode(TxnMode::ReadOnly)
            .await
            .expect("read");
        assert_eq!(reader.async_get(b"a").await.expect("get a"), None);
        assert_eq!(
            reader.async_get(b"b").await.expect("get b").as_deref(),
            Some(b"2".as_slice())
        );
        reader.async_rollback().await.expect("rollback");
    }

    #[tokio::test]
    async fn open_and_run_panic_rolls_back_once() {
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let store = AsyncKVStoreAdapter::new(RollbackCountingStore(Arc::clone(&rollbacks)));
        let result = store
            .open_and_run_worker_task(
                TxnMode::ReadWrite,
                Box::new(|_| panic!("open-and-run task")),
            )
            .await;
        assert!(result.is_err());
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn open_and_run_during_open_transaction_is_fatal() {
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(RollbackCountingStore(Arc::clone(&rollbacks)));
        let (commands, receiver) = tokio::sync::mpsc::channel(4);
        let worker = tokio::task::spawn_blocking(move || run_worker_parked(store, receiver));
        let (respond_to, response) = tokio::sync::oneshot::channel();
        commands
            .send(Command::OpenAndRun {
                mode: TxnMode::ReadWrite,
                task: Box::new(|_| Box::new(())),
                respond_to,
            })
            .await
            .unwrap();
        response.await.unwrap().unwrap();
        let (respond_to, response) = tokio::sync::oneshot::channel();
        commands
            .send(Command::OpenAndRun {
                mode: TxnMode::ReadWrite,
                task: Box::new(|_| Box::new(())),
                respond_to,
            })
            .await
            .unwrap();
        assert!(matches!(response.await.unwrap(), Err(Error::TxnClosed)));
        drop(commands);
        tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .expect("worker exits")
            .expect("worker");
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }
}
