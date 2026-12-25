use std::{borrow::Cow, fmt::Display};

use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{Instrument, debug, error, trace};

tokio::task_local! {
    // The tracker of the tasks spawned from the current task, inherited by
    // the tasks it spawns.
    static TASKS: TaskTracker;
    static TORRENT_WORKERS: TaskTracker;
}

/// Include isolated transports in the lifetime of the live torrent
/// as well as in the parent session's task tracker.
pub async fn with_torrent_workers<F: Future>(workers: TaskTracker, fut: F) -> F::Output {
    TORRENT_WORKERS.scope(workers, fut).await
}

/// Capture the caller's transport owner before crossing a task boundary.
pub fn current_torrent_workers() -> Option<TaskTracker> {
    TORRENT_WORKERS.try_with(TaskTracker::clone).ok()
}

/// Runs `fut` so that every task spawned through this module while it runs,
/// and every task those tasks spawn, is tracked by `tasks`.
pub async fn tracked<F: std::future::Future>(tasks: TaskTracker, fut: F) -> F::Output {
    TASKS.scope(tasks, fut).await
}

/// Spawns a future with tracing instrumentation, tracked by `tasks`, as are
/// the tasks it spawns.
#[track_caller]
pub fn spawn_in<E: Display + Send + 'static>(
    tasks: &TaskTracker,
    span: tracing::Span,
    name: impl Into<Cow<'static, str>>,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let fut = instrumented(span, name.into(), fut);
    tasks.spawn(TASKS.scope(tasks.clone(), fut))
}

/// Spawns a future with tracing instrumentation. Within [`tracked`] or a
/// tracked task, the new task is tracked by the same tracker.
#[track_caller]
pub fn spawn<E: Display + Send + 'static>(
    span: tracing::Span,
    name: impl Into<Cow<'static, str>>,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    if let Ok(tasks) = TASKS.try_with(TaskTracker::clone) {
        return spawn_in(&tasks, span, name, fut);
    }
    tokio::task::spawn(instrumented(span, name.into(), fut))
}

fn instrumented<E: Display + Send + 'static>(
    span: tracing::Span,
    name: Cow<'static, str>,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    async move {
        trace!("started");
        tokio::pin!(fut);
        let mut trace_interval = tokio::time::interval(std::time::Duration::from_secs(5));

        loop {
            tokio::select! {
                _ = trace_interval.tick() => {
                    trace!("still running");
                },
                r = &mut fut => {
                    match r {
                        Ok(_) => {
                            trace!("finished");
                        }
                        Err(e) => {
                            error!("{name} finished with error: {:#}", e)
                        }
                    }
                    return;
                }
            }
        }
    }
    .instrument(span)
}

async fn with_cancel<E: Display + Send + 'static>(
    cancellation_token: CancellationToken,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> Result<(), E> {
    tokio::select! {
        _ = cancellation_token.cancelled() => {
            debug!("task cancelled");
            Ok(())
        },
        r = fut => match r {
            // A task running when its token was cancelled can fail on what
            // the cancellation took away, which is not worth reporting.
            Err(e) if cancellation_token.is_cancelled() => {
                debug!("task cancelled, ending with: {e:#}");
                Ok(())
            }
            r => r,
        }
    }
}

#[track_caller]
pub fn spawn_with_cancel<E: Display + Send + 'static>(
    span: tracing::Span,
    name: impl Into<Cow<'static, str>>,
    cancellation_token: CancellationToken,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    spawn(span, name, with_cancel(cancellation_token, fut))
}

/// Like [`spawn_with_cancel`], tracked by `tasks`.
#[track_caller]
pub fn spawn_with_cancel_in<E: Display + Send + 'static>(
    tasks: &TaskTracker,
    span: tracing::Span,
    name: impl Into<Cow<'static, str>>,
    cancellation_token: CancellationToken,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    spawn_in(tasks, span, name, with_cancel(cancellation_token, fut))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn tasks_spawned_in_a_tracked_scope_and_their_children_are_tracked() {
        let tasks = TaskTracker::new();
        let token = CancellationToken::new();
        tracked(tasks.clone(), async {
            let token = token.clone();
            spawn(debug_span(), "parent", async move {
                spawn_with_cancel(
                    debug_span(),
                    "child",
                    token,
                    std::future::pending::<Result<(), std::convert::Infallible>>(),
                )
                .await
                .ok();
                Ok::<(), std::convert::Infallible>(())
            });
        })
        .await;
        // The scope spawned the parent, and the parent the child.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(tasks.len(), 2);
        tasks.close();
        token.cancel();
        tokio::time::timeout(Duration::from_secs(5), tasks.wait())
            .await
            .expect("canceling ends every tracked task");
        assert!(tasks.is_empty());
    }

    #[tokio::test]
    async fn tasks_outside_a_tracked_scope_stay_untracked() {
        let tasks = TaskTracker::new();
        let token = CancellationToken::new();
        let untracked = spawn_with_cancel(
            debug_span(),
            "untracked",
            token.clone(),
            std::future::pending::<Result<(), std::convert::Infallible>>(),
        );
        tracked(tasks.clone(), async {}).await;
        assert!(tasks.is_empty());
        token.cancel();
        untracked.await.ok();
    }

    #[tokio::test]
    async fn a_failure_is_reported_only_while_not_cancelled() {
        let token = CancellationToken::new();
        let failing = || async { Err::<(), &str>("failed") };
        assert_eq!(with_cancel(token.clone(), failing()).await, Err("failed"));
        token.cancel();
        // Either branch of the select can run first.
        for _ in 0..64 {
            assert_eq!(with_cancel(token.clone(), failing()).await, Ok(()));
        }
    }

    fn debug_span() -> tracing::Span {
        tracing::debug_span!("test")
    }
}

type LookupResult = std::io::Result<Vec<std::net::IpAddr>>;
type LookupFuture = std::pin::Pin<Box<dyn Future<Output = LookupResult> + Send>>;
struct Resolver(Box<dyn Fn(String) -> LookupFuture + Send + Sync>);

impl std::fmt::Debug for Resolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("network resolver")
    }
}

/// A session-wide admission barrier for application-managed network changes.
/// A new gate starts closed. Use [`Self::generation`] for the initial revision.
/// On a network change, call [`Self::close`], then [`Self::wait_drained`] before
/// acknowledging suspension. Once the network is approved, pass the revision
/// returned by `close` to [`Self::open`]. A newer close invalidates that revision.
#[derive(Default, Debug)]
pub struct NetworkGate {
    policy: std::sync::Arc<AdmissionPolicy>,
    shutdown: CancellationToken,
}

#[derive(Default, Debug)]
struct AdmissionPolicy {
    generation: std::sync::atomic::AtomicU64,
    active: std::sync::atomic::AtomicUsize,
    resolver: std::sync::OnceLock<Resolver>,
    opened: tokio::sync::Notify,
    closed: tokio::sync::Notify,
    transports: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>>,
    drained: tokio::sync::Notify,
}

struct PollGuard<'a>(&'a AdmissionPolicy);
impl Drop for PollGuard<'_> {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering::SeqCst;
        if self.0.active.fetch_sub(1, SeqCst) == 1 && self.0.generation.load(SeqCst) & 1 == 0 {
            self.0.drained.notify_waiters();
        }
    }
}

impl NetworkGate {
    /// Share admission decisions and limits, but let a session cancel its
    /// own transports without revoking another session's permission.
    pub fn for_session(&self, shutdown: CancellationToken) -> Self {
        Self {
            policy: self.policy.clone(),
            shutdown,
        }
    }

    /// Install the approved network's resolver before starting the session.
    /// Dropping its future must cancel the lookup. Gated hostnames never
    /// fall back to a blocking process-wide resolver.
    pub fn set_resolver<F>(&self, resolve: impl Fn(String) -> F + Send + Sync + 'static) -> bool
    where
        F: Future<Output = LookupResult> + Send + 'static,
    {
        self.policy
            .resolver
            .set(Resolver(Box::new(move |name| Box::pin(resolve(name)))))
            .is_ok()
    }

    pub async fn resolve(
        &self,
        host: &str,
        port: u16,
    ) -> std::io::Result<Vec<std::net::SocketAddr>> {
        use std::{
            io,
            net::{IpAddr, SocketAddr},
            time::Duration,
        };
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        let resolver = self
            .policy
            .resolver
            .get()
            .ok_or(io::ErrorKind::Unsupported)?;
        let addresses = tokio::time::timeout(Duration::from_secs(5), (resolver.0)(host.to_owned()))
            .await
            .map_err(|_| io::ErrorKind::TimedOut)??;
        if addresses.is_empty() {
            return Err(io::ErrorKind::NotFound.into());
        }
        Ok(addresses
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect())
    }

    /// Block new polls immediately and return a fresh revision, even if already closed.
    pub fn close(&self) -> u64 {
        use std::sync::atomic::Ordering::SeqCst;
        let previous = self
            .policy
            .generation
            .update(SeqCst, SeqCst, |n| (n & !1) + 2);
        self.policy.closed.notify_waiters();
        (previous & !1) + 2
    }

    /// Return the current revision, including its admission state.
    pub fn generation(&self) -> u64 {
        self.policy
            .generation
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Check whether the revision still matches the current admission state.
    pub fn current(&self, revision: u64) -> bool {
        self.generation() == revision
    }

    /// Allow polls if the revision still matches. Return false for a stale revision.
    pub fn open(&self, revision: u64) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        if self
            .policy
            .generation
            .compare_exchange(revision, revision | 1, SeqCst, SeqCst)
            .is_err()
        {
            return false;
        }
        self.policy.opened.notify_waiters();
        true
    }

    /// Wait for active polls and isolated transports to finish. Keep admission
    /// closed while waiting. Suspended workers can resume when the gate opens.
    pub async fn wait_drained(&self) {
        loop {
            let done = self.policy.drained.notified();
            if self.policy.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                return;
            }
            done.await;
        }
    }

    /// Hyper connections and blocking resolver jobs can outlive the poll
    /// that started them. In gated sessions, give these operations a bounded
    /// set of private runtimes. Closing interrupts each request and dropping
    /// its runtime joins its drivers and any uncancellable OS lookup before
    /// releasing the drain guard. Dropping the caller also cancels the job.
    pub async fn transport<T: Send + 'static>(
        gate: Option<&std::sync::Arc<Self>>,
        work: impl std::future::Future<Output = T> + Send + 'static,
    ) -> std::io::Result<T> {
        use std::{io, sync::atomic::Ordering::SeqCst};
        let Some(gate) = gate.cloned() else {
            return Ok(work.await);
        };
        let revision = gate.generation();
        let slots = gate
            .policy
            .transports
            .get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(8)));
        // Tracker streams may stop being polled indefinitely. Do not let
        // queued semaphore waiters reserve capacity before they can use it.
        let slot = loop {
            if gate.shutdown.is_cancelled() || !gate.current(revision) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            if let Ok(slot) = slots.clone().try_acquire_owned() {
                break slot;
            }
            tokio::select! {
                _ = gate.shutdown.cancelled() => return Err(io::ErrorKind::Interrupted.into()),
                _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            }
        };
        // A completed magnet task can retain a peer stream in its result.
        // Shutdown must interrupt its driver even if nobody polls that stream.
        let cancelled = gate.shutdown.child_token();
        let _cancel = cancelled.clone().drop_guard();
        // A canceled caller drops its JoinHandle. Keep the session alive
        // until shutdown of the private runtime actually completes.
        let tracked = TASKS.try_with(TaskTracker::token).ok();
        let owner = TORRENT_WORKERS.try_with(TaskTracker::token).ok();
        tokio::task::spawn_blocking(move || {
            let _tracked = tracked;
            let _owner = owner;
            let _slot = slot;
            gate.policy.active.fetch_add(1, SeqCst);
            let _active = PollGuard(&gate.policy);
            let closed = gate.policy.closed.notified();
            let interrupted = || io::Error::from(io::ErrorKind::Interrupted);
            if revision & 1 == 0 || !gate.current(revision) || cancelled.is_cancelled() {
                return Err(interrupted());
            }
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = closed => Err(interrupted()),
                    _ = cancelled.cancelled() => Err(interrupted()),
                    value = work => Ok(value),
                }
            })
        })
        .await
        .map_err(io::Error::other)?
    }

    /// Poll the worker only while admission is open, or unconditionally without a gate.
    pub fn run<F: std::future::Future>(
        gate: Option<std::sync::Arc<Self>>,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> {
        // Keep large network buffers off the caller's stack when wrapping workers.
        let mut future = Box::pin(future);
        async move {
            use std::{sync::atomic::Ordering::SeqCst, task::Poll};
            let Some(gate) = gate else {
                return future.await;
            };
            loop {
                let opened = gate.policy.opened.notified();
                if gate.policy.generation.load(SeqCst) & 1 == 0 {
                    opened.await;
                    continue;
                }
                let result = std::future::poll_fn(|cx| {
                    gate.policy.active.fetch_add(1, SeqCst);
                    let _guard = PollGuard(&gate.policy);
                    if gate.policy.generation.load(SeqCst) & 1 == 0 {
                        return Poll::Ready(None);
                    }
                    future.as_mut().poll(cx).map(Some)
                })
                .await;
                if let Some(value) = result {
                    return value;
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn stale_generation_cannot_release_suspended_network_work() {
    let gate = std::sync::Arc::new(NetworkGate::default());
    let first = gate.close();
    let second = gate.close();
    assert!(!gate.open(first));
    let work = NetworkGate::run(Some(gate.clone()), async { 42 });
    tokio::pin!(work);
    tokio::select! {
        biased;
        _ = &mut work => panic!("work admitted before approval"),
        _ = std::future::ready(()) => (),
    }
    gate.wait_drained().await;
    assert!(gate.open(second));
    assert_eq!(work.await, 42);
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_waits_for_an_active_poll_and_for_detached_resolver_work() {
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;
    const LIMIT: Duration = Duration::from_secs(5);
    for resolver in [false, true] {
        let gate = Arc::new(NetworkGate::default());
        assert!(gate.open(gate.close()));
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let hold = move || {
            entered.send(()).unwrap();
            wait.recv_timeout(LIMIT).unwrap();
        };
        let worker = gate.clone();
        let tasks = TaskTracker::new();
        let task = tokio::spawn(tracked(tasks.clone(), async move {
            if resolver {
                // Like lookup_host, the OS job can keep running even when
                // its future and the whole requesting task are dropped.
                let _ = NetworkGate::transport(Some(&worker), async move {
                    tokio::task::spawn_blocking(hold).await.unwrap()
                })
                .await;
            } else {
                NetworkGate::run(Some(worker), async move { hold() }).await;
            }
        }));
        timeout(LIMIT, started).await.unwrap().unwrap();
        gate.close();
        tasks.close();
        if resolver {
            task.abort();
            assert!(!tasks.is_empty());
        }
        let drained = gate.wait_drained();
        tokio::pin!(drained);
        tokio::select! {
            biased;
            _ = &mut drained => panic!("suspension acknowledged during active work"),
            _ = std::future::ready(()) => (),
        }
        release.send(()).unwrap();
        timeout(LIMIT, drained).await.unwrap();
        timeout(LIMIT, tasks.wait()).await.unwrap();
        match timeout(LIMIT, task).await.unwrap() {
            Ok(()) => (),
            Err(error) => assert!(resolver && error.is_cancelled()),
        }
    }
}

#[tokio::test]
async fn gated_dns_requires_a_resolver_and_times_out_without_a_network_change() {
    use std::io::ErrorKind;
    let gate = NetworkGate::default();
    assert_eq!(gate.resolve("127.0.0.1", 80).await.unwrap()[0].port(), 80);
    assert_eq!(
        gate.resolve("localhost", 80).await.unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    assert!(gate.set_resolver(|_| std::future::pending()));
    assert_eq!(
        gate.resolve("tracker.invalid", 80)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
}

#[tokio::test]
async fn parked_tracker_waiters_cannot_reserve_transport_slots() {
    let gate = std::sync::Arc::new(NetworkGate::default());
    assert!(gate.open(gate.close()));
    let slots = gate
        .policy
        .transports
        .get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(8)));
    let all = slots.acquire_many(8).await.unwrap();
    let mut waiting = Vec::new();
    for _ in 0..8 {
        let mut request = Box::pin(NetworkGate::transport(Some(&gate), async {}));
        tokio::select! {biased; _ = &mut request => panic!("no slots available"), _ = std::future::ready(()) => {}}
        waiting.push(request);
    }
    drop(all);
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        NetworkGate::transport(Some(&gate), async {}),
    )
    .await
    .unwrap()
    .unwrap();
    drop(waiting);
}
