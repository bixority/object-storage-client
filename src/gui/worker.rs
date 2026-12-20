//! The background worker: runs the reducer's commands on the tokio runtime
//! and reports back as events.
//!
//! Every listing and job is a task with an abort handle. Futures are only
//! ever cancelled inside the runtime (never dropped on the UI thread), so the
//! client's abort-on-drop clean-up of interrupted uploads keeps working, and
//! `Shutdown` waits for that clean-up before it reports `ShutdownDone`.

use super::action::{Command, Event};
use super::display;
use super::location::Location;
use super::model::{
    Batch, DRAIN_TIMEOUT, Failure, JobId, MAX_PLAN_ITEMS, OnExisting, Outcome, PAGE_SIZE, Plan,
    Side,
};
use super::ops::{self, Progress};
use crate::gui::connection::{self, Connection, Discovery, Host, Login, azure, sso};
use crate::upload::drain_pending_aborts;
use crate::{Client, Codec};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle};

#[cfg(test)]
mod tests;

/// Commands queued for the worker before the UI must hold them back.
const COMMAND_CAPACITY: usize = 64;

/// Events queued for the UI. Intermediate progress is disposable when this is
/// full; final progress and every other event apply backpressure instead.
pub(super) const EVENT_CAPACITY: usize = 64;

/// The UI's ends of the worker's channels.
pub(super) struct WorkerHandle {
    pub(super) commands: mpsc::Sender<Command>,
    pub(super) events: mpsc::Receiver<Event>,
}

/// Wakes the UI after each event.
pub(super) type Repaint = Arc<dyn Fn() + Send + Sync>;

/// Builds the client of a connection, with encryption when it is on.
pub(super) type Factory<C> = Box<dyn Fn(&Connection) -> crate::Result<Client<C>> + Send>;

/// Starts the worker on `rt`. Clients are built by `factory` on first use of
/// a connection; `host` is where discovery looks for connections. With
/// `signals`, SIGINT/SIGTERM (Ctrl-C) are reported as [`Event::Interrupted`];
/// tests leave them to the test runner.
pub(super) fn spawn<C: Codec>(
    rt: &Handle,
    factory: Factory<C>,
    host: Host,
    repaint: Repaint,
    signals: bool,
) -> WorkerHandle {
    let (commands, inbox) = mpsc::channel(COMMAND_CAPACITY);
    let (outbox, events) = mpsc::channel(EVENT_CAPACITY);
    let worker = Worker {
        factory,
        host: Arc::new(host),
        clients: HashMap::new(),
        sink: Sink {
            events: outbox,
            repaint,
        },
        listings: [None, None],
        jobs: HashMap::new(),
        discovery: None,
        login: None,
    };
    rt.spawn(worker.run(inbox, signals));
    WorkerHandle { commands, events }
}

/// The source and destination clients of a job.
type Clients<C> = (Arc<Client<C>>, Arc<Client<C>>);

/// Sends events to the UI and wakes it.
#[derive(Clone)]
struct Sink {
    events: mpsc::Sender<Event>,
    repaint: Repaint,
}

impl Sink {
    async fn send(&self, event: Event) {
        if self.events.send(event).await.is_ok() {
            (self.repaint)();
        }
    }

    fn progress(&self, event: Event) {
        use mpsc::error::TrySendError;

        match self.events.try_send(event) {
            Ok(()) => (self.repaint)(),
            Err(TrySendError::Full(_) | TrySendError::Closed(_)) => {}
        }
    }
}

/// The least time between two progress events of a job, the last one aside.
const PROGRESS_INTERVAL: Duration = Duration::from_millis(50);

/// Lets one event through per interval, so a job of a million items does not
/// queue a million progress events. Shared by the concurrent items of a job.
struct Throttle {
    start: Instant,
    interval: Duration,
    /// Milliseconds after `start` of the last event let through; `NEVER`
    /// before the first.
    last: AtomicU64,
}

impl Throttle {
    const NEVER: u64 = u64::MAX;

    fn new(interval: Duration) -> Self {
        Self {
            start: Instant::now(),
            interval,
            last: AtomicU64::new(Self::NEVER),
        }
    }

    /// Whether to send an event now. `last_one` (the final count) always is.
    fn due(&self, last_one: bool) -> bool {
        let now = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX - 1);
        let before = self.last.load(Ordering::Relaxed);
        let interval = u64::try_from(self.interval.as_millis()).unwrap_or(u64::MAX);
        let elapsed = before == Self::NEVER || now.saturating_sub(before) >= interval;
        if last_one {
            self.last.store(now, Ordering::Relaxed);
            return true;
        }
        elapsed
            && self
                .last
                .compare_exchange(before, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }
}

/// A running job: its task, and the supervisor that reports its end.
struct Running {
    task: AbortHandle,
    supervisor: JoinHandle<()>,
}

struct Worker<C: Codec> {
    factory: Factory<C>,
    host: Arc<Host>,
    /// The client of each connection used so far, by connection id, with the
    /// definition it was built from: a changed definition builds a new one.
    clients: HashMap<String, (Arc<Connection>, Arc<Client<C>>)>,
    sink: Sink,
    /// The listing in flight per panel; a new one replaces it.
    listings: [Option<AbortHandle>; 2],
    jobs: HashMap<JobId, Running>,
    /// The scan in flight; a new one replaces it.
    discovery: Option<AbortHandle>,
    /// The login in flight; only one runs at a time.
    login: Option<AbortHandle>,
}

impl<C: Codec> Worker<C> {
    async fn run(mut self, mut inbox: mpsc::Receiver<Command>, signals: bool) {
        let interrupted = interrupted(signals);
        tokio::pin!(interrupted);
        let mut signalled = false;
        loop {
            tokio::select! {
                command = inbox.recv() => match command {
                    Some(Command::Shutdown) => {
                        self.shutdown().await;
                        self.sink.send(Event::ShutdownDone).await;
                        return;
                    }
                    Some(command) => self.handle(command).await,
                    // The UI is gone without asking: still clean up.
                    None => {
                        self.shutdown().await;
                        return;
                    }
                },
                () = &mut interrupted, if !signalled => {
                    signalled = true;
                    self.sink.send(Event::Interrupted).await;
                }
            }
        }
    }

    async fn handle(&mut self, command: Command) {
        match command {
            Command::List {
                side,
                seq,
                conn,
                dir,
                token,
            } => self.list(side, seq, &conn, dir, token),
            Command::Plan {
                job,
                batch,
                src_conn,
                dst_conn,
            } => self.plan_job(job, batch, &src_conn, &dst_conn).await,
            Command::Execute {
                job,
                src_conn,
                dst_conn,
                plan,
                on_existing,
            } => {
                self.execute_job(job, &src_conn, &dst_conn, plan, on_existing)
                    .await;
            }
            Command::Abort(job) => {
                if let Some(running) = self.jobs.get(&job) {
                    running.task.abort();
                }
            }
            Command::MakeFolder { side, dir } => {
                let sink = self.sink.clone();
                tokio::spawn(async move {
                    let result = ops::make_folder(dir.as_str()).await;
                    sink.send(Event::FolderMade { side, dir, result }).await;
                });
            }
            Command::Discover => self.discover(),
            Command::Login { conn } => self.log_in(&conn).await,
            Command::CancelLogin => {
                if let Some(login) = self.login.take() {
                    login.abort();
                }
            }
            Command::Shutdown => unreachable!("handled by the run loop"),
        }
    }

    /// Plans `batch` as job `job`; a failed client build is the plan.
    async fn plan_job(
        &mut self,
        job: JobId,
        batch: Batch,
        src_conn: &Arc<Connection>,
        dst_conn: &Arc<Connection>,
    ) {
        match self.pair(src_conn, dst_conn) {
            Ok((src, dst)) => self.start(job, None, async move {
                let plan = ops::plan(&src, &dst, batch, MAX_PLAN_ITEMS).await;
                Event::Planned { job, plan }
            }),
            Err(error) => {
                let plan = Plan::failed(batch.kind, batch.src_dir.display(), error);
                self.sink.send(Event::Planned { job, plan }).await;
            }
        }
    }

    /// Runs `plan` as job `job`; a failed client build ends the job at once.
    async fn execute_job(
        &mut self,
        job: JobId,
        src_conn: &Arc<Connection>,
        dst_conn: &Arc<Connection>,
        mut plan: Plan,
        on_existing: OnExisting,
    ) {
        let (src, dst) = match self.pair(src_conn, dst_conn) {
            Ok(pair) => pair,
            Err(error) => {
                let outcome = Outcome {
                    failures: vec![Failure::job(error)],
                    ..Outcome::default()
                };
                self.sink.send(Event::Finished { job, outcome }).await;
                return;
            }
        };
        let progress = Arc::new(Progress::new(std::mem::take(&mut plan.failures)));
        let counters = Arc::clone(&progress);
        let sink = self.sink.clone();
        let notify_sink = sink.clone();
        let final_progress = Arc::new(Mutex::new(None));
        let final_slot = Arc::clone(&final_progress);
        self.start(job, Some(progress), async move {
            let throttle = Throttle::new(PROGRESS_INTERVAL);
            let notify = move |done: usize, total: usize, current: &str| {
                let last_one = done == total;
                if throttle.due(last_one) {
                    let event = Event::Progress {
                        job,
                        done,
                        total,
                        current: display::text(current),
                    };
                    if last_one {
                        *final_slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(event);
                    } else {
                        notify_sink.progress(event);
                    }
                }
            };
            let outcome = ops::execute(&src, &dst, plan, on_existing, &counters, &notify).await;
            let final_event = final_progress
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(event) = final_event {
                sink.send(event).await;
            }
            Event::Finished { job, outcome }
        });
    }

    /// The client of `conn`, built on first use.
    fn client(&mut self, conn: &Arc<Connection>) -> Result<Arc<Client<C>>, String> {
        // `Arc` equality is a pointer check first: the reducer reuses one
        // `Arc` per definition, so a hit costs no field comparison.
        if let Some((built, client)) = self.clients.get(&conn.id)
            && built == conn
        {
            return Ok(Arc::clone(client));
        }
        let client = Arc::new((self.factory)(conn).map_err(|err| display::error(&err))?);
        self.clients
            .insert(conn.id.clone(), (Arc::clone(conn), Arc::clone(&client)));
        Ok(client)
    }

    /// The source and destination clients; one client twice for one connection.
    fn pair(&mut self, src: &Arc<Connection>, dst: &Arc<Connection>) -> Result<Clients<C>, String> {
        Ok((self.client(src)?, self.client(dst)?))
    }

    /// Lists one page for `side`, replacing that panel's listing in flight.
    fn list(
        &mut self,
        side: Side,
        seq: u64,
        conn: &Arc<Connection>,
        dir: Location,
        token: Option<String>,
    ) {
        if let Some(previous) = self.listings[side.index()].take() {
            previous.abort();
        }
        let first = token.is_none();
        let client = self.client(conn);
        let sink = self.sink.clone();
        let task = tokio::spawn(async move {
            let result = match client {
                Ok(client) => ops::list_page(&client, &dir, token, PAGE_SIZE).await,
                Err(err) => Err(err),
            };
            sink.send(Event::Page {
                side,
                seq,
                first,
                result,
            })
            .await;
        });
        self.listings[side.index()] = Some(task.abort_handle());
    }

    /// Scans for connections, replacing a scan in flight and forgetting the
    /// clients built from the old definitions. Reports what needs no network
    /// first, then adds the Azure accounts.
    fn discover(&mut self) {
        if let Some(previous) = self.discovery.take() {
            previous.abort();
        }
        self.clients.clear();
        let host = Arc::clone(&self.host);
        let sink = self.sink.clone();
        let task = tokio::spawn(async move {
            let scan = tokio::task::spawn_blocking(move || connection::discover(&host)).await;
            let Ok((mut discovery, subscriptions)) = scan else {
                let discovery = Discovery {
                    connections: vec![Connection::local()],
                    notes: vec!["Searching for connections failed".to_owned()],
                };
                sink.send(Event::Connections {
                    discovery,
                    done: true,
                })
                .await;
                return;
            };
            sink.send(Event::Connections {
                discovery: discovery.clone(),
                done: false,
            })
            .await;
            let azure = azure::discover_azure(&subscriptions).await;
            discovery.connections.extend(azure.connections);
            discovery.notes.extend(azure.notes);
            sink.send(Event::Connections {
                discovery,
                done: true,
            })
            .await;
        });
        self.discovery = Some(task.abort_handle());
    }

    /// Runs the device login of `conn`: reports the code to approve, then the
    /// end. The token lands in the cache `aws_profile.rs` re-reads on its next
    /// call, so no client is dropped.
    async fn log_in(&mut self, conn: &Arc<Connection>) {
        let conn_id = conn.id.clone();
        let sink = self.sink.clone();
        let host = Arc::clone(&self.host);
        let busy = self
            .login
            .as_ref()
            .is_some_and(|login| !login.is_finished());
        let login = match &conn.login {
            Some(Login::AwsSso(login)) if !busy => login.clone(),
            _ => {
                let error = if busy {
                    "another login is in progress"
                } else {
                    "this connection has no device login"
                };
                sink.send(Event::LoginDone {
                    conn_id,
                    result: Err(error.to_owned()),
                })
                .await;
                return;
            }
        };
        let task = tokio::spawn(async move {
            let code_id = conn_id.clone();
            let code_sink = sink.clone();
            let result = sso::login(&login, &host, move |user_code, url| async move {
                code_sink
                    .send(Event::LoginCode {
                        conn_id: code_id,
                        user_code,
                        url,
                    })
                    .await;
            })
            .await
            .map_err(|err| display::error(&err));
            sink.send(Event::LoginDone { conn_id, result }).await;
        });
        self.login = Some(task.abort_handle());
    }

    /// Runs `work` as job `id`. A supervisor reports its event, or a
    /// `Finished` built from `progress` when it was aborted or panicked.
    fn start<F>(&mut self, id: JobId, progress: Option<Arc<Progress>>, work: F)
    where
        F: Future<Output = Event> + Send + 'static,
    {
        self.jobs
            .retain(|_, running| !running.supervisor.is_finished());
        let task = tokio::spawn(work);
        let abort = task.abort_handle();
        let sink = self.sink.clone();
        let supervisor = tokio::spawn(async move {
            let event = match task.await {
                Ok(event) => event,
                Err(err) => {
                    let mut outcome =
                        progress.map_or_else(Outcome::default, |progress| progress.outcome());
                    if err.is_cancelled() {
                        outcome.cancelled = true;
                    } else {
                        outcome
                            .failures
                            .push(Failure::job("internal error".to_owned()));
                    }
                    Event::Finished { job: id, outcome }
                }
            };
            sink.send(event).await;
        });
        self.jobs.insert(
            id,
            Running {
                task: abort,
                supervisor,
            },
        );
    }

    /// Aborts everything, waits until the aborted jobs are gone, then for the
    /// clean-up of interrupted uploads; bounded by [`DRAIN_TIMEOUT`].
    async fn shutdown(&mut self) {
        for task in self
            .listings
            .iter_mut()
            .chain([&mut self.discovery, &mut self.login])
            .filter_map(Option::take)
        {
            task.abort();
        }
        let jobs: Vec<Running> = self.jobs.drain().map(|(_, running)| running).collect();
        for running in &jobs {
            running.task.abort();
        }
        let drained = async {
            // A supervisor ends once its job's future has been dropped, which
            // is when an interrupted upload registers its clean-up.
            for running in jobs {
                let _ = running.supervisor.await;
            }
            drain_pending_aborts(DRAIN_TIMEOUT).await;
        };
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, drained).await;
    }
}

/// Resolves on SIGINT or SIGTERM (Ctrl-C elsewhere); never without `signals`
/// or when the handlers cannot be installed.
async fn interrupted(signals: bool) {
    if signals {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            if let (Ok(mut int), Ok(mut term)) = (
                signal(SignalKind::interrupt()),
                signal(SignalKind::terminate()),
            ) {
                tokio::select! {
                    _ = int.recv() => {}
                    _ = term.recv() => {}
                }
                return;
            }
        }
        #[cfg(not(unix))]
        if tokio::signal::ctrl_c().await.is_ok() {
            return;
        }
    }
    std::future::pending::<()>().await;
}
