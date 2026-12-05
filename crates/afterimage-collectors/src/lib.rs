//! Async process collection and normalized lifecycle event generation.

pub mod file_activity;
pub mod network;

use afterimage_core::{ProcessEvent, ProcessSnapshot};
use afterimage_platform::SysinfoProcessSource;
use std::{
    collections::HashMap,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::mpsc, task::JoinError, time};
use tokio_util::sync::CancellationToken;

/// Default interval between process inventory refreshes.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Errors returned by the asynchronous process collector.
#[derive(Debug)]
pub enum CollectorError {
    /// The operating system process inventory could not be initialized.
    PlatformInitialization(String),
    /// The blocking operating-system query task failed.
    QueryTask(JoinError),
}

impl std::fmt::Display for CollectorError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PlatformInitialization(error) => write!(
                formatter,
                "process discovery initialization failed: {error}"
            ),
            Self::QueryTask(error) => write!(formatter, "process query task failed: {error}"),
        }
    }
}

impl std::error::Error for CollectorError {}

/// Polls process state off the async executor and publishes lifecycle events.
pub struct ProcessCollector {
    source: Option<SysinfoProcessSource>,
    previous: HashMap<u32, ProcessSnapshot>,
    poll_interval: Duration,
}

impl ProcessCollector {
    /// Creates a collector polling at the supplied interval.
    pub fn new(poll_interval: Duration) -> Result<Self, CollectorError> {
        let source = SysinfoProcessSource::new().map_err(CollectorError::PlatformInitialization)?;
        Ok(Self {
            source: Some(source),
            previous: HashMap::new(),
            poll_interval: poll_interval.max(Duration::from_millis(100)),
        })
    }

    /// Runs until cancelled or the receiver is dropped. A system query already in progress is joined before return.
    pub async fn run(
        mut self,
        sender: mpsc::Sender<ProcessEvent>,
        cancellation: CancellationToken,
    ) -> Result<(), CollectorError> {
        let mut interval = time::interval(self.poll_interval);
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                _ = interval.tick() => {}
            }

            let mut source = self
                .source
                .take()
                .expect("process source is restored after each query");
            let mut query = tokio::task::spawn_blocking(move || {
                let snapshot = source.refresh();
                (source, snapshot)
            });
            let (source, snapshot) = tokio::select! {
                _ = cancellation.cancelled() => {
                    let _ = query.await;
                    return Ok(());
                }
                result = &mut query => result.map_err(CollectorError::QueryTask)?,
            };
            self.source = Some(source);

            let observed_at_ms = now_ms();
            for event in diff_processes(&mut self.previous, snapshot, observed_at_ms) {
                tokio::select! {
                    _ = cancellation.cancelled() => return Ok(()),
                    result = sender.send(event) => {
                        if result.is_err() { return Ok(()); }
                    }
                }
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

/// Compares an inventory with the last one, accounting for PID reuse as an exit followed by a start.
pub fn diff_processes(
    previous: &mut HashMap<u32, ProcessSnapshot>,
    current: Vec<ProcessSnapshot>,
    observed_at_ms: u64,
) -> Vec<ProcessEvent> {
    let mut next = HashMap::with_capacity(current.len());
    let mut events = Vec::new();

    for process in current {
        let pid = process.identity.pid;
        match previous.remove(&pid) {
            Some(old) if old.identity == process.identity => {
                events.push(ProcessEvent::Updated {
                    observed_at_ms,
                    process: process.clone(),
                });
            }
            Some(old) => {
                events.push(ProcessEvent::Exited {
                    observed_at_ms,
                    process: old,
                });
                events.push(ProcessEvent::Started {
                    observed_at_ms,
                    process: process.clone(),
                });
            }
            None => events.push(ProcessEvent::Started {
                observed_at_ms,
                process: process.clone(),
            }),
        }
        next.insert(pid, process);
    }

    events.extend(previous.drain().map(|(_, process)| ProcessEvent::Exited {
        observed_at_ms,
        process,
    }));
    *previous = next;
    events.sort_by_key(|event| (event.process().identity.pid, event_rank(event)));
    events
}

fn event_rank(event: &ProcessEvent) -> u8 {
    match event {
        ProcessEvent::Exited { .. } => 0,
        ProcessEvent::Started { .. } => 1,
        ProcessEvent::Updated { .. } => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::{diff_processes, ProcessCollector};
    use afterimage_core::{ProcessAccess, ProcessEvent, ProcessIdentity, ProcessSnapshot};
    use std::{collections::HashMap, time::Duration};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    fn process(pid: u32, start_time: u64) -> ProcessSnapshot {
        ProcessSnapshot {
            identity: ProcessIdentity { pid, start_time },
            parent_pid: Some(1),
            name: format!("p{pid}"),
            executable_path: None,
            cpu_usage_percent: 0.0,
            memory_bytes: 0,
            access: ProcessAccess::Partial,
        }
    }

    #[test]
    fn detects_starts_updates_exits_and_pid_reuse() {
        let mut previous = HashMap::new();
        let first = diff_processes(&mut previous, vec![process(10, 100)], 1);
        assert!(matches!(first.as_slice(), [ProcessEvent::Started { .. }]));

        let same = diff_processes(&mut previous, vec![process(10, 100)], 2);
        assert!(matches!(same.as_slice(), [ProcessEvent::Updated { .. }]));

        let reused = diff_processes(&mut previous, vec![process(10, 101)], 3);
        assert!(matches!(
            reused.as_slice(),
            [ProcessEvent::Exited { .. }, ProcessEvent::Started { .. }]
        ));

        let gone = diff_processes(&mut previous, vec![], 4);
        assert!(matches!(gone.as_slice(), [ProcessEvent::Exited { .. }]));
        assert!(previous.is_empty());
    }

    #[tokio::test]
    async fn cancellation_stops_collection() {
        let (sender, mut receiver) = mpsc::channel(8);
        let cancellation = CancellationToken::new();
        let child = cancellation.clone();
        let task = tokio::spawn(
            ProcessCollector::new(Duration::from_millis(100))
                .unwrap()
                .run(sender, child),
        );
        let _ = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("initial inventory should arrive");
        cancellation.cancel();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("collector should stop")
            .unwrap()
            .unwrap();
    }
}
