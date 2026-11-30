//! One lazy renewal worker per journal connection, shared by its clones.
use super::*;
use std::collections::BTreeMap;
use std::sync::{
    Weak,
    atomic::{AtomicU64, Ordering},
    mpsc::{self, Receiver, Sender},
};
use std::time::Instant;

#[derive(Clone)]
pub(super) struct LeaseProof {
    scope: String,
    key: String,
    resource: String,
    generation: i64,
    token: i64,
}

impl From<&WorkLease> for LeaseProof {
    fn from(lease: &WorkLease) -> Self {
        Self {
            scope: lease.scope.clone(),
            key: lease.work.key.clone(),
            resource: lease.work.resource.clone(),
            generation: lease.generation,
            token: lease.token,
        }
    }
}

enum Command {
    Start(u64, LeaseProof),
    Stop(u64),
    #[cfg(test)]
    Barrier(Sender<usize>),
}

#[derive(Clone)]
struct Settings {
    cadence: Duration,
    lease_ms: i64,
    #[cfg(test)]
    events: Option<Sender<Event>>,
}

pub(super) struct RenewalService {
    connection: Weak<Mutex<Connection>>,
    sender: Mutex<Option<Sender<Command>>>,
    next_id: AtomicU64,
    settings: Settings,
}

pub(super) struct Registration {
    sender: Sender<Command>,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _ = self.sender.send(Command::Stop(self.id));
    }
}

impl RenewalService {
    pub(super) fn new(connection: Weak<Mutex<Connection>>) -> Self {
        Self {
            connection,
            sender: Mutex::new(None),
            next_id: AtomicU64::new(0),
            settings: Settings {
                cadence: Duration::from_secs(10),
                lease_ms: 120_000,
                #[cfg(test)]
                events: None,
            },
        }
    }

    fn sender(&self) -> Result<Sender<Command>> {
        let mut sender = self
            .sender
            .lock()
            .map_err(|_| anyhow::anyhow!("lease renewal service poisoned"))?;
        if sender.is_none() {
            let (new_sender, receiver) = mpsc::channel();
            let connection = self.connection.clone();
            let settings = self.settings.clone();
            std::thread::Builder::new()
                .name("berrykeep-sync-lease-renewal".into())
                .spawn(move || run(connection, receiver, settings))
                .context("starting shared lease renewal worker")?;
            *sender = Some(new_sender);
        }
        Ok(sender.as_ref().expect("initialized renewal sender").clone())
    }

    pub(super) fn register(&self, lease: &WorkLease) -> Result<Registration> {
        let sender = self.sender()?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        sender
            .send(Command::Start(id, LeaseProof::from(lease)))
            .context("lease renewal worker stopped")?;
        Ok(Registration { sender, id })
    }
}

fn run(connection: Weak<Mutex<Connection>>, receiver: Receiver<Command>, settings: Settings) {
    #[cfg(test)]
    settings.emit(Event::Started);
    let mut active = BTreeMap::<u64, LeaseProof>::new();
    let mut deadline = None;
    let mut announced_idle = false;
    loop {
        if active.is_empty() {
            deadline = None;
            if !announced_idle {
                #[cfg(test)]
                settings.emit(Event::Idle);
                announced_idle = true;
            }
        } else {
            announced_idle = false;
            let next = deadline.get_or_insert_with(|| Instant::now() + settings.cadence);
            // Check before recv: an always-nonempty channel must not starve renewal.
            if Instant::now() >= *next {
                if !renew_active(&connection, &mut active, &settings) {
                    return;
                }
                deadline = Some(Instant::now() + settings.cadence);
                continue;
            }
        }
        let command = match deadline {
            Some(next) => {
                match receiver.recv_timeout(next.saturating_duration_since(Instant::now())) {
                    Ok(command) => command,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                }
            }
            None => match receiver.recv() {
                Ok(command) => command,
                Err(_) => return,
            },
        };
        match command {
            Command::Start(id, proof) => {
                active.insert(id, proof);
            }
            Command::Stop(id) => {
                active.remove(&id);
                #[cfg(test)]
                settings.emit(Event::Stopped);
            }
            #[cfg(test)]
            Command::Barrier(acknowledge) => {
                let _ = acknowledge.send(active.len());
            }
        }
    }
}

fn renew_active(
    connection: &Weak<Mutex<Connection>>,
    active: &mut BTreeMap<u64, LeaseProof>,
    settings: &Settings,
) -> bool {
    let Some(connection) = connection.upgrade() else {
        return false;
    };
    let Ok(mut connection) = connection.lock() else {
        tracing::warn!("sync work connection poisoned; lease renewal stopped");
        return false;
    };
    #[cfg(test)]
    let mut renewed = Vec::new();
    active.retain(|_, proof| {
        match renew_connection(&mut connection, proof, now_ms(), settings.lease_ms) {
            Ok(true) => {
                #[cfg(test)]
                renewed.push(proof.key.clone());
                true
            }
            Ok(false) => false,
            Err(error) => {
                tracing::warn!("sync work lease renewal will retry: {error:#}");
                #[cfg(test)]
                settings.emit(Event::Failed);
                true
            }
        }
    });
    #[cfg(test)]
    settings.emit(Event::Renewed(renewed));
    // Neither this guard nor the upgraded connection survives into a blocking recv.
    true
}

pub(super) fn renew_connection(
    connection: &mut Connection,
    proof: &LeaseProof,
    now: i64,
    lease_ms: i64,
) -> Result<bool> {
    anyhow::ensure!(lease_ms > 0, "sync work lease must be positive");
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // A superseded/cancelled work row does not stop its original side effect.
    // Keep the exact resource owner alive until its execution registration drops.
    let renewed = tx.execute("UPDATE sync_work_resources SET lease_until=?6 WHERE resource=?1 AND scope=?2 AND key=?3 AND generation=?4 AND token=?5", params![proof.resource,proof.scope,proof.key,proof.generation,proof.token,now.saturating_add(lease_ms)])? == 1;
    if renewed {
        tx.execute("UPDATE sync_work SET lease_until=?5 WHERE scope=?1 AND key=?2 AND generation=?3 AND token=?4 AND state='running'",params![proof.scope,proof.key,proof.generation,proof.token,now.saturating_add(lease_ms)])?;
        postpone_resource(&tx, &proof.resource)?;
    }
    tx.commit()?;
    Ok(renewed)
}

#[cfg(test)]
#[derive(Debug)]
enum Event {
    Started,
    Idle,
    Stopped,
    Failed,
    Renewed(Vec<String>),
}

#[cfg(test)]
impl Settings {
    fn emit(&self, event: Event) {
        if let Some(events) = self.events.as_ref() {
            let _ = events.send(event);
        }
    }
}

#[cfg(test)]
impl RenewalService {
    fn for_test(connection: Weak<Mutex<Connection>>) -> (Self, Receiver<Event>) {
        let (sender, receiver) = mpsc::channel();
        let mut service = Self::new(connection);
        service.settings.cadence = Duration::from_millis(10);
        service.settings.lease_ms = 500;
        service.settings.events = Some(sender);
        (service, receiver)
    }

    fn barrier(&self) -> Result<usize> {
        let (sender, receiver) = mpsc::channel();
        self.sender()?.send(Command::Barrier(sender))?;
        Ok(receiver.recv_timeout(Duration::from_secs(3))?)
    }
}

#[cfg(test)]
mod tests;
