//! Connects sensor recovery to the daemon: the state it shares with the
//! WebSocket sessions and the event fan-out, the task that steps
//! [`Recovery`], and the thread that reads and writes the pairing file.
//!
//! Nothing here runs unless recovery is enabled.

use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc as std_mpsc};
use std::thread;
use std::time::Duration;

use aa_engine::{EngineCmd, EngineEvent, HandshakeRedo, SessionState};
use aa_registers::{CanRecord, Dest, RegId, UnitId, UnitType};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};
use tracing::{error, info, warn};

use crate::config::Config;
use crate::pairings::{Change, Pairing, PairingFile, Pairings, sensor_hex};
use crate::recovery::{Action, Inputs, Readings, Recovery, Settings};

/// How long a clean shutdown waits for the event fan-out to end.
const DRAIN_ON_SHUTDOWN_LIMIT: Duration = Duration::from_secs(1);
/// How long a clean shutdown waits for the pairing file.
const SAVE_ON_SHUTDOWN_LIMIT: Duration = Duration::from_secs(2);

/// The recovery limits that aren't configurable. Tests shorten them.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryTiming {
    /// How often the recovery task runs. It writes at most one pairing each time.
    pub tick: Duration,
    /// How long a loss has to hold before restoring.
    pub confirm: Duration,
    /// Time between register checks.
    pub check_every: Duration,
    /// How long the CB has to answer a check.
    pub check_timeout: Duration,
    /// When the engine redoes the handshake.
    pub redo: HandshakeRedo,
    /// How long startup waits for the pairing file before running without
    /// recovery. The engine doesn't start until then.
    pub load_limit: Duration,
}

impl Default for RecoveryTiming {
    fn default() -> Self {
        let settings = Settings::new(1, Duration::ZERO);
        Self {
            tick: Duration::from_secs(1),
            confirm: settings.confirm,
            check_every: settings.check_every,
            check_timeout: settings.check_timeout,
            redo: HandshakeRedo::default(),
            load_limit: Duration::from_secs(5),
        }
    }
}

/// What it takes to start recovery.
#[derive(Debug, Clone)]
pub(crate) struct Options {
    path: PathBuf,
    settings: Settings,
    tick: Duration,
    redo: HandshakeRedo,
    load_limit: Duration,
}

impl Options {
    /// `None` when recovery is off.
    pub(crate) fn from_config(config: &Config, timing: RecoveryTiming) -> Option<Self> {
        config.sensor_recovery_enabled.then(|| Self {
            path: config.sensor_recovery_path.clone(),
            settings: Settings {
                confirm: timing.confirm,
                check_every: timing.check_every,
                check_timeout: timing.check_timeout,
                ..Settings::new(
                    config.sensor_recovery_max_attempts,
                    config.sensor_recovery_retry_interval,
                )
            },
            tick: timing.tick,
            redo: timing.redo,
            load_limit: timing.load_limit,
        })
    }
}

#[derive(Debug, Default)]
struct State {
    pairings: Pairings,
    /// Clients' writes that haven't gone out, oldest first, by `msg_id`, with
    /// the pairing if it is one. Clients reuse IDs, so every write is here to
    /// match each flush in queue order.
    waiting: Vec<(String, Option<Pairing>)>,
    /// When a client or recovery last wrote a pairing.
    last_write: Option<Instant>,
    readings: Readings,
    /// Completed dumps.
    dumps: u64,
    synced: bool,
    save_due: bool,
}

impl State {
    /// A client's write has gone out: stop holding it and update the list.
    fn flushed(&mut self, msg_id: &str) {
        let Some(index) = self.waiting.iter().position(|(id, _)| id == msg_id) else {
            return;
        };
        let Some(new) = self.waiting.remove(index).1 else {
            return;
        };
        let old = self
            .pairings
            .as_slice()
            .iter()
            .find(|old| old.key() == new.key())
            .copied();
        let change = self.pairings.apply(new);
        self.last_write = Some(Instant::now());
        self.save_due = true;

        // A removal names the sensor that was there, not the blank ID.
        let sensor = sensor_hex(match (change, old) {
            (Change::Removed, Some(old)) => old.sensor_uid,
            _ => new.sensor_uid,
        });
        let (unit, zone) = (new.unit_id, new.zone);
        match change {
            Change::Learned => info!(%unit, zone, sensor, "sensor pairing learned"),
            Change::Changed => info!(%unit, zone, sensor, "sensor pairing changed"),
            Change::Removed => info!(%unit, zone, sensor, "sensor pairing removed"),
            Change::Nothing => {}
        }
    }
}

/// The shared state. The lock is never held across an await, and every pairing
/// write is sent to the engine while holding it, so clients' writes and
/// recovery's have one order.
#[derive(Debug, Clone, Default)]
pub(crate) struct Tracker(Arc<Mutex<State>>);

impl Tracker {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue a client's write. A pairing is learned once it has gone out, even
    /// if the client's ack timed out first.
    pub(crate) fn queue_write(
        &self,
        permit: mpsc::Permit<'_, EngineCmd>,
        cmd: EngineCmd,
        msg_id: String,
        pairing: Option<Pairing>,
    ) {
        let mut state = self.lock();
        state.waiting.push((msg_id, pairing));
        if pairing.is_some() {
            state.last_write = Some(Instant::now());
        }
        permit.send(cmd);
        drop(state);
    }

    /// Take in an engine event. The fan-out calls this for every one, in order.
    pub(crate) fn on_event(&self, event: &EngineEvent) {
        let mut state = self.lock();
        match event {
            EngineEvent::SessionState(SessionState::Negotiating | SessionState::Resyncing) => {
                state.readings.clear();
                state.synced = false;
            }
            EngineEvent::SessionState(SessionState::LinkDown) => state.synced = false,
            EngineEvent::SessionState(SessionState::Synced) => state.synced = true,
            EngineEvent::Snapshot { dump_records, .. } => {
                state.readings.clear();
                state.readings.apply(dump_records, Instant::now());
                state.dumps += 1;
            }
            EngineEvent::RegistersChanged { records } => {
                state.readings.apply(records, Instant::now());
            }
            EngineEvent::WriteFlushed(ids) => ids.iter().for_each(|id| state.flushed(id)),
            _ => {}
        }
    }

    fn take_due_save(&self) -> Option<Pairings> {
        let mut state = self.lock();
        std::mem::take(&mut state.save_due).then(|| state.pairings.clone())
    }

    /// Send the next thing recovery has to do, if anything, and return it.
    fn send_next(
        &self,
        permit: mpsc::Permit<'_, EngineCmd>,
        recovery: &mut Recovery,
        dump_request_due: &mut bool,
    ) -> Option<EngineCmd> {
        let mut guard = self.lock();
        let state = &mut *guard;
        let now = Instant::now();
        // The second half of a register check. If the session isn't synced, a
        // handshake or resync is asking for everything itself, so it's dropped.
        let cmd = if std::mem::take(dump_request_due) && state.synced {
            write_cmd(dump_request())
        } else {
            let waiting: Vec<Pairing> = state.waiting.iter().filter_map(|(_, p)| *p).collect();
            let action = recovery.step(Inputs {
                now,
                synced: state.synced,
                dumps: state.dumps,
                pairings: &state.pairings,
                readings: &state.readings,
                last_write: state.last_write,
                waiting: &waiting,
            })?;
            match action {
                Action::Write(pairing) => {
                    state.last_write = Some(now);
                    write_cmd(vec![pairing.to_record()])
                }
                Action::AskRegisters => {
                    *dump_request_due = true;
                    write_cmd(reset_request())
                }
                Action::RedoHandshake => EngineCmd::RedoHandshake,
            }
        };
        permit.send(cmd.clone());
        drop(guard);
        Some(cmd)
    }
}

/// Recovery's writes have no `msg_id`, so no client gets an ack for them.
fn write_cmd(records: Vec<CanRecord>) -> EngineCmd {
    EngineCmd::WriteRegisters(records.into_iter().map(|record| (record, None)).collect())
}

const fn request(unit_type: UnitType, reg: u8, data: [u8; 7]) -> CanRecord {
    CanRecord {
        unit_type,
        dest: Dest::ControlBox,
        unit_id: UnitId::ZERO,
        reg: RegId::new(reg),
        data,
    }
}

// The two register requests the engine makes at startup, in separate frames
// here too.

fn reset_request() -> Vec<CanRecord> {
    vec![request(UnitType::AIRCON, 0x06, [0; 7])]
}

fn dump_request() -> Vec<CanRecord> {
    let e08 = UnitType::new(0x08);
    vec![
        request(e08, 0x06, [0; 7]),
        // A fixed token the original tablet sent, not a setting.
        request(e08, 0x02, [0x36, 0, 0, 0, 0, 0, 0]),
    ]
}

/// The thread that owns the pairing file. It's a plain thread because the
/// runtime waits for its blocking tasks on exit, so a stuck disk would keep
/// the daemon from exiting.
struct FileThread {
    lists: std_mpsc::Sender<Pairings>,
    /// Closes when the thread ends.
    done: oneshot::Receiver<()>,
}

impl FileThread {
    /// Start the thread and load the file.
    async fn start(path: PathBuf) -> io::Result<(Self, Pairings)> {
        let (lists, to_save) = std_mpsc::channel::<Pairings>();
        let (loaded_tx, loaded) = oneshot::channel();
        let (done_tx, done) = oneshot::channel();
        thread::Builder::new()
            .name("pairing-file".into())
            .spawn(move || {
                let _done = done_tx;
                let (mut file, pairings) =
                    PairingFile::load_unless(path.clone(), || loaded_tx.is_closed());
                if loaded_tx.send(pairings).is_err() {
                    return;
                }
                for list in to_save {
                    if let Err(err) = file.save(&list) {
                        error!(
                            path = %path.display(),
                            %err,
                            "failed to save sensor pairings, trying again after a client's next pairing write"
                        );
                    }
                }
            })?;
        let pairings = loaded.await.map_err(io::Error::other)?;
        Ok((Self { lists, done }, pairings))
    }
}

/// Recovery with the pairing file loaded, before its task starts.
pub(crate) struct Loaded {
    pub(crate) tracker: Tracker,
    pub(crate) redo: HandshakeRedo,
    settings: Settings,
    tick: Duration,
    file: FileThread,
}

impl Loaded {
    /// Load the saved pairings. `None` if the file thread didn't work or the
    /// load took too long, and the daemon then runs without recovery. Storage
    /// must never stop it controlling the CB.
    pub(crate) async fn load(options: Options) -> Option<Self> {
        let limit = options.load_limit;
        // Giving up drops the receiver, so the thread ends when the load does.
        let started = timeout(limit, FileThread::start(options.path.clone()))
            .await
            .unwrap_or_else(|_| {
                let reason = format!("still loading after {limit:?}");
                Err(io::Error::new(io::ErrorKind::TimedOut, reason))
            });
        let (file, pairings) = match started {
            Ok(started) => started,
            Err(err) => {
                error!(
                    path = %options.path.display(),
                    %err,
                    "can't load sensor pairings, sensor recovery is off"
                );
                return None;
            }
        };
        info!(
            pairings = pairings.as_slice().len(),
            "sensor recovery is on"
        );
        let tracker = Tracker::default();
        tracker.lock().pairings = pairings;
        Some(Self {
            tracker,
            redo: options.redo,
            settings: options.settings,
            tick: options.tick,
            file,
        })
    }

    pub(crate) fn spawn(
        self,
        cmd_tx: mpsc::Sender<EngineCmd>,
        cmd_spy: Option<Arc<tokio::sync::Mutex<Vec<EngineCmd>>>>,
    ) -> Running {
        let task = tokio::spawn(run(
            self.tracker.clone(),
            Recovery::new(self.settings),
            self.tick,
            self.file.lists.clone(),
            cmd_tx,
            cmd_spy,
        ));
        Running {
            tracker: self.tracker,
            file: self.file,
            task,
        }
    }
}

async fn run(
    tracker: Tracker,
    mut recovery: Recovery,
    tick: Duration,
    lists: std_mpsc::Sender<Pairings>,
    cmd_tx: mpsc::Sender<EngineCmd>,
    cmd_spy: Option<Arc<tokio::sync::Mutex<Vec<EngineCmd>>>>,
) {
    // `interval` panics on a zero period. The floor also stops a tiny tick from
    // spinning.
    let mut ticks = interval(tick.max(Duration::from_millis(10)));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut dump_request_due = false;
    loop {
        ticks.tick().await;
        if let Some(list) = tracker.take_due_save() {
            // Only fails if the thread panicked, and that's already printed.
            let _ = lists.send(list);
        }
        // Full, or the engine has stopped. Try again next tick.
        let Ok(permit) = cmd_tx.try_reserve() else {
            continue;
        };
        let sent = tracker.send_next(permit, &mut recovery, &mut dump_request_due);
        if let (Some(cmd), Some(spy)) = (sent, &cmd_spy) {
            spy.lock().await.push(cmd);
        }
    }
}

/// Recovery with its task running.
pub(crate) struct Running {
    tracker: Tracker,
    file: FileThread,
    task: JoinHandle<()>,
}

impl Running {
    /// Stop sending to the engine.
    pub(crate) async fn stop_task(&mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }

    /// Let the fan-out take in the last writes that went out, then save
    /// anything still due, waiting a short while for the disk. Call this once
    /// the engine has stopped, and after [`Self::stop_task`], which lets the
    /// file thread end.
    pub(crate) async fn finish(self, mut fanout: JoinHandle<()>) {
        if timeout(DRAIN_ON_SHUTDOWN_LIMIT, &mut fanout).await.is_err() {
            fanout.abort();
            let _ = fanout.await;
        }
        let FileThread { lists, done } = self.file;
        if let Some(list) = self.tracker.take_due_save() {
            let _ = lists.send(list);
        }
        drop(lists);
        if timeout(SAVE_ON_SHUTDOWN_LIMIT, done).await.is_err() {
            warn!("the sensor pairing file is stuck, stopping without waiting for it");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    const A: [u8; 3] = [0xa1, 0xb2, 0xc3];
    const B: [u8; 3] = [0x0d, 0x0e, 0x0f];

    fn pairing(zone: u8, sensor_uid: [u8; 3]) -> Pairing {
        Pairing {
            unit_id: UnitId::try_new(0x0_ABCDE).unwrap(),
            zone,
            sensor_uid,
        }
    }

    fn queue(tracker: &Tracker, cmd_tx: &mpsc::Sender<EngineCmd>, id: &str, new: Pairing) {
        let permit = cmd_tx.try_reserve().unwrap();
        let cmd = write_cmd(vec![new.to_record()]);
        tracker.queue_write(permit, cmd, id.into(), Some(new));
    }

    fn flush(tracker: &Tracker, ids: &[&str]) {
        let ids = ids.iter().map(ToString::to_string).collect();
        tracker.on_event(&EngineEvent::WriteFlushed(ids));
    }

    fn list(tracker: &Tracker) -> Vec<Pairing> {
        tracker.lock().pairings.as_slice().to_vec()
    }

    #[test]
    fn a_write_is_learned_only_once_it_has_gone_out() {
        let tracker = Tracker::default();
        let (cmd_tx, mut cmd_rx) = mpsc::channel(8);

        queue(&tracker, &cmd_tx, "w1", pairing(1, A));
        assert!(cmd_rx.try_recv().is_ok());
        assert_eq!(list(&tracker), []);
        assert!(tracker.lock().last_write.is_some());
        assert_eq!(tracker.take_due_save(), None);

        flush(&tracker, &["other"]);
        assert_eq!(list(&tracker), []);

        flush(&tracker, &["w1"]);
        assert_eq!(list(&tracker), [pairing(1, A)]);
        assert!(tracker.lock().waiting.is_empty());
        assert!(tracker.take_due_save().is_some());
        assert_eq!(tracker.take_due_save(), None);
    }

    #[test]
    fn repeated_msg_ids_are_matched_oldest_first() {
        let tracker = Tracker::default();
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        queue(&tracker, &cmd_tx, "w", pairing(1, A));
        queue(&tracker, &cmd_tx, "w", pairing(1, B));

        flush(&tracker, &["w"]);
        assert_eq!(list(&tracker), [pairing(1, A)]);
        assert_eq!(tracker.lock().waiting.len(), 1);

        flush(&tracker, &["w"]);
        assert_eq!(list(&tracker), [pairing(1, B)]);

        // Both in one frame.
        queue(&tracker, &cmd_tx, "x", pairing(2, A));
        queue(&tracker, &cmd_tx, "x", pairing(3, A));
        flush(&tracker, &["x", "x"]);
        assert_eq!(list(&tracker), [pairing(1, B), pairing(3, A)]);
        assert!(tracker.lock().waiting.is_empty());
    }

    #[test]
    fn other_writes_keep_their_place_among_repeated_msg_ids() {
        let tracker = Tracker::default();
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        let other = |id: &str| {
            let permit = cmd_tx.try_reserve().unwrap();
            tracker.queue_write(permit, write_cmd(reset_request()), id.into(), None);
        };
        // A write, zone 1 = A, then a reconnect and zone 1 = B.
        other("req-1");
        queue(&tracker, &cmd_tx, "req-2", pairing(1, A));
        queue(&tracker, &cmd_tx, "req-1", pairing(1, B));
        flush(&tracker, &["req-1", "req-2", "req-1"]);
        assert_eq!(list(&tracker), [pairing(1, B)]);
        assert!(tracker.lock().waiting.is_empty());

        // Only pairings are saved or counted as pairing writes.
        tracker.take_due_save();
        tracker.lock().last_write = None;
        other("req-3");
        flush(&tracker, &["req-3"]);
        assert!(tracker.lock().waiting.is_empty());
        assert!(tracker.lock().last_write.is_none());
        assert_eq!(tracker.take_due_save(), None);
    }

    #[test]
    fn a_write_that_goes_out_late_moves_the_last_write_time() {
        let tracker = Tracker::default();
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        queue(&tracker, &cmd_tx, "w1", pairing(1, A));
        let queued = tracker.lock().last_write.unwrap();

        std::thread::sleep(Duration::from_millis(20));
        flush(&tracker, &["w1"]);
        let sent = tracker.lock().last_write.unwrap();
        assert!(sent.duration_since(queued) >= Duration::from_millis(20));
    }

    #[test]
    fn the_second_half_of_a_check_needs_sync() {
        let tracker = Tracker::default();
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        let mut recovery = Recovery::new(Settings::new(3, Duration::ZERO));
        let mut send = |due: &mut bool| {
            let permit = cmd_tx.try_reserve().unwrap();
            tracker.send_next(permit, &mut recovery, due)
        };

        // Not synced, so it's dropped.
        let mut due = true;
        assert!(send(&mut due).is_none());
        assert!(!due);

        tracker.on_event(&EngineEvent::SessionState(SessionState::Synced));
        let mut due = true;
        let Some(EngineCmd::WriteRegisters(records)) = send(&mut due) else {
            panic!("expected the dump request");
        };
        let records: Vec<CanRecord> = records.into_iter().map(|(record, _)| record).collect();
        assert_eq!(records, dump_request());
    }

    /// A write can go out just before the engine stops, with its event still
    /// waiting in the fan-out.
    #[tokio::test]
    async fn a_write_still_in_the_fanout_at_shutdown_is_saved() {
        let path =
            std::env::temp_dir().join(format!("cb-recovery-drain-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let config = Config {
            sensor_recovery_enabled: true,
            sensor_recovery_path: path.clone(),
            ..Config::default()
        };
        let timing = RecoveryTiming {
            // The task runs once, at startup, so only shutdown can save.
            tick: Duration::from_secs(3600),
            ..RecoveryTiming::default()
        };
        let options = Options::from_config(&config, timing).unwrap();
        let loaded = Loaded::load(options).await.unwrap();
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        let mut running = loaded.spawn(cmd_tx.clone(), None);
        running.stop_task().await;

        let tracker = running.tracker.clone();
        queue(&tracker, &cmd_tx, "w1", pairing(1, A));
        let fanout = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            flush(&tracker, &["w1"]);
        });
        running.finish(fanout).await;

        let (_, saved) = PairingFile::load(path.clone());
        let _ = std::fs::remove_file(&path);
        assert_eq!(saved.as_slice(), [pairing(1, A)]);
    }

    #[test]
    fn readings_and_sync_follow_the_session() {
        let tracker = Tracker::default();
        let synced = EngineEvent::SessionState(SessionState::Synced);
        tracker.on_event(&synced);
        assert!(tracker.lock().synced);

        for state in [SessionState::Negotiating, SessionState::Resyncing] {
            tracker.on_event(&synced);
            tracker.on_event(&EngineEvent::SessionState(state));
            assert!(!tracker.lock().synced);
        }
        tracker.on_event(&synced);
        tracker.on_event(&EngineEvent::SessionState(SessionState::LinkDown));
        assert!(!tracker.lock().synced);

        tracker.on_event(&EngineEvent::Snapshot {
            bank: aa_registers::RegisterBank::new(),
            can_records: None,
            dump_records: Vec::new(),
        });
        assert_eq!(tracker.lock().dumps, 1);
        assert!(!tracker.lock().synced, "the Synced event does that");
    }

    #[test]
    fn only_what_the_cb_sent_since_the_last_handshake_is_kept() {
        let tracker = Tracker::default();
        let zone_state = CanRecord {
            unit_type: UnitType::AIRCON,
            dest: Dest::Tablet,
            unit_id: pairing(1, A).unit_id,
            reg: RegId::new(0x03),
            data: [1, 0, 0, 0, 0, 0, 0],
        };
        let changed = EngineEvent::RegistersChanged {
            records: vec![zone_state.clone()],
        };
        let mut bank = aa_registers::RegisterBank::new();
        bank.apply(&zone_state);
        let empty_dump = EngineEvent::Snapshot {
            bank,
            can_records: None,
            dump_records: Vec::new(),
        };

        for reset in [
            EngineEvent::SessionState(SessionState::Negotiating),
            EngineEvent::SessionState(SessionState::Resyncing),
            // The bank can hold older values, so it isn't read.
            empty_dump,
        ] {
            tracker.on_event(&changed);
            assert!(!tracker.lock().readings.is_empty());
            tracker.on_event(&reset);
            assert!(tracker.lock().readings.is_empty(), "{reset:?}");
        }
    }

    #[test]
    fn a_register_check_is_the_two_startup_requests() {
        let wire = |records: Vec<CanRecord>| {
            records
                .iter()
                .map(CanRecord::to_wire)
                .collect::<Vec<_>>()
                .join(" ")
        };
        assert_eq!(wire(reset_request()), "0701000000600000000000000");
        assert_eq!(
            wire(dump_request()),
            "0801000000600000000000000 0801000000236000000000000"
        );
    }

    #[test]
    fn default_timing_is_the_designed_one() {
        let on = Config {
            sensor_recovery_enabled: true,
            ..Config::default()
        };
        let options = Options::from_config(&on, RecoveryTiming::default()).unwrap();
        assert_eq!(options.tick, Duration::from_secs(1));
        assert_eq!(options.settings.confirm, Duration::from_secs(30));
        assert_eq!(options.settings.check_every, Duration::from_secs(600));
        assert_eq!(options.settings.check_timeout, Duration::from_secs(30));
        assert_eq!(options.settings.max_attempts, 3);
        assert_eq!(options.settings.retry_interval, Duration::from_secs(180));
        assert_eq!(options.redo.silence, Duration::from_secs(10));
        assert_eq!(options.redo.unfinished, Duration::from_secs(30));
        assert_eq!(options.redo.min_gap, Duration::from_secs(60));
        assert_eq!(options.load_limit, Duration::from_secs(5));
    }
}
