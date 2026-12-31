//! Decides when to restore the saved pairings, and when to check that the CB
//! is still reporting.
//!
//! [`Recovery::step`] is called about once a second and gives at most one thing
//! to do. It's synchronous and never reads the clock.

use std::collections::HashMap;
use std::time::Duration;

use aa_registers::{CanRecord, SensorType, SystemError, UnitId, UnitType, ZoneLimits, ZoneState};
use tokio::time::Instant;
use tracing::{error, info, warn};

use crate::pairings::{Pairing, Pairings, ZoneKey};

/// "abcde/1, abcde/2", for the logs.
fn names(zones: &[ZoneKey]) -> String {
    let names: Vec<String> = zones
        .iter()
        .map(|(unit, zone)| format!("{unit}/{zone}"))
        .collect();
    names.join(", ")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ZoneStatus {
    Working,
    Lost,
    Unknown,
}

#[derive(Debug, Clone, Copy, Default)]
struct Reading {
    /// Register 03, and when it last arrived.
    state: Option<(ZoneState, Instant)>,
    /// Signal strength from register 04.
    signal: Option<u8>,
}

/// What the CB has reported since the last handshake or resync.
#[derive(Debug, Default)]
pub(crate) struct Readings {
    zones: HashMap<ZoneKey, Reading>,
    /// Register 08 of each unit.
    errors: HashMap<UnitId, [u8; 5]>,
}

impl Readings {
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.zones.is_empty() && self.errors.is_empty()
    }

    /// Forget everything. Call this when a handshake or resync begins.
    pub(crate) fn clear(&mut self) {
        self.zones.clear();
        self.errors.clear();
    }

    /// Take in records from the CB: a dump's `dump_records` or a later change.
    pub(crate) fn apply(&mut self, records: &[CanRecord], now: Instant) {
        for record in records {
            if record.unit_type != UnitType::AIRCON {
                continue;
            }
            let unit = record.unit_id;
            match record.reg.get() {
                0x03 => {
                    let state = ZoneState::from(record.data);
                    self.zones.entry((unit, state.zone)).or_default().state = Some((state, now));
                }
                0x04 => {
                    let limits = ZoneLimits::from(record.data);
                    self.zones.entry((unit, limits.zone)).or_default().signal = Some(limits.rssi);
                }
                0x08 => {
                    let code = SystemError::from(record.data).error_code;
                    self.errors.insert(unit, code);
                }
                _ => {}
            }
        }
    }

    fn status(&self, zone: ZoneKey) -> ZoneStatus {
        let reading = self.zones.get(&zone).copied().unwrap_or_default();
        match (reading.state, reading.signal) {
            (Some((state, _)), _) if state.sensor != SensorType::NoSensor => ZoneStatus::Working,
            (Some((state, _)), Some(0)) if state.meas_int == 0 && state.meas_dec == 0 => {
                ZoneStatus::Lost
            }
            _ => ZoneStatus::Unknown,
        }
    }

    fn all_lost(&self, saved: &[Pairing]) -> bool {
        saved
            .iter()
            .all(|pairing| self.status(pairing.key()) == ZoneStatus::Lost)
    }

    /// Whether register 03 of `zone` has arrived at or after `since`.
    fn reported_since(&self, zone: ZoneKey, since: Instant) -> bool {
        self.zones
            .get(&zone)
            .and_then(|reading| reading.state)
            .is_some_and(|(_, at)| at >= since)
    }

    /// The error codes of the units in `saved`, if any has one.
    fn error_codes(&self, saved: &[Pairing]) -> Option<String> {
        let mut codes: Vec<String> = saved
            .iter()
            .filter_map(|pairing| self.errors.get(&pairing.unit_id))
            .filter_map(|code| code.split(|&byte| byte == 0).next())
            .filter(|code| !code.is_empty())
            .map(|code| code.escape_ascii().to_string())
            .collect();
        // The list is ordered by unit, so repeats are next to each other.
        codes.dedup();
        (!codes.is_empty()).then(|| codes.join(", "))
    }
}

/// Limits. Only the first two come from the config, tests shorten the rest.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    pub(crate) max_attempts: u32,
    /// Shortest time from a pairing write to the next attempt.
    pub(crate) retry_interval: Duration,
    /// How long a loss has to hold before restoring.
    pub(crate) confirm: Duration,
    /// Time between register checks.
    pub(crate) check_every: Duration,
    /// How long the CB has to answer a check.
    pub(crate) check_timeout: Duration,
}

impl Settings {
    pub(crate) const fn new(max_attempts: u32, retry_interval: Duration) -> Self {
        Self {
            max_attempts,
            retry_interval,
            confirm: Duration::from_secs(30),
            check_every: Duration::from_secs(600),
            check_timeout: Duration::from_secs(30),
        }
    }

    /// Whether `retry_interval` has passed since the last pairing write.
    fn writes_settled(&self, inputs: Inputs<'_>) -> bool {
        inputs
            .last_write
            .is_none_or(|at| inputs.now.duration_since(at) >= self.retry_interval)
    }
}

/// What [`Recovery::step`] is told.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Inputs<'a> {
    pub(crate) now: Instant,
    /// The last dump finished and no handshake or resync has begun since.
    pub(crate) synced: bool,
    /// Goes up each time a dump completes.
    pub(crate) dumps: u64,
    pub(crate) pairings: &'a Pairings,
    pub(crate) readings: &'a Readings,
    /// When a client or recovery last wrote a pairing.
    pub(crate) last_write: Option<Instant>,
    /// Clients' pairing writes that haven't gone out yet, blank ones included.
    pub(crate) waiting: &'a [Pairing],
}

/// What the caller has to do after a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Write this pairing, and count it in [`Inputs::last_write`].
    Write(Pairing),
    /// Ask the CB for its registers.
    AskRegisters,
    RedoHandshake,
}

#[derive(Debug)]
enum Phase {
    Watching,
    /// The loss is logged and has to hold. `since` is `None` after a break.
    Confirming {
        since: Option<Instant>,
    },
    /// `unsent` is what's left of the current attempt. Once it's empty, the
    /// attempt is waiting to be judged.
    Round {
        attempt: u32,
        unsent: Vec<ZoneKey>,
        /// The dump counter when this attempt began. `None` if no attempt has,
        /// or it isn't counted and has to begin again.
        dumps: Option<u64>,
        /// A saved zone has worked since this attempt began.
        worked: bool,
    },
    GivenUp {
        dumps: Option<u64>,
    },
}

#[derive(Debug)]
pub(crate) struct Recovery {
    settings: Settings,
    phase: Phase,
    check: Check,
}

impl Recovery {
    pub(crate) fn new(settings: Settings) -> Self {
        Self {
            settings,
            phase: Phase::Watching,
            check: Check::default(),
        }
    }

    pub(crate) fn step(&mut self, inputs: Inputs<'_>) -> Option<Action> {
        // A check is rare, so it goes first and a write waits for the next step.
        if let Some(action) = self.check.step(&self.settings, inputs) {
            return Some(action);
        }
        self.watch(inputs);
        self.restore(inputs).map(Action::Write)
    }

    /// Everything outside a round: spot a loss, and start a round once it holds.
    fn watch(&mut self, inputs: Inputs<'_>) {
        let saved = inputs.pairings.as_slice();
        let any_working = saved
            .iter()
            .any(|p| inputs.readings.status(p.key()) == ZoneStatus::Working);
        let all_lost = inputs.synced && !saved.is_empty() && inputs.readings.all_lost(saved);

        match &mut self.phase {
            Phase::Watching if all_lost => {
                let zones: Vec<ZoneKey> = saved.iter().copied().map(Pairing::key).collect();
                warn!(
                    zones = names(&zones),
                    error_code = inputs.readings.error_codes(saved),
                    "every saved zone shows no sensor"
                );
                self.phase = Phase::Confirming {
                    since: Some(inputs.now),
                };
            }
            Phase::Confirming { .. } if saved.is_empty() || any_working => {
                info!("sensor loss cleared, nothing to restore");
                self.phase = Phase::Watching;
            }
            // Not synced, or a zone is unknown. It hasn't cleared, but the time
            // starts again.
            Phase::Confirming { since } if !all_lost => *since = None,
            Phase::Confirming { since } => {
                let since = *since.get_or_insert(inputs.now);
                if inputs.now.duration_since(since) >= self.settings.confirm {
                    self.phase = Phase::Round {
                        attempt: 0,
                        unsent: Vec::new(),
                        dumps: None,
                        worked: false,
                    };
                }
            }
            Phase::GivenUp { dumps } if any_working || *dumps != Some(inputs.dumps) => {
                self.phase = Phase::Watching;
            }
            Phase::Watching | Phase::GivenUp { .. } | Phase::Round { .. } => {}
        }
    }

    /// Move a round on, and give the pairing to write now.
    fn restore(&mut self, inputs: Inputs<'_>) -> Option<Pairing> {
        let Phase::Round {
            attempt,
            unsent,
            dumps,
            worked,
        } = &mut self.phase
        else {
            return None;
        };
        let saved = inputs.pairings.as_slice();
        if saved.is_empty() {
            info!("sensor recovery stopped, no saved pairings left");
            self.phase = Phase::Watching;
            return None;
        }
        if !inputs.synced {
            return None;
        }
        let missing: Vec<ZoneKey> = saved
            .iter()
            .copied()
            .map(Pairing::key)
            .filter(|&zone| inputs.readings.status(zone) != ZoneStatus::Working)
            .collect();
        if missing.is_empty() {
            info!(attempts = *attempt, "every saved zone has its sensor back");
            self.phase = Phase::Watching;
            return None;
        }

        let any_working = missing.len() < saved.len();
        *worked |= any_working;

        // A dump since this attempt began and everything lost: the CB may
        // have forgotten what was sent. Start the attempt over and don't count it.
        if dumps.is_some_and(|began| began != inputs.dumps) && inputs.readings.all_lost(saved) {
            *attempt -= 1;
            *dumps = None;
            unsent.clear();
        }

        if unsent.is_empty() {
            if !self.settings.writes_settled(inputs) {
                return None;
            }
            if *attempt >= self.settings.max_attempts {
                error!(
                    zones = names(&missing),
                    attempts = *attempt,
                    "sensor recovery gave up, zones still without a sensor"
                );
                // A zone that worked, or a dump, since the last attempt began
                // already allows a new round.
                self.phase = if *worked {
                    Phase::Watching
                } else {
                    Phase::GivenUp { dumps: *dumps }
                };
                return None;
            }
            *attempt += 1;
            *dumps = Some(inputs.dumps);
            *worked = any_working;
            info!(
                attempt = *attempt,
                max = self.settings.max_attempts,
                zones = names(&missing),
                "restoring sensor pairings"
            );
            unsent.clone_from(&missing);
        }

        // Skip zones that started working or left the list.
        unsent.retain(|zone| missing.contains(zone));
        take_next(unsent, inputs)
    }
}

/// Take the first of `unsent` that can be written now. A zone or sensor with a
/// client's write still waiting is held back.
fn take_next(unsent: &mut Vec<ZoneKey>, inputs: Inputs<'_>) -> Option<Pairing> {
    let held = |pairing: &Pairing| {
        inputs
            .waiting
            .iter()
            .any(|write| write.key() == pairing.key() || write.sensor_uid == pairing.sensor_uid)
    };
    let saved = inputs.pairings.as_slice();
    // Look the pairing up now, a client may have changed it.
    let (index, pairing) = unsent.iter().enumerate().find_map(|(index, &zone)| {
        let pairing = saved.iter().find(|p| p.key() == zone && !held(p))?;
        Some((index, *pairing))
    })?;
    unsent.remove(index);
    Some(pairing)
}

/// The register check. It's meant to catch a CB that restarted unnoticed.
#[derive(Debug, Default)]
struct Check {
    /// The dump counter at the last step.
    dumps: u64,
    /// The last check or completed dump, whichever is later.
    from: Option<Instant>,
    /// When the check still waiting for an answer was made.
    asked: Option<Instant>,
    /// Unanswered checks in a row.
    missed: u32,
}

impl Check {
    fn step(&mut self, settings: &Settings, inputs: Inputs<'_>) -> Option<Action> {
        let now = inputs.now;
        if inputs.dumps != self.dumps {
            self.dumps = inputs.dumps;
            self.from = Some(now);
        }
        let saved = inputs.pairings.as_slice();
        if !inputs.synced || saved.is_empty() {
            self.asked = None;
            return None;
        }
        let Some(asked) = self.asked else {
            let from = *self.from.get_or_insert(now);
            if now.duration_since(from) < settings.check_every {
                return None;
            }
            self.from = Some(now);
            self.asked = Some(now);
            return Some(Action::AskRegisters);
        };

        let silent: Vec<ZoneKey> = saved
            .iter()
            .copied()
            .map(Pairing::key)
            .filter(|&zone| !inputs.readings.reported_since(zone, asked))
            .collect();
        if silent.is_empty() {
            self.asked = None;
            if std::mem::take(&mut self.missed) > 0 {
                info!("the CB is answering register checks again");
            }
        } else if now.duration_since(asked) >= settings.check_timeout {
            self.asked = None;
            self.missed = self.missed.saturating_add(1);
            match self.missed {
                1 => {
                    warn!(
                        zones = names(&silent),
                        "register check got no answer for some saved zones, redoing the handshake"
                    );
                    return Some(Action::RedoHandshake);
                }
                2 => warn!(
                    zones = names(&silent),
                    "register check unanswered again, checks won't redo the handshake until one is answered"
                ),
                _ => {}
            }
        }
        None
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::pairings;
    use aa_registers::{Dest, RegId};

    const A: [u8; 3] = [0xa1, 0xb2, 0xc3];
    const B: [u8; 3] = [0x0d, 0x0e, 0x0f];
    const C: [u8; 3] = [0x1a, 0x2b, 0x3c];
    const D: [u8; 3] = [0x4d, 0x5e, 0x6f];
    const DAY: u64 = 24 * 60 * 60;

    const LOSS: &str = "every saved zone shows no sensor";
    const CLEARED: &str = "sensor loss cleared";
    const ATTEMPT: &str = "restoring sensor pairings";
    const RESTORED: &str = "every saved zone has its sensor back";
    const GAVE_UP: &str = "sensor recovery gave up";
    const STOPPED: &str = "sensor recovery stopped";
    const MISSED: &str = "register check got no answer";
    const MISSED_AGAIN: &str = "register check unanswered again";
    const ANSWERING: &str = "answering register checks again";

    /// Run `work` and return what it logged on this thread.
    fn logged(work: impl FnOnce()) -> String {
        pairings::tests::logged(work).1
    }

    fn count(log: &str, text: &str) -> usize {
        log.matches(text).count()
    }

    /// The only line with `text` in it.
    fn line<'a>(log: &'a str, text: &str) -> &'a str {
        assert_eq!(count(log, text), 1, "{text:?} in:\n{log}");
        log.lines().find(|line| line.contains(text)).unwrap()
    }

    fn unit() -> UnitId {
        UnitId::from_hex("abcde").unwrap()
    }

    fn other_unit() -> UnitId {
        UnitId::from_hex("00001").unwrap()
    }

    fn pairing(zone: u8, sensor_uid: [u8; 3]) -> Pairing {
        Pairing {
            unit_id: unit(),
            zone,
            sensor_uid,
        }
    }

    fn record(unit: UnitId, reg: u8, data: [u8; 7]) -> CanRecord {
        CanRecord {
            unit_type: UnitType::AIRCON,
            dest: Dest::Tablet,
            unit_id: unit,
            reg: RegId::new(reg),
            data,
        }
    }

    /// Register 03. `temp` is the whole and decimal degrees.
    fn state(unit: UnitId, zone: u8, sensor: SensorType, temp: (u8, u8)) -> CanRecord {
        let state = ZoneState {
            zone,
            open: true,
            percent: 100,
            sensor,
            set_temp_x2: 48,
            meas_int: temp.0,
            meas_dec: temp.1,
        };
        record(unit, 0x03, state.into())
    }

    /// Register 04.
    fn limits(unit: UnitId, zone: u8, rssi: u8, zone_error: u8) -> CanRecord {
        let limits = ZoneLimits {
            zone,
            min_damper: 0,
            max_damper: 100,
            motion_status: 0,
            motion_config: 0,
            zone_error,
            rssi,
        };
        record(unit, 0x04, limits.into())
    }

    fn aa4(unit: UnitId) -> CanRecord {
        let error = SystemError {
            error_code: *b"AA4\0\0",
        };
        record(unit, 0x08, error.into())
    }

    /// A CB, the daemon's side of the inputs and a clock in seconds.
    struct Rig {
        recovery: Recovery,
        pairings: Pairings,
        readings: Readings,
        start: Instant,
        secs: u64,
        synced: bool,
        dumps: u64,
        last_write: Option<Instant>,
        waiting: Vec<Pairing>,

        /// The CB's zones and the sensor each one holds.
        zones: Vec<(ZoneKey, Option<[u8; 3]>)>,
        /// Sensors that never report.
        dead: Vec<[u8; 3]>,
        /// Sensors with a flat battery.
        flat: Vec<[u8; 3]>,
        answers_checks: bool,
        temp: u8,
        /// What the CB last reported.
        told: Vec<CanRecord>,
        /// A check to answer on the next tick.
        asked: bool,
        actions: Vec<(u64, Action)>,
    }

    impl Rig {
        /// A synced CB holding the same pairings as the saved list.
        fn new(saved: &[Pairing]) -> Self {
            let settings = Settings::new(3, Duration::from_secs(180));
            Self::with_settings(settings, saved)
        }

        fn with_settings(settings: Settings, saved: &[Pairing]) -> Self {
            let mut pairings = Pairings::default();
            for &pairing in saved {
                pairings.apply(pairing);
            }
            let mut rig = Self {
                recovery: Recovery::new(settings),
                pairings,
                readings: Readings::default(),
                start: Instant::now(),
                secs: 0,
                synced: false,
                dumps: 0,
                last_write: None,
                waiting: Vec::new(),
                zones: saved
                    .iter()
                    .map(|&p| (p.key(), Some(p.sensor_uid)))
                    .collect(),
                dead: Vec::new(),
                flat: Vec::new(),
                answers_checks: true,
                temp: 21,
                told: Vec::new(),
                asked: false,
                actions: Vec::new(),
            };
            rig.dump();
            rig
        }

        fn now(&self) -> Instant {
            self.start + Duration::from_secs(self.secs)
        }

        fn report(&self) -> Vec<CanRecord> {
            let mut out = Vec::new();
            let mut units: Vec<UnitId> = Vec::new();
            for &((unit, zone), sensor) in &self.zones {
                if !units.contains(&unit) {
                    units.push(unit);
                }
                let reporting = sensor.filter(|uid| !self.dead.contains(uid));
                let flat = reporting.is_some_and(|uid| self.flat.contains(&uid));
                let (kind, temp) = if reporting.is_some() {
                    (SensorType::Rf, (self.temp, 5))
                } else {
                    (SensorType::NoSensor, (0, 0))
                };
                let rssi = if reporting.is_some() && !flat { 60 } else { 0 };
                out.push(state(unit, zone, kind, temp));
                out.push(limits(unit, zone, rssi, u8::from(flat)));
            }
            for unit in units {
                if self.zones.iter().all(|(k, s)| k.0 != unit || s.is_none()) {
                    out.push(aa4(unit));
                }
            }
            out
        }

        /// A new session's dump finishes.
        fn dump(&mut self) {
            self.readings.clear();
            self.told = self.report();
            self.readings.apply(&self.told, self.now());
            self.synced = true;
            self.dumps += 1;
        }

        /// A handshake or resync begins.
        fn drop_link(&mut self) {
            self.readings.clear();
            self.synced = false;
        }

        fn lose_pairings(&mut self) {
            for (_, sensor) in &mut self.zones {
                *sensor = None;
            }
        }

        fn set_sensor(&mut self, zone: ZoneKey, sensor: Option<[u8; 3]>) {
            for (k, held) in &mut self.zones {
                if *k == zone {
                    *held = sensor;
                } else if sensor.is_some() && *held == sensor {
                    *held = None;
                }
            }
        }

        /// A client queues a pairing write. A blank sensor clears the zone.
        fn client_queue(&mut self, write: Pairing) {
            self.waiting.push(write);
            self.last_write = Some(self.now());
        }

        /// Clients' queued writes go out, to the CB and the saved list.
        fn client_flush(&mut self) {
            for write in std::mem::take(&mut self.waiting) {
                self.pairings.apply(write);
                let sensor = (write.sensor_uid != [0; 3]).then_some(write.sensor_uid);
                self.set_sensor(write.key(), sensor);
            }
        }

        fn client_write(&mut self, write: Pairing) {
            self.client_queue(write);
            self.client_flush();
        }

        /// One second later: the CB reports, then recovery steps.
        fn tick(&mut self) -> Option<Action> {
            self.secs += 1;
            let now = self.now();
            if self.synced {
                let report = self.report();
                if std::mem::take(&mut self.asked) && self.answers_checks {
                    self.readings.apply(&report, now);
                } else {
                    let changed: Vec<CanRecord> = report
                        .iter()
                        .filter(|rec| !self.told.contains(rec))
                        .cloned()
                        .collect();
                    self.readings.apply(&changed, now);
                }
                self.told = report;
            }
            let action = self.recovery.step(Inputs {
                now,
                synced: self.synced,
                dumps: self.dumps,
                pairings: &self.pairings,
                readings: &self.readings,
                last_write: self.last_write,
                waiting: &self.waiting,
            });
            match action {
                Some(Action::Write(pairing)) => {
                    assert!(self.synced, "write while not synced");
                    self.set_sensor(pairing.key(), Some(pairing.sensor_uid));
                    self.last_write = Some(now);
                }
                Some(Action::AskRegisters) => self.asked = true,
                Some(Action::RedoHandshake) | None => {}
            }
            if let Some(action) = action {
                self.actions.push((self.secs, action));
            }
            action
        }

        fn run(&mut self, secs: u64) {
            for _ in 0..secs {
                self.tick();
            }
        }

        fn run_to(&mut self, secs: u64) {
            self.run(secs - self.secs);
        }

        /// Run until the next pairing write.
        fn next_write(&mut self) -> Pairing {
            for _ in 0..DAY {
                if let Some(Action::Write(pairing)) = self.tick() {
                    return pairing;
                }
            }
            panic!("no write in a day");
        }

        fn writes(&self) -> Vec<(u64, u8)> {
            self.actions
                .iter()
                .filter_map(|&(secs, action)| match action {
                    Action::Write(pairing) => Some((secs, pairing.zone)),
                    _ => None,
                })
                .collect()
        }

        fn times(&self, wanted: Action) -> Vec<u64> {
            self.actions
                .iter()
                .filter(|&&(_, action)| action == wanted)
                .map(|&(secs, _)| secs)
                .collect()
        }
    }

    fn three() -> [Pairing; 3] {
        [pairing(1, A), pairing(2, B), pairing(3, C)]
    }

    #[test]
    fn healthy_day_only_checks_registers() {
        let mut rig = Rig::new(&three());
        let log = logged(|| rig.run(DAY));
        let checks = rig.times(Action::AskRegisters);
        assert_eq!(rig.actions.len(), checks.len(), "{:?}", rig.actions);
        // The first dump is seen on the first tick.
        let expected: Vec<u64> = (0..).map(|n| 601 + n * 600).take(143).collect();
        assert_eq!(checks, expected);
        assert_eq!(log, "");
    }

    #[test]
    fn empty_list_does_nothing() {
        let mut rig = Rig::new(&three());
        rig.pairings = Pairings::default();
        rig.lose_pairings();
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.actions, []);
        assert_eq!(log, "");
    }

    #[test]
    fn one_flat_sensor_is_working() {
        let mut rig = Rig::new(&[pairing(1, A)]);
        rig.flat.push(A);
        rig.dump();
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes(), []);
        assert_eq!(log, "");
    }

    #[test]
    fn partial_loss_does_not_start() {
        let mut rig = Rig::new(&three());
        rig.dead.push(B);
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes(), []);
        assert_eq!(log, "");
    }

    #[test]
    fn readings_need_both_registers_and_all_three_signs() {
        let now = Instant::now();
        let none = SensorType::NoSensor;
        let zone = (unit(), 1);
        let status = |records: &[CanRecord]| {
            let mut readings = Readings::default();
            readings.apply(records, now);
            readings.status(zone)
        };
        let cold = state(unit(), 1, none, (0, 0));
        let quiet = limits(unit(), 1, 0, 0);
        assert_eq!(status(&[]), ZoneStatus::Unknown);
        assert_eq!(status(std::slice::from_ref(&cold)), ZoneStatus::Unknown);
        assert_eq!(status(std::slice::from_ref(&quiet)), ZoneStatus::Unknown);
        assert_eq!(status(&[cold.clone(), quiet.clone()]), ZoneStatus::Lost);
        for temp in [(21, 0), (0, 5)] {
            let warm = state(unit(), 1, none, temp);
            assert_eq!(status(&[warm, quiet.clone()]), ZoneStatus::Unknown);
        }
        let heard = limits(unit(), 1, 1, 0);
        assert_eq!(status(&[cold.clone(), heard]), ZoneStatus::Unknown);
        for sensor in [
            SensorType::Rf,
            SensorType::Wired,
            SensorType::Rf2CanBooster,
            SensorType::RfX,
            SensorType::Unknown(9),
        ] {
            let paired = state(unit(), 1, sensor, (0, 0));
            assert_eq!(status(&[paired, quiet.clone()]), ZoneStatus::Working);
        }

        // Other unit types don't count.
        let mut lights = [cold, quiet];
        for record in &mut lights {
            record.unit_type = UnitType::new(0x02);
        }
        assert_eq!(status(&lights), ZoneStatus::Unknown);
    }

    #[test]
    fn unknown_data_does_not_start() {
        let mut rig = Rig::new(&[pairing(1, A), pairing(2, B)]);
        rig.lose_pairings();
        rig.drop_link();
        // The new session never reports zone 2's register 04.
        rig.synced = true;
        rig.dumps += 1;
        let log = logged(|| {
            for _ in 0..600 {
                rig.secs += 1;
                let now = rig.now();
                let cold = |zone| state(unit(), zone, SensorType::NoSensor, (0, 0));
                rig.readings
                    .apply(&[cold(1), limits(unit(), 1, 0, 0), cold(2)], now);
                rig.told = rig.report();
                let action = rig.recovery.step(Inputs {
                    now,
                    synced: true,
                    dumps: rig.dumps,
                    pairings: &rig.pairings,
                    readings: &rig.readings,
                    last_write: None,
                    waiting: &[],
                });
                assert!(!matches!(action, Some(Action::Write(_))));
            }
        });
        assert_eq!(count(&log, LOSS), 0, "{log}");
    }

    #[test]
    fn loss_that_clears_within_30_seconds_writes_nothing() {
        let mut rig = Rig::new(&three());
        let log = logged(|| {
            rig.lose_pairings();
            rig.run(30);
            rig.set_sensor((unit(), 2), Some(B));
            rig.run(DAY);
        });
        assert_eq!(rig.writes(), []);
        line(&log, LOSS);
        line(&log, CLEARED);
    }

    #[test]
    fn full_loss_is_restored_one_write_a_second() {
        let mut rig = Rig::new(&three());
        rig.run(100);
        let log = logged(|| {
            rig.lose_pairings();
            rig.run(500);
        });
        // Seen at 101, so it has held for 30 s at 131.
        assert_eq!(rig.writes(), [(131, 1), (132, 2), (133, 3)]);
        let loss = line(&log, LOSS);
        assert!(loss.contains("AA4"), "{loss}");
        assert!(loss.contains("abcde/1, abcde/2, abcde/3"), "{loss}");
        assert!(line(&log, ATTEMPT).contains("attempt=1"), "{log}");
        line(&log, RESTORED);
        assert_eq!(log.lines().count(), 3, "{log}");
        for sensor in ["a1b2c3", "0d0e0f", "1a2b3c"] {
            assert!(!log.contains(sensor), "{log}");
        }
    }

    #[test]
    fn loss_without_an_error_code_has_no_field() {
        let mut rig = Rig::new(&[pairing(1, A)]);
        let now = rig.now();
        rig.readings.clear();
        rig.readings.apply(
            &[
                state(unit(), 1, SensorType::NoSensor, (0, 0)),
                limits(unit(), 1, 0, 0),
                record(unit(), 0x08, [0; 7]),
            ],
            now,
        );
        rig.zones[0].1 = None;
        rig.told = rig.report();
        let log = logged(|| rig.run(1));
        assert!(!line(&log, LOSS).contains("error_code"), "{log}");
    }

    #[test]
    fn waits_for_the_retry_interval_after_a_client_write() {
        let mut rig = Rig::new(&three());
        rig.run(10);
        rig.client_write(pairing(1, D));
        rig.lose_pairings();
        rig.run(600);
        assert_eq!(rig.writes(), [(190, 1), (191, 2), (192, 3)]);
    }

    #[test]
    fn dead_sensor_is_retried_alone_then_given_up_for_good() {
        let mut rig = Rig::new(&three());
        let log = logged(|| {
            rig.dead.push(B);
            rig.lose_pairings();
            rig.run(1000);
            // A day with a resync an hour, so there are new dumps too.
            for _ in 0..24 {
                rig.drop_link();
                rig.run(5);
                rig.dump();
                rig.run(3600);
            }
        });
        // 180 s after the last write of each attempt.
        assert_eq!(
            rig.writes(),
            [(31, 1), (32, 2), (33, 3), (213, 2), (393, 2)]
        );
        line(&log, LOSS);
        assert_eq!(count(&log, ATTEMPT), 3, "{log}");
        let gave_up = line(&log, GAVE_UP);
        assert!(gave_up.contains("ERROR"), "{gave_up}");
        assert!(gave_up.contains("abcde/2"), "{gave_up}");
        assert!(!gave_up.contains("abcde/1"), "{gave_up}");
        assert_eq!(count(&log, RESTORED), 0, "{log}");
        assert!(!log.contains("0d0e0f"), "{log}");
    }

    #[test]
    fn a_new_round_after_giving_up_needs_a_dump_or_a_working_zone() {
        let mut rig = Rig::new(&[pairing(1, A), pairing(2, B)]);
        let log = logged(|| {
            rig.dead.extend([A, B]);
            rig.lose_pairings();
            rig.run(DAY);
        });
        // Register checks run all day and don't count.
        assert_eq!(rig.writes().len(), 6);
        assert!(!rig.times(Action::AskRegisters).is_empty());
        line(&log, LOSS);
        line(&log, GAVE_UP);

        let log = logged(|| {
            rig.drop_link();
            rig.run(5);
            rig.dump();
            rig.run(DAY);
        });
        assert_eq!(rig.writes().len(), 12);
        line(&log, LOSS);
        line(&log, GAVE_UP);
        // The 30 s confirmation applies again, from the step after the dump
        // was seen.
        assert_eq!(rig.writes()[6].0, DAY + 5 + 32);

        let log = logged(|| {
            rig.dead.clear();
            rig.set_sensor((unit(), 1), Some(A));
            rig.run(10);
            rig.lose_pairings();
            rig.run(600);
        });
        assert_eq!(rig.writes().len(), 14);
        line(&log, RESTORED);
    }

    #[test]
    fn a_restart_after_the_last_attempt_sends_it_again() {
        // Attempts at 31, 213 and 393, judged at 573.
        for cut in [400, 500] {
            let mut rig = Rig::new(&three());
            rig.dead.push(B);
            rig.lose_pairings();
            rig.run_to(cut);
            assert_eq!(rig.writes().len(), 5);
            let log = logged(|| {
                rig.drop_link();
                rig.lose_pairings();
                rig.run(15);
                rig.dump();
                rig.run(DAY);
            });
            let zones: Vec<u8> = rig.writes()[5..].iter().map(|w| w.1).collect();
            assert_eq!(zones, [1, 2, 3], "restart at {cut}");
            // Still the same round, so no new loss. Zone 2 is then given up.
            assert_eq!(count(&log, LOSS), 0, "{log}");
            line(&log, GAVE_UP);
        }
    }

    #[test]
    fn a_restart_after_the_only_attempt_sends_it_again() {
        let settings = Settings::new(1, Duration::from_secs(180));
        let mut rig = Rig::with_settings(settings, &three());
        rig.lose_pairings();
        rig.run_to(33);
        assert_eq!(rig.writes().len(), 3);
        // The CB restarts before zone 3 has reported, so the round can't
        // finish.
        rig.drop_link();
        rig.lose_pairings();
        rig.run(15);
        rig.dump();
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes()[3..], [(213, 1), (214, 2), (215, 3)]);
        assert_eq!(count(&log, GAVE_UP), 0, "{log}");
        line(&log, RESTORED);
    }

    #[test]
    fn a_full_loss_in_a_dump_sends_the_last_attempt_again_once() {
        // Nothing reports, so only the dump can show the CB has forgotten.
        let mut rig = Rig::new(&three());
        rig.dead.extend([A, B, C]);
        rig.lose_pairings();
        rig.run_to(400);
        assert_eq!(rig.writes().len(), 9);
        rig.drop_link();
        rig.run(15);
        rig.dump();
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes().len(), 12);
        assert_eq!(count(&log, GAVE_UP), 1, "{log}");
    }

    #[test]
    fn a_zone_that_worked_since_the_last_attempt_allows_a_new_round() {
        let mut rig = Rig::new(&three());
        rig.dead.push(B);
        rig.lose_pairings();
        rig.run_to(400);
        // The CB restarts too quickly to be noticed, and says what it lost
        // before the last attempt is judged. There's no new dump.
        rig.lose_pairings();
        rig.run(DAY);
        let zones: Vec<u8> = rig.writes()[5..].iter().map(|w| w.1).collect();
        assert_eq!(zones, [1, 2, 3, 2, 2]);
    }

    #[test]
    fn a_zone_paired_by_hand_during_the_wait_leaves_the_round_running() {
        let mut rig = Rig::new(&three());
        rig.run(10);
        rig.client_write(pairing(1, A));
        rig.lose_pairings();
        // Confirmed by 41, the first attempt waits until 190.
        rig.run_to(60);
        assert_eq!(rig.writes(), []);
        let log = logged(|| {
            rig.client_write(pairing(1, A));
            rig.run(600);
        });
        // The wait starts again from the write at 60.
        assert_eq!(rig.writes(), [(240, 2), (241, 3)]);
        assert_eq!(count(&log, CLEARED), 0, "{log}");
        line(&log, RESTORED);
    }

    #[test]
    fn an_attempt_cut_short_by_a_full_loss_starts_over() {
        let settings = Settings::new(1, Duration::from_secs(180));
        let mut rig = Rig::with_settings(settings, &three());
        rig.lose_pairings();
        assert_eq!(rig.next_write(), pairing(1, A));
        // The CB goes off again before zone 2 is sent.
        rig.drop_link();
        rig.lose_pairings();
        rig.run(15);
        rig.dump();
        let log = logged(|| rig.run(DAY));
        // From zone 1 again, 180 s after the write at 31.
        assert_eq!(rig.writes(), [(31, 1), (211, 1), (212, 2), (213, 3)]);
        line(&log, RESTORED);
        assert_eq!(count(&log, GAVE_UP), 0, "{log}");
    }

    #[test]
    fn a_dump_with_a_zone_working_carries_the_attempt_on() {
        let mut rig = Rig::new(&three());
        rig.dead.push(B);
        rig.lose_pairings();
        assert_eq!(rig.next_write(), pairing(1, A));
        rig.drop_link();
        rig.run(1000);
        rig.dump();
        rig.run(2);
        assert_eq!(rig.writes(), [(31, 1), (1032, 2), (1033, 3)]);
        // And it still counts.
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes()[3..], [(1213, 2), (1393, 2)]);
        line(&log, GAVE_UP);
    }

    #[test]
    fn a_dump_missing_a_zone_since_the_last_attempt_allows_a_new_round() {
        let mut rig = Rig::new(&three());
        rig.dead.extend([A, B, C]);
        rig.lose_pairings();
        rig.run_to(400);
        assert_eq!(rig.writes().len(), 9);
        // Not everything is lost in this one, so the attempt isn't sent again.
        rig.drop_link();
        let zone = rig.zones.pop().unwrap();
        rig.dump();
        rig.run(600);
        assert_eq!(rig.writes().len(), 9);
        rig.zones.push(zone);
        rig.run(DAY);
        assert_eq!(rig.writes().len(), 18);
    }

    #[test]
    fn several_dumps_in_one_wait_give_back_one_attempt() {
        for dumps in 1..=4 {
            let mut rig = Rig::new(&three());
            rig.dead.extend([A, B, C]);
            rig.lose_pairings();
            rig.run_to(400);
            for _ in 0..dumps {
                rig.drop_link();
                rig.run(5);
                rig.dump();
                rig.run(5);
            }
            rig.run(DAY);
            assert_eq!(rig.writes().len(), 12, "{dumps} dumps");
        }
    }

    #[test]
    fn a_zone_that_worked_only_in_an_earlier_attempt_allows_no_new_round() {
        let mut rig = Rig::new(&three());
        rig.dead.push(B);
        rig.lose_pairings();
        rig.run_to(60);
        // Zones 1 and 3 worked in the first attempt and stop before the second.
        rig.dead.extend([A, C]);
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes().len(), 9, "{:?}", rig.writes());
        line(&log, GAVE_UP);
    }

    #[test]
    fn unanswered_checks_name_the_silent_zones() {
        let mut rig = Rig::new(&three());
        // A saved zone the CB doesn't have.
        rig.pairings.apply(pairing(9, D));
        let log = logged(|| rig.run_to(1300));
        for text in [MISSED, MISSED_AGAIN] {
            let warning = line(&log, text);
            assert!(warning.contains("abcde/9"), "{warning}");
            assert!(!warning.contains("abcde/1"), "{warning}");
        }
    }

    #[test]
    fn max_attempts_of_one() {
        let settings = Settings::new(1, Duration::from_secs(120));
        let mut rig = Rig::with_settings(settings, &[pairing(1, A)]);
        rig.dead.push(A);
        rig.lose_pairings();
        let log = logged(|| rig.run(DAY));
        assert_eq!(rig.writes(), [(31, 1)]);
        line(&log, GAVE_UP);
    }

    #[test]
    fn round_pauses_while_not_synced_and_keeps_its_count() {
        let mut rig = Rig::new(&three());
        let log = logged(|| {
            rig.dead.extend([A, B, C]);
            rig.lose_pairings();
            assert_eq!(rig.next_write().zone, 1);
            rig.drop_link();
            rig.run(1000);
            assert_eq!(rig.writes().len(), 1);
            rig.dump();
            rig.run(3);
            // Everything is lost in the new dump, so the attempt starts over.
            assert_eq!(rig.writes(), [(31, 1), (1032, 1), (1033, 2), (1034, 3)]);

            // The same for a dump during the wait.
            rig.run(10);
            rig.dump();
            rig.run(DAY);
        });
        // Three attempts that count, and the two that were started over.
        assert_eq!(rig.writes().len(), 13, "{:?}", rig.writes());
        assert_eq!(count(&log, ATTEMPT), 5, "{log}");
        line(&log, LOSS);
        line(&log, GAVE_UP);
    }

    #[test]
    fn flapping_link_logs_the_loss_once_and_keeps_attempts_apart() {
        for (up, down) in [(7, 3), (25, 2), (45, 30), (100, 1), (200, 200)] {
            let mut rig = Rig::new(&three());
            rig.dead.extend([A, B, C]);
            rig.lose_pairings();
            let log = logged(|| {
                while rig.secs < 4000 {
                    rig.run(up);
                    rig.drop_link();
                    rig.run(down);
                    rig.dump();
                }
            });
            assert_eq!(count(&log, CLEARED), 0, "{log}");
            if up <= 30 {
                // Never synced long enough to confirm the loss.
                line(&log, LOSS);
                assert_eq!(rig.writes(), []);
                continue;
            }
            // Once for the loss, then once for each round after giving up.
            let rounds = count(&log, LOSS);
            assert!(rounds - count(&log, GAVE_UP) <= 1, "{log}");
            // Each dump allows another round once one has given up. The first
            // write of every attempt is zone 1.
            let writes = rig.writes();
            assert!(writes.iter().filter(|w| w.1 == 1).count() > 3, "{writes:?}");
            let mut last = None;
            for (secs, zone) in writes {
                if let Some(last) = last.filter(|_| zone == 1) {
                    assert!(secs - last >= 180, "{up}/{down}: {secs} after {last}");
                }
                last = Some(secs);
            }
        }
    }

    #[test]
    fn a_change_during_an_attempt_sends_the_new_pairing() {
        let mut rig = Rig::new(&three());
        // The new sensor is slow to show up, so it's sent too.
        rig.dead.push(D);
        rig.lose_pairings();
        let log = logged(|| {
            assert_eq!(rig.next_write(), pairing(1, A));
            rig.client_write(pairing(2, D));
            assert_eq!(rig.next_write(), pairing(2, D));
            assert_eq!(rig.next_write(), pairing(3, C));
            rig.dead.clear();
            rig.run(600);
        });
        assert_eq!(rig.writes().len(), 3);
        line(&log, RESTORED);
    }

    #[test]
    fn a_zone_that_starts_working_is_not_sent() {
        let mut rig = Rig::new(&three());
        rig.lose_pairings();
        assert_eq!(rig.next_write(), pairing(1, A));
        rig.set_sensor((unit(), 2), Some(B));
        assert_eq!(rig.next_write(), pairing(3, C));
        let log = logged(|| rig.run(600));
        assert_eq!(rig.writes().len(), 2);
        line(&log, RESTORED);
    }

    #[test]
    fn an_unsent_zone_leaving_the_list_does_not_stall_the_round() {
        let mut rig = Rig::new(&three());
        rig.dead.extend([A, B, C]);
        rig.lose_pairings();
        rig.next_write();
        rig.client_write(pairing(2, [0; 3]));
        let log = logged(|| rig.run(DAY));
        let zones: Vec<u8> = rig.writes().iter().map(|w| w.1).collect();
        assert_eq!(zones, [1, 3, 1, 3, 1, 3]);
        assert!(line(&log, GAVE_UP).contains("abcde/1, abcde/3"), "{log}");
    }

    #[test]
    fn a_removal_during_an_attempt_is_not_sent() {
        let mut rig = Rig::new(&three());
        rig.lose_pairings();
        assert_eq!(rig.next_write(), pairing(1, A));
        rig.client_write(pairing(2, [0; 3]));
        assert_eq!(rig.next_write(), pairing(3, C));
        let log = logged(|| rig.run(600));
        assert_eq!(rig.writes().len(), 2);
        line(&log, RESTORED);
    }

    #[test]
    fn a_move_during_an_attempt_never_sends_the_old_zone() {
        let mut rig = Rig::new(&three());
        rig.lose_pairings();
        assert_eq!(rig.next_write(), pairing(1, A));
        // Zone 2's sensor moves to a new zone 4. In this first case zone 2 has
        // just been sent, in the second it hasn't been yet.
        rig.zones.push(((unit(), 4), None));
        rig.run(1);
        rig.client_write(pairing(4, B));
        rig.run(600);
        let zones: Vec<u8> = rig.writes().iter().map(|w| w.1).collect();
        assert_eq!(zones, [1, 2, 3]);
        assert!(!rig.pairings.as_slice().iter().any(|p| p.zone == 2));

        let mut rig = Rig::new(&three());
        rig.zones.push(((unit(), 4), None));
        rig.dump();
        rig.lose_pairings();
        assert_eq!(rig.next_write(), pairing(1, A));
        rig.client_write(pairing(4, B));
        assert_eq!(rig.next_write(), pairing(3, C));
        rig.run(600);
        assert_eq!(rig.writes().len(), 2);
    }

    #[test]
    fn changes_during_the_wait_are_used_by_the_retry() {
        let mut rig = Rig::new(&three());
        rig.zones.push(((unit(), 4), None));
        rig.dead.extend([A, B, C, D]);
        rig.dump();
        rig.lose_pairings();
        rig.run(100);
        assert_eq!(rig.writes(), [(31, 1), (32, 2), (33, 3)]);

        // Change zone 1, remove zone 2 and move zone 3's sensor to zone 4.
        rig.client_write(pairing(1, D));
        rig.client_write(pairing(2, [0; 3]));
        rig.client_write(pairing(4, C));
        rig.run(200);
        // The wait starts again from the client's write at 100.
        assert_eq!(rig.writes()[3..], [(280, 1), (281, 4)]);
        let sent: Vec<Action> = rig.actions.iter().skip(3).map(|a| a.1).collect();
        assert_eq!(
            sent,
            [Action::Write(pairing(1, D)), Action::Write(pairing(4, C))]
        );
    }

    #[test]
    fn a_waiting_client_write_holds_its_zone_and_its_sensor() {
        let mut rig = Rig::new(&three());
        rig.zones.push(((unit(), 4), None));
        rig.dump();
        let log = logged(|| {
            rig.lose_pairings();
            rig.run(20);
            // Zone 1 gets a new sensor, and zone 2's sensor moves to zone 4.
            rig.client_queue(pairing(1, D));
            rig.client_queue(pairing(4, B));
            rig.run(400);
            // Only zone 3 is free. The attempt isn't judged while zones are held.
            assert_eq!(rig.writes(), [(200, 3)]);

            rig.client_flush();
            rig.last_write = Some(rig.now());
            rig.run(2);
            // The CB took the client's writes, so there's nothing left to send.
            assert_eq!(rig.writes().len(), 1);
        });
        line(&log, ATTEMPT);
        line(&log, RESTORED);
    }

    #[test]
    fn a_held_zone_is_sent_once_the_client_write_has_gone() {
        let mut rig = Rig::new(&[pairing(1, A), pairing(2, B)]);
        rig.lose_pairings();
        rig.run(20);
        rig.client_queue(pairing(1, D));
        rig.run(300);
        assert_eq!(rig.writes(), [(200, 2)]);
        // It goes out but the CB hasn't taken it in.
        rig.client_flush();
        rig.set_sensor((unit(), 1), None);
        assert_eq!(rig.next_write(), pairing(1, D));
    }

    #[test]
    fn emptying_the_list_stops_a_round() {
        let mut rig = Rig::new(&[pairing(1, A), pairing(2, B)]);
        rig.lose_pairings();
        rig.next_write();
        let log = logged(|| {
            rig.client_write(pairing(1, [0; 3]));
            rig.client_write(pairing(2, [0; 3]));
            rig.run(DAY);
        });
        assert_eq!(rig.writes().len(), 1);
        line(&log, STOPPED);
        assert_eq!(log.lines().count(), 1, "{log}");
    }

    #[test]
    fn zones_on_two_units() {
        let far = Pairing {
            unit_id: other_unit(),
            ..pairing(1, B)
        };
        let mut rig = Rig::new(&[pairing(1, A), far]);
        // One unit losing its pairings is only a partial loss.
        rig.set_sensor((unit(), 1), None);
        rig.run(600);
        assert_eq!(rig.writes(), []);

        let log = logged(|| {
            rig.lose_pairings();
            assert_eq!(rig.next_write(), far);
            assert_eq!(rig.next_write(), pairing(1, A));
            rig.run(5);
        });
        assert!(line(&log, LOSS).contains("00001/1, abcde/1"), "{log}");
        assert!(line(&log, LOSS).contains("error_code=\"AA4\""), "{log}");
        line(&log, RESTORED);
    }

    #[test]
    fn unanswered_checks_redo_the_handshake_once() {
        let mut rig = Rig::new(&three());
        rig.answers_checks = false;
        let log = logged(|| rig.run_to(3000));
        assert_eq!(rig.times(Action::AskRegisters), [601, 1201, 1801, 2401]);
        assert_eq!(rig.times(Action::RedoHandshake), [631]);
        assert!(line(&log, MISSED).contains("WARN"), "{log}");
        line(&log, MISSED_AGAIN);
        assert_eq!(log.lines().count(), 2, "{log}");

        rig.answers_checks = true;
        let log = logged(|| rig.run_to(4200));
        line(&log, ANSWERING);
        assert_eq!(log.lines().count(), 1, "{log}");

        // Once one has been answered, the next miss redoes it again.
        rig.answers_checks = false;
        let log = logged(|| rig.run_to(4800));
        assert_eq!(rig.times(Action::RedoHandshake), [631, 4231]);
        line(&log, MISSED);
        assert_eq!(rig.writes(), []);
    }

    #[test]
    fn a_temperature_update_is_not_an_answer() {
        let mut rig = Rig::new(&three());
        rig.answers_checks = false;
        rig.run_to(605);
        let now = rig.now();
        rig.readings
            .apply(&[state(unit(), 1, SensorType::Rf, (22, 0))], now);
        rig.run_to(640);
        assert_eq!(rig.times(Action::RedoHandshake), [631]);
    }

    #[test]
    fn losing_sync_cancels_a_check() {
        let mut rig = Rig::new(&three());
        rig.answers_checks = false;
        rig.run_to(610);
        // The next session's dump misses zone 3, so the old check would
        // never be answered.
        rig.zones.pop();
        let log = logged(|| {
            rig.drop_link();
            rig.run_to(1000);
            rig.dump();
            rig.run_to(1600);
        });
        assert_eq!(rig.times(Action::RedoHandshake), Vec::<u64>::new());
        assert_eq!(log, "");
        // Counted from the dump seen at 1001, not from the check at 601.
        rig.run_to(1601);
        assert_eq!(rig.times(Action::AskRegisters), [601, 1601]);
    }

    #[test]
    fn a_dump_restarts_the_check_interval() {
        let mut rig = Rig::new(&three());
        rig.run_to(500);
        rig.dump();
        rig.run_to(1200);
        assert_eq!(rig.times(Action::AskRegisters), [1101]);
    }
}
