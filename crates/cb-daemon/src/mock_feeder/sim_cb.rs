//! A simulated CB with zones and sensors, for [`FeederSpec::with_cb`].

use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use aa_frame::{Frame, FrameScanner, ScanItem};
use aa_link::{Link, MockLink};
use aa_registers::{
    CanRecord, Dest, RegId, SensorPairingWrite, SensorType, SystemError, UnitId, UnitType,
    ZoneLimits, ZoneState,
};
use tokio::sync::{Mutex, Notify};
use tokio::time::{sleep, timeout};

use super::{
    CorruptGetcanState, DUMP_SET_CAN, FEEDER_UNIT_ID, FeederSpec, encoded, get_can_with_sample,
    is_reg06_flush, parse_set_can_records, push_frame, reply_to_poll, take_written,
};

/// The zones and sensors of a simulated CB, for [`FeederSpec::with_cb`].
///
/// Clones share state. A zone with a reporting sensor reads RF, 21.5 C and has
/// a signal (unless it's [`SimCb::flat`]). Without one it reads no sensor,
/// 0.0 C and zero signal.
#[derive(Clone)]
pub struct SimCb(Arc<std::sync::Mutex<CbState>>);

#[expect(clippy::struct_excessive_bools, reason = "independent test switches")]
struct CbState {
    /// Zone 1 first.
    zones: Vec<Zone>,
    dead: Vec<[u8; 3]>,
    delay: Duration,
    aa4: bool,
    silent: bool,
    ignore_requests: bool,
    ignore_dump: bool,
    /// The records the daemon was last told.
    told: Vec<CanRecord>,
}

#[derive(Clone, Copy, Default)]
struct Zone {
    /// The sensor the CB holds, and when it starts reporting.
    sensor: Option<([u8; 3], Instant)>,
    flat: bool,
}

impl CbState {
    fn zone_mut(&mut self, zone: u8) -> Option<&mut Zone> {
        self.zones.get_mut(usize::from(zone).checked_sub(1)?)
    }

    /// Registers 03 and 04 of every zone, and 08 with [`SimCb::with_aa4`].
    fn records(&self) -> Vec<CanRecord> {
        let record = |reg, data| CanRecord {
            unit_type: UnitType::AIRCON,
            dest: Dest::Tablet,
            unit_id: FEEDER_UNIT_ID,
            reg: RegId::new(reg),
            data,
        };
        let now = Instant::now();
        let mut any_reporting = false;
        let mut out = Vec::new();
        for (number, zone) in (1..).zip(&self.zones) {
            let reporting = zone
                .sensor
                .is_some_and(|(uid, from)| now >= from && !self.dead.contains(&uid));
            any_reporting |= reporting;
            let flat = reporting && zone.flat;
            let state = ZoneState {
                zone: number,
                open: true,
                percent: 100,
                sensor: if reporting {
                    SensorType::Rf
                } else {
                    SensorType::NoSensor
                },
                set_temp_x2: 48,
                meas_int: if reporting { 21 } else { 0 },
                meas_dec: if reporting { 5 } else { 0 },
            };
            let limits = ZoneLimits {
                zone: number,
                min_damper: 0,
                max_damper: 100,
                motion_status: 0,
                motion_config: 0,
                zone_error: u8::from(flat),
                rssi: if reporting && !flat { 60 } else { 0 },
            };
            out.push(record(0x03, state.into()));
            out.push(record(0x04, limits.into()));
        }
        if self.aa4 {
            let error_code = if any_reporting { [0; 5] } else { *b"AA4\0\0" };
            out.push(record(0x08, SystemError { error_code }.into()));
        }
        out
    }
}

impl SimCb {
    /// A CB with zones `1..=zones` and no pairings.
    #[must_use]
    pub fn new(zones: u8) -> Self {
        Self(Arc::new(std::sync::Mutex::new(CbState {
            zones: vec![Zone::default(); usize::from(zones)],
            dead: Vec::new(),
            delay: Duration::from_millis(50),
            aa4: false,
            silent: false,
            ignore_requests: false,
            ignore_dump: false,
            told: Vec::new(),
        })))
    }

    fn state(&self) -> MutexGuard<'_, CbState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start with `sensor` paired to `zone` and already reporting.
    #[must_use]
    pub fn paired(self, zone: u8, sensor: [u8; 3]) -> Self {
        if let Some(zone) = self.state().zone_mut(zone) {
            zone.sensor = Some((sensor, Instant::now()));
        }
        self
    }

    /// The sensor in `zone` is flat: while paired the zone keeps its
    /// temperature, with a zone error and zero signal.
    #[must_use]
    pub fn flat(self, zone: u8) -> Self {
        if let Some(zone) = self.state().zone_mut(zone) {
            zone.flat = true;
        }
        self
    }

    /// `sensor` can be paired but never reports.
    #[must_use]
    pub fn dead(self, sensor: [u8; 3]) -> Self {
        self.state().dead.push(sensor);
        self
    }

    /// How long after a pairing write the zone starts reporting (50 ms unless
    /// set).
    #[must_use]
    pub fn report_delay(self, delay: Duration) -> Self {
        self.state().delay = delay;
        self
    }

    /// Report register 08 too: `AA4` while no sensor is reporting, else blank.
    #[must_use]
    pub fn with_aa4(self) -> Self {
        self.state().aa4 = true;
        self
    }

    /// Forget every pairing and send the changed zones on the next poll.
    pub fn lose_pairings(&self) {
        for zone in &mut self.state().zones {
            zone.sensor = None;
        }
    }

    /// Forget every pairing and say nothing until asked for registers.
    pub fn lose_pairings_quietly(&self) {
        self.lose_pairings();
        let mut state = self.state();
        state.told = state.records();
    }

    /// Stop or restart all traffic from the CB, Pings included.
    pub fn set_silent(&self, on: bool) {
        self.state().silent = on;
    }

    /// Ignore register 06 requests outside a handshake. A resync's requests
    /// are ignored too.
    pub fn ignore_register_requests(&self, on: bool) {
        self.state().ignore_requests = on;
    }

    /// Ignore the dump, so a handshake can't finish.
    pub fn ignore_dump(&self, on: bool) {
        self.state().ignore_dump = on;
    }

    /// The `(zone, sensor)` pairings the CB holds now, dead sensors included.
    #[must_use]
    pub fn pairings(&self) -> Vec<(u8, [u8; 3])> {
        (1..)
            .zip(&self.state().zones)
            .filter_map(|(number, zone)| zone.sensor.map(|(uid, _)| (number, uid)))
            .collect()
    }

    /// A register 12 write. A blank ID clears the zone.
    fn write_pairing(&self, data: [u8; 7]) {
        let write = SensorPairingWrite::from(data);
        let mut state = self.state();
        let from = Instant::now() + state.delay;
        if let Some(zone) = state.zone_mut(write.zone) {
            zone.sensor = (write.sensor_uid != [0; 3]).then_some((write.sensor_uid, from));
        }
    }

    /// Every record, for a full register report.
    pub(super) fn report(&self) -> Vec<CanRecord> {
        let mut state = self.state();
        state.told = state.records();
        state.told.clone()
    }

    /// The records that differ from what the daemon was last told.
    fn changes(&self) -> Vec<CanRecord> {
        let mut state = self.state();
        let now = state.records();
        let told = std::mem::replace(&mut state.told, now.clone());
        drop(state);
        now.into_iter().filter(|rec| !told.contains(rec)).collect()
    }
}

/// The second record of the dump request: a fixed token the original tablet
/// sent to unit type 08, register 02.
const DUMP_TOKEN: CanRecord = CanRecord {
    unit_type: UnitType::new(0x08),
    dest: Dest::ControlBox,
    unit_id: UnitId::ZERO,
    reg: RegId::new(0x02),
    data: [0x36, 0, 0, 0, 0, 0, 0],
};

/// A request for registers: the reg-06 flushes and the dump's token.
fn is_register_request(record: &CanRecord) -> bool {
    is_reg06_flush(record) || *record == DUMP_TOKEN
}

/// The whole session for a spec with a [`SimCb`]: Ping, then answer what the
/// engine sends. The handshake is answered here too, so it can be redone.
pub(super) async fn cb_loop(
    mock: Arc<Mutex<MockLink>>,
    notify: Arc<Notify>,
    spec: FeederSpec,
    cb: SimCb,
) {
    let mut pending_echo: Vec<CanRecord> = Vec::new();
    let mut scripted = spec.scripted_reg06.clone();
    let mut corrupt = CorruptGetcanState::default();
    let mut nack_armed = spec.scripted_nack_after_write;
    let mut handshaking = true;

    loop {
        if mock.lock().await.write_all(&[]).await.is_err() {
            return;
        }
        let silent = cb.state().silent;
        if silent {
            let _ = take_written(&mock).await;
            sleep(Duration::from_millis(10)).await;
            continue;
        }
        push_frame(&mock, &notify, b"Ping").await;
        // The engine doesn't answer every Ping, so don't wait long.
        let _ = timeout(Duration::from_millis(200), async {
            while mock.lock().await.written().is_empty() {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await;

        let written = take_written(&mock).await;
        let items = FrameScanner::new().push(&written).map(|out| out.items);
        for item in items.unwrap_or_default() {
            let ScanItem::Frame(Frame { payload }) = item else {
                continue;
            };
            if payload == b"getSystemData" {
                handshaking = true;
                push_frame(&mock, &notify, b"CAN2 in use").await;
                continue;
            }
            // Anything else that isn't a setCAN is an ack.
            let Some(mut records) = parse_set_can_records(&encoded(&payload)) else {
                continue;
            };
            // None of the registers we've decoded report which sensor is in
            // which zone, so these aren't echoed.
            records.retain(|rec| {
                let pairing = rec.unit_type == UnitType::AIRCON
                    && rec.unit_id == FEEDER_UNIT_ID
                    && rec.reg == RegId::new(0x12);
                if pairing {
                    cb.write_pairing(rec.data);
                }
                !pairing
            });
            let ignored = {
                let state = cb.state();
                (payload == DUMP_SET_CAN && state.ignore_dump)
                    || (!handshaking && state.ignore_requests)
            };
            if ignored {
                let asked = records.len();
                records.retain(|rec| !is_register_request(rec));
                // No reply at all, or the engine takes it as the answer.
                if records.is_empty() && asked > 0 {
                    continue;
                }
            } else if records
                .iter()
                .any(|rec| is_reg06_flush(rec) && rec.unit_id == UnitId::ZERO)
            {
                records.retain(|rec| !is_register_request(rec));
                pending_echo.extend(records);
                push_frame(&mock, &notify, &get_can_with_sample(&spec)).await;
                handshaking &= payload != DUMP_SET_CAN;
                continue;
            }
            if records.is_empty() {
                pending_echo.extend(cb.changes());
            }
            let mut body = b"setCAN ".to_vec();
            let wire: Vec<String> = records.iter().map(CanRecord::to_wire).collect();
            body.extend_from_slice(wire.join(" ").as_bytes());
            reply_to_poll(
                &mock,
                &notify,
                encoded(&body),
                &mut pending_echo,
                &spec,
                &mut scripted,
                &mut corrupt,
                &mut nack_armed,
            )
            .await;
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::mock_feeder::{DIRTY_RESET_SET_CAN, SharedMockLink, run_feeder};
    use aa_engine::{CbEngine, EngineCmd, EngineEvent, HandshakeRedo, SessionState};
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;

    const A: [u8; 3] = [0xa1, 0xb2, 0xc3];
    const B: [u8; 3] = [0xd4, 0xe5, 0xf6];

    /// The real engine, with short redo limits, against a simulated CB.
    struct Rig {
        cmds: mpsc::Sender<EngineCmd>,
        events: mpsc::Receiver<EngineEvent>,
        tasks: [JoinHandle<()>; 2],
    }

    impl Drop for Rig {
        fn drop(&mut self) {
            self.tasks.iter().for_each(JoinHandle::abort);
        }
    }

    impl Rig {
        fn start(cb: &SimCb) -> Self {
            let (link, mock, notify) = SharedMockLink::new();
            let (cmds, cmd_rx) = mpsc::channel(32);
            let (ev_tx, events) = mpsc::channel(1024);
            let engine = CbEngine::new(link).with_handshake_redo(HandshakeRedo {
                silence: Duration::from_secs(1),
                unfinished: Duration::from_secs(1),
                min_gap: Duration::from_millis(100),
            });
            let spec = FeederSpec::default().with_cb(cb.clone());
            Self {
                cmds,
                events,
                tasks: [
                    tokio::spawn(engine.run(cmd_rx, ev_tx)),
                    tokio::spawn(run_feeder(mock, notify, spec)),
                ],
            }
        }

        async fn next(&mut self) -> EngineEvent {
            timeout(Duration::from_secs(5), self.events.recv())
                .await
                .expect("event timeout")
                .expect("engine gone")
        }

        /// Records the CB sent in the next dump.
        async fn snapshot(&mut self) -> Vec<CanRecord> {
            loop {
                if let EngineEvent::Snapshot { dump_records, .. } = self.next().await {
                    return dump_records;
                }
            }
        }

        /// Records of the next getCAN that matches.
        async fn changed(&mut self, wanted: impl Fn(&[CanRecord]) -> bool) -> Vec<CanRecord> {
            loop {
                if let EngineEvent::RegistersChanged { records } = self.next().await
                    && wanted(&records)
                {
                    return records;
                }
            }
        }

        /// Every event for `time`.
        async fn events_for(&mut self, time: Duration) -> Vec<EngineEvent> {
            let mut out = Vec::new();
            let _ = timeout(time, async {
                loop {
                    out.push(self.next().await);
                }
            })
            .await;
            out
        }

        async fn write(&self, records: Vec<CanRecord>) {
            let records = records.into_iter().map(|rec| (rec, None)).collect();
            self.cmds
                .send(EngineCmd::WriteRegisters(records))
                .await
                .unwrap();
        }
    }

    fn to_cb(unit_type: u8, unit_id: UnitId, reg: u8, data: [u8; 7]) -> CanRecord {
        CanRecord {
            unit_type: UnitType::new(unit_type),
            dest: Dest::ControlBox,
            unit_id,
            reg: RegId::new(reg),
            data,
        }
    }

    fn pair(zone: u8, sensor_uid: [u8; 3]) -> CanRecord {
        let data = SensorPairingWrite { sensor_uid, zone }.into();
        to_cb(0x07, FEEDER_UNIT_ID, 0x12, data)
    }

    /// The startup register requests, as a check would send them.
    fn register_requests() -> Vec<CanRecord> {
        vec![
            to_cb(0x07, UnitId::ZERO, 0x06, [0; 7]),
            to_cb(0x08, UnitId::ZERO, 0x06, [0; 7]),
            to_cb(0x08, UnitId::ZERO, 0x02, [0x36, 0, 0, 0, 0, 0, 0]),
        ]
    }

    fn zone_data(records: &[CanRecord], reg: u8, zone: u8) -> Option<[u8; 7]> {
        records
            .iter()
            .rev()
            .find(|rec| rec.reg == RegId::new(reg) && rec.data[0] == zone)
            .map(|rec| rec.data)
    }

    /// Sensor type, measured temperature, zone error and signal of a zone.
    fn readings(records: &[CanRecord], zone: u8) -> Option<(SensorType, u8, u8, u8, u8)> {
        let state = ZoneState::from(zone_data(records, 0x03, zone)?);
        let limits = ZoneLimits::from(zone_data(records, 0x04, zone)?);
        Some((
            state.sensor,
            state.meas_int,
            state.meas_dec,
            limits.zone_error,
            limits.rssi,
        ))
    }

    const WORKING: Option<(SensorType, u8, u8, u8, u8)> = Some((SensorType::Rf, 21, 5, 0, 60));
    const FLAT: Option<(SensorType, u8, u8, u8, u8)> = Some((SensorType::Rf, 21, 5, 1, 0));
    const LOST: Option<(SensorType, u8, u8, u8, u8)> = Some((SensorType::NoSensor, 0, 0, 0, 0));

    fn has_zones(records: &[CanRecord]) -> bool {
        records
            .iter()
            .any(|rec| matches!(rec.reg.get(), 0x03 | 0x04))
    }

    #[test]
    fn default_spec_frames_are_unchanged() {
        let spec = FeederSpec::default();
        assert_eq!(
            get_can_with_sample(&spec),
            b"getCAN 1 0703abcde0501010330000100 0803abcde0600000000000000"
        );
    }

    #[test]
    fn register_requests_match_the_startup_frames() {
        let requests = register_requests();
        let frame = |records: &[CanRecord]| {
            let wire: Vec<String> = records.iter().map(CanRecord::to_wire).collect();
            format!("setCAN {}", wire.join(" ")).into_bytes()
        };
        assert_eq!(frame(&requests[..1]), DIRTY_RESET_SET_CAN);
        assert_eq!(frame(&requests[1..]), DUMP_SET_CAN);
        assert!(requests.iter().all(is_register_request));
    }

    #[tokio::test]
    async fn full_reports_carry_every_zone() {
        let cb = (1..=9)
            .fold(SimCb::new(10), |cb, zone| {
                cb.paired(zone, [0xa1, 0xb2, zone])
            })
            .flat(2);
        let mut rig = Rig::start(&cb);

        let dump = rig.snapshot().await;
        // Once in the dirty-reset reply and once in the dump.
        let zone_records = dump.iter().filter(|rec| rec.reg == RegId::new(0x03));
        assert_eq!(zone_records.count(), 20);
        assert_eq!(readings(&dump, 1), WORKING);
        assert_eq!(readings(&dump, 2), FLAT);
        assert_eq!(readings(&dump, 10), LOST);

        rig.write(vec![to_cb(0x07, FEEDER_UNIT_ID, 0x06, [0; 7])])
            .await;
        let flush = rig.changed(has_zones).await;
        assert!((1..=10).all(|zone| readings(&flush, zone).is_some()));
    }

    #[tokio::test]
    async fn pairing_write_reports_after_the_delay_and_blank_clears() {
        let delay = Duration::from_millis(300);
        let cb = SimCb::new(3).report_delay(delay);
        let mut rig = Rig::start(&cb);
        rig.snapshot().await;

        let sent = Instant::now();
        rig.write(vec![pair(3, A)]).await;
        let records = rig.changed(has_zones).await;
        assert!(sent.elapsed() >= delay);
        assert_eq!(readings(&records, 3), WORKING);
        assert_eq!(
            records.iter().filter(|rec| rec.reg.get() <= 0x04).count(),
            2
        );
        assert!(records.iter().all(|rec| rec.reg != RegId::new(0x12)));
        assert_eq!(cb.pairings(), [(3, A)]);

        rig.write(vec![pair(3, [0; 3])]).await;
        assert_eq!(readings(&rig.changed(has_zones).await, 3), LOST);
        assert_eq!(cb.pairings(), []);
    }

    #[tokio::test]
    async fn dead_sensor_is_held_but_never_reports() {
        let cb = SimCb::new(2).dead(B);
        let mut rig = Rig::start(&cb);
        rig.snapshot().await;

        rig.write(vec![pair(1, A), pair(2, B)]).await;
        let records = rig.changed(has_zones).await;
        assert_eq!(readings(&records, 1), WORKING);
        assert_eq!(readings(&records, 2), None);
        assert_eq!(cb.pairings(), [(1, A), (2, B)]);
    }

    #[tokio::test]
    async fn lost_pairings_are_sent_on_the_next_poll() {
        let cb = SimCb::new(2).paired(1, A).paired(2, B);
        let mut rig = Rig::start(&cb);
        rig.snapshot().await;

        cb.lose_pairings();
        let records = rig.changed(has_zones).await;
        assert_eq!(readings(&records, 1), LOST);
        assert_eq!(readings(&records, 2), LOST);
        assert_eq!(cb.pairings(), []);
    }

    #[tokio::test]
    async fn quiet_loss_only_shows_when_registers_are_asked_for() {
        let cb = SimCb::new(1).paired(1, A);
        let mut rig = Rig::start(&cb);
        rig.snapshot().await;

        cb.lose_pairings_quietly();
        let events = rig.events_for(Duration::from_millis(300)).await;
        assert!(!events.is_empty(), "polling carries on");
        assert!(events.iter().all(|ev| !matches!(
            ev,
            EngineEvent::RegistersChanged { records } if has_zones(records)
        )));

        rig.write(register_requests()).await;
        assert_eq!(readings(&rig.changed(has_zones).await, 1), LOST);
    }

    #[tokio::test]
    async fn silent_cb_comes_back_through_a_new_handshake() {
        let cb = SimCb::new(1).paired(1, A);
        let mut rig = Rig::start(&cb);
        rig.snapshot().await;

        cb.set_silent(true);
        rig.events_for(Duration::from_millis(100)).await;
        assert!(rig.events_for(Duration::from_millis(1200)).await.is_empty());

        cb.set_silent(false);
        loop {
            if let EngineEvent::SessionState(state) = rig.next().await {
                assert_eq!(state, SessionState::Negotiating);
                break;
            }
        }
        assert_eq!(readings(&rig.snapshot().await, 1), WORKING);
    }

    #[tokio::test]
    async fn ignored_requests_go_unanswered_but_a_handshake_works() {
        let cb = SimCb::new(1).paired(1, A);
        let mut rig = Rig::start(&cb);
        rig.snapshot().await;

        cb.ignore_register_requests(true);
        cb.lose_pairings_quietly();
        rig.write(register_requests()).await;
        rig.write(vec![to_cb(0x07, FEEDER_UNIT_ID, 0x06, [0; 7])])
            .await;
        let events = rig.events_for(Duration::from_millis(300)).await;
        assert!(!events.is_empty(), "polling carries on");
        assert!(events.iter().all(|ev| !matches!(
            ev,
            EngineEvent::RegistersChanged { records } if has_zones(records)
        )));

        rig.cmds.send(EngineCmd::RedoHandshake).await.unwrap();
        assert_eq!(readings(&rig.snapshot().await, 1), LOST);
    }

    #[tokio::test]
    async fn ignored_dump_leaves_the_handshake_unfinished() {
        let cb = SimCb::new(1);
        cb.ignore_dump(true);
        let mut rig = Rig::start(&cb);

        let mut handshakes = 0;
        while handshakes < 2 {
            match rig.next().await {
                EngineEvent::Negotiated { .. } => handshakes += 1,
                EngineEvent::Snapshot { .. } => panic!("dump was answered"),
                _ => {}
            }
        }
        cb.ignore_dump(false);
        rig.snapshot().await;
    }

    #[tokio::test]
    async fn aa4_is_reported_while_no_sensor_reports() {
        let cb = SimCb::new(1).with_aa4();
        let mut rig = Rig::start(&cb);
        let error = |records: &[CanRecord]| {
            records
                .iter()
                .rev()
                .find(|rec| rec.unit_type == UnitType::AIRCON && rec.reg == RegId::new(0x08))
                .map(|rec| SystemError::from(rec.data).error_code)
        };

        assert_eq!(error(&rig.snapshot().await), Some(*b"AA4\0\0"));
        rig.write(vec![pair(1, A)]).await;
        assert_eq!(error(&rig.changed(has_zones).await), Some([0; 5]));
    }
}
