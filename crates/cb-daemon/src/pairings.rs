//! Saved sensor pairings: which sensor belongs to which zone, and the JSON
//! file that keeps them across restarts.
//!
//! The list and the file are separate types, so a caller can copy the list and
//! save it on a blocking thread without holding a lock during the write.
//! Everything here is synchronous.

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

use aa_registers::{CanRecord, Dest, RegId, SensorPairingWrite, UnitId, UnitType};
use serde::{Deserialize, Serialize};
use tracing::warn;

const PAIRING_REG: RegId = RegId::new(0x12);
const ZONES: RangeInclusive<u8> = 1..=10;
/// Writing this sensor ID clears the zone's pairing.
const BLANK: [u8; 3] = [0; 3];

/// A unit and one of its zones.
pub(crate) type ZoneKey = (UnitId, u8);

/// One sensor paired to one zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Pairing {
    pub(crate) unit_id: UnitId,
    pub(crate) zone: u8,
    pub(crate) sensor_uid: [u8; 3],
}

impl Pairing {
    pub(crate) const fn key(self) -> ZoneKey {
        (self.unit_id, self.zone)
    }

    /// Read a client's register 12 write. A blank sensor ID is returned as is,
    /// so [`Pairings::apply`] can clear the zone.
    pub(crate) fn from_write(record: &CanRecord) -> Option<Self> {
        let write = SensorPairingWrite::from(record.data);
        let is_pairing = record.unit_type == UnitType::AIRCON
            && record.dest == Dest::ControlBox
            && record.reg == PAIRING_REG
            && ZONES.contains(&write.zone);
        is_pairing.then_some(Self {
            unit_id: record.unit_id,
            zone: write.zone,
            sensor_uid: write.sensor_uid,
        })
    }

    /// The register 12 write that pairs this sensor again.
    pub(crate) fn to_record(self) -> CanRecord {
        CanRecord {
            unit_type: UnitType::AIRCON,
            dest: Dest::ControlBox,
            unit_id: self.unit_id,
            reg: PAIRING_REG,
            data: SensorPairingWrite {
                sensor_uid: self.sensor_uid,
                zone: self.zone,
            }
            .into(),
        }
    }
}

/// What [`Pairings::apply`] did to the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Change {
    /// A new sensor went into an empty zone.
    Learned,
    /// A zone got a different sensor, or a sensor moved from another zone.
    Changed,
    /// A blank ID cleared the zone.
    Removed,
    Nothing,
}

/// The saved pairings, ordered by unit and zone. A zone has one sensor, and a
/// sensor is in one zone across all units.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pairings(Vec<Pairing>);

impl Pairings {
    pub(crate) fn as_slice(&self) -> &[Pairing] {
        &self.0
    }

    /// Take in a newer pairing write. The newest one wins.
    pub(crate) fn apply(&mut self, new: Pairing) -> Change {
        let same_zone = |old: &Pairing| old.key() == new.key();
        let previous = self.0.iter().copied().find(same_zone);
        if new.sensor_uid == BLANK {
            self.0.retain(|old| !same_zone(old));
            return previous.map_or(Change::Nothing, |_| Change::Removed);
        }
        if previous == Some(new) {
            return Change::Nothing;
        }
        let moved = self.0.iter().any(|old| old.sensor_uid == new.sensor_uid);
        self.0
            .retain(|old| !same_zone(old) && old.sensor_uid != new.sensor_uid);
        self.0.push(new);
        self.0.sort_by_key(|p| (p.unit_id.get(), p.zone));
        if previous.is_some() || moved {
            Change::Changed
        } else {
            Change::Learned
        }
    }
}

#[derive(Serialize, Deserialize)]
struct FileData {
    pairings: Vec<FileEntry>,
}

#[derive(Serialize, Deserialize)]
struct FileEntry {
    unit_id: String,
    zone: u8,
    sensor_uid: String,
}

/// The pairing file and what's known to be in it.
#[derive(Debug)]
pub(crate) struct PairingFile {
    /// `None` if the path must never be written: it isn't a regular file, or a
    /// bad file there couldn't be moved aside or was left because the caller
    /// stopped waiting.
    path: Option<PathBuf>,
    /// The list last loaded or saved. `None` after a failed save.
    saved: Option<Pairings>,
}

impl PairingFile {
    /// [`Self::load_unless`] for a caller that never gives up.
    #[cfg(test)]
    pub(crate) fn load(path: PathBuf) -> (Self, Pairings) {
        Self::load_unless(path, || false)
    }

    /// Load the saved pairings. A missing file gives an empty list. A file that
    /// can't be read or isn't valid is moved aside and the list starts empty,
    /// unless `given_up` says the caller has stopped waiting. Anything that
    /// isn't a regular file, a symlink included, is left alone.
    pub(crate) fn load_unless(path: PathBuf, given_up: impl Fn() -> bool) -> (Self, Pairings) {
        let mut writable = true;
        let pairings = match read(&path) {
            Ok(Some(pairings)) => pairings,
            Ok(None) => {
                writable = false;
                if !given_up() {
                    warn!(
                        path = %path.display(),
                        "sensor pairing path isn't a regular file, leaving it alone, pairings won't be saved"
                    );
                }
                Pairings::default()
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => Pairings::default(),
            Err(_) if given_up() => {
                writable = false;
                Pairings::default()
            }
            Err(err) => {
                match move_aside(&path) {
                    Ok(kept) => warn!(
                        path = %path.display(),
                        kept = %kept.display(),
                        %err,
                        "bad sensor pairing file moved aside, starting with no pairings"
                    ),
                    Err(rename_err) => {
                        writable = false;
                        warn!(
                            path = %path.display(),
                            %err,
                            %rename_err,
                            "can't read the sensor pairing file or move it aside, pairings won't be saved"
                        );
                    }
                }
                Pairings::default()
            }
        };
        let file = Self {
            path: writable.then_some(path),
            saved: Some(pairings.clone()),
        };
        (file, pairings)
    }

    /// Write the list, unless the file already holds it.
    ///
    /// # Errors
    ///
    /// Any failed step. The next call writes again, even if the list has gone
    /// back to what was saved before.
    pub(crate) fn save(&mut self, pairings: &Pairings) -> io::Result<()> {
        let Some(ref path) = self.path else {
            return Ok(());
        };
        if self.saved.as_ref() == Some(pairings) {
            return Ok(());
        }
        // Forget the old list first. A failure after the rename leaves the new
        // one in the file, so the old one can't be trusted.
        self.saved = None;
        write(path, pairings)?;
        self.saved = Some(pairings.clone());
        Ok(())
    }
}

/// `None` if what's at `path` isn't a regular file. Symlinks aren't followed.
fn read(path: &Path) -> io::Result<Option<Pairings>> {
    let found = fs::symlink_metadata(path)?;
    if found.is_symlink() {
        return Ok(None);
    }
    // Opening a pipe blocks, which the caller reports like a stuck disk.
    let mut file = match File::open(path) {
        Ok(file) => file,
        // A socket can't be opened.
        Err(_) if !found.is_file() => return Ok(None),
        Err(err) => return Err(err),
    };
    // Checked before reading, since a device such as /dev/zero never ends.
    if !file.metadata()?.is_file() {
        return Ok(None);
    }
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    parse(&text)
        .map(Some)
        .map_err(|reason| io::Error::new(io::ErrorKind::InvalidData, reason))
}

fn parse(text: &str) -> Result<Pairings, String> {
    let data: FileData = serde_json::from_str(text).map_err(|err| err.to_string())?;
    let mut pairings = Pairings::default();
    for entry in data.pairings {
        let zone = entry.zone;
        let unit_id =
            UnitId::from_hex(&entry.unit_id).map_err(|_| format!("bad unit ID for zone {zone}"))?;
        let sensor_uid = parse_sensor_uid(&entry.sensor_uid)
            .ok_or_else(|| format!("bad sensor ID for zone {zone}"))?;
        if !ZONES.contains(&zone) {
            return Err(format!("zone {zone} is out of range"));
        }
        let pairing = Pairing {
            unit_id,
            zone,
            sensor_uid,
        };
        // Anything but a new entry means the file breaks the list's rules.
        if pairings.apply(pairing) != Change::Learned {
            return Err(format!(
                "blank sensor ID, or zone or sensor listed twice, at zone {zone}"
            ));
        }
    }
    Ok(pairings)
}

/// A sensor ID as the file and the logs show it.
pub(crate) fn sensor_hex([a, b, c]: [u8; 3]) -> String {
    format!("{a:02x}{b:02x}{c:02x}")
}

fn parse_sensor_uid(text: &str) -> Option<[u8; 3]> {
    // from_str_radix on its own would accept a leading '+'.
    if text.len() != 6 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let [_, a, b, c] = u32::from_str_radix(text, 16).ok()?.to_be_bytes();
    Some([a, b, c])
}

/// Replace the file in one step, so a crash leaves the old or the new list.
fn write(path: &Path, pairings: &Pairings) -> io::Result<()> {
    // A link or a directory could have been put there since the load.
    if fs::symlink_metadata(path).is_ok_and(|found| !found.is_file()) {
        return Err(io::Error::other("the path isn't a regular file"));
    }
    let data = FileData {
        pairings: pairings
            .0
            .iter()
            .map(|p| FileEntry {
                unit_id: p.unit_id.to_string(),
                zone: p.zone,
                sensor_uid: sensor_hex(p.sensor_uid),
            })
            .collect(),
    };
    let json = serde_json::to_vec(&data)?;
    // The configured path is absolute, so it has a parent.
    let dir = path.parent().unwrap_or_else(|| Path::new("/"));
    fs::create_dir_all(dir)?;
    let temp = with_suffix(path, ".tmp");
    let mut file = File::create(&temp)?;
    file.write_all(&json)?;
    file.sync_all()?;
    fs::rename(&temp, path)?;
    File::open(dir)?.sync_all()
}

/// Rename a bad file to the first free `.corrupt-N` name beside it.
fn move_aside(path: &Path) -> io::Result<PathBuf> {
    let mut n = 1_u32;
    loop {
        let kept = with_suffix(path, &format!(".corrupt-{n}"));
        match fs::symlink_metadata(&kept) {
            Ok(_) => n += 1,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                fs::rename(path, &kept)?;
                return Ok(kept);
            }
            Err(err) => return Err(err),
        }
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    name.into()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
pub(crate) mod tests {
    use super::*;
    use aa_mailbox::encode_payload;
    use serde_json::json;
    use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, symlink};
    use std::os::unix::net::UnixListener;
    use std::process::Command;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;

    const SENSOR_A: [u8; 3] = [0xa1, 0xb2, 0xc3];
    const SENSOR_B: [u8; 3] = [0x0d, 0x0e, 0x0f];
    const ONE_ENTRY: &str = r#"{"pairings":[{"unit_id":"abcde","zone":1,"sensor_uid":"a1b2c3"}]}"#;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let dir = std::env::temp_dir().join(format!(
                "cb-daemon-pairings-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }

        fn file(&self) -> PathBuf {
            self.0.join("sensor-pairings.json")
        }

        fn names(&self) -> Vec<String> {
            let mut names: Vec<_> = fs::read_dir(&self.0)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Log {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Run `work` and return its result with what it logged on this thread.
    pub(crate) fn logged<T>(work: impl FnOnce() -> T) -> (T, String) {
        // With only one subscriber registered, tracing lets whichever thread
        // hits a log line first decide if it's ever enabled. A second one stops
        // parallel tests from switching our lines off.
        let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let result = tracing::subscriber::with_default(subscriber, work);
        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        (result, text)
    }

    fn unit() -> UnitId {
        UnitId::from_hex("abcde").unwrap()
    }

    fn pairing(zone: u8, sensor_uid: [u8; 3]) -> Pairing {
        Pairing {
            unit_id: unit(),
            zone,
            sensor_uid,
        }
    }

    fn list(entries: &[(u8, [u8; 3])]) -> Pairings {
        let mut pairings = Pairings::default();
        for &(zone, uid) in entries {
            pairings.apply(pairing(zone, uid));
        }
        pairings
    }

    fn inode(path: &Path) -> u64 {
        fs::metadata(path).unwrap().ino()
    }

    #[test]
    fn reads_register_12_writes_for_zones_1_to_10() {
        for zone in [1, 10] {
            let record = pairing(zone, SENSOR_A).to_record();
            assert_eq!(Pairing::from_write(&record), Some(pairing(zone, SENSOR_A)));
        }
        let blank = pairing(2, BLANK);
        assert_eq!(Pairing::from_write(&blank.to_record()), Some(blank));
    }

    #[test]
    fn ignores_everything_else() {
        let good = pairing(1, SENSOR_A).to_record();
        let mut other_type = good.clone();
        other_type.unit_type = UnitType::new(0x02);
        let mut from_cb = good.clone();
        from_cb.dest = Dest::Tablet;
        let mut other_reg = good;
        other_reg.reg = RegId::new(0x13);
        let zone_0 = pairing(0, SENSOR_A).to_record();
        let zone_11 = pairing(11, SENSOR_A).to_record();
        for record in [other_type, from_cb, other_reg, zone_0, zone_11] {
            assert_eq!(Pairing::from_write(&record), None, "{record:?}");
        }
    }

    #[test]
    fn raw_write_with_extra_bytes_reads_like_a_typed_one() {
        let mut record = pairing(3, SENSOR_A).to_record();
        record.data[4..].copy_from_slice(&[1, 2, 3]);
        assert_eq!(Pairing::from_write(&record), Some(pairing(3, SENSOR_A)));
    }

    #[test]
    fn replay_matches_a_typed_client_write() {
        let record = pairing(7, SENSOR_A).to_record();
        let payload = json!({"sensor_uid": "a1b2c3", "zone": 7});
        assert_eq!(record.data, encode_payload(PAIRING_REG, &payload).unwrap());
        assert_eq!(record.to_wire(), "0701abcde12a1b2c307000000");
    }

    #[test]
    fn newest_write_wins() {
        let mut pairings = Pairings::default();
        assert_eq!(pairings.apply(pairing(1, SENSOR_A)), Change::Learned);
        assert_eq!(pairings.apply(pairing(1, SENSOR_A)), Change::Nothing);
        assert_eq!(pairings.apply(pairing(1, SENSOR_B)), Change::Changed);
        assert_eq!(pairings.as_slice(), [pairing(1, SENSOR_B)]);
    }

    #[test]
    fn moving_a_sensor_removes_its_old_entry() {
        let mut pairings = list(&[(1, SENSOR_A)]);
        assert_eq!(pairings.apply(pairing(2, SENSOR_A)), Change::Changed);
        assert_eq!(pairings, list(&[(2, SENSOR_A)]));

        // Onto an occupied zone: both old entries go.
        let mut pairings = list(&[(1, SENSOR_A), (2, SENSOR_B)]);
        assert_eq!(pairings.apply(pairing(2, SENSOR_A)), Change::Changed);
        assert_eq!(pairings, list(&[(2, SENSOR_A)]));
    }

    #[test]
    fn units_have_their_own_zones_but_share_sensors() {
        let other = Pairing {
            unit_id: UnitId::from_hex("00001").unwrap(),
            ..pairing(1, SENSOR_B)
        };
        let mut pairings = list(&[(1, SENSOR_A)]);
        assert_eq!(pairings.apply(other), Change::Learned);
        assert_eq!(pairings.as_slice(), [other, pairing(1, SENSOR_A)]);

        let moved = Pairing {
            sensor_uid: SENSOR_A,
            ..other
        };
        assert_eq!(pairings.apply(moved), Change::Changed);
        assert_eq!(pairings.as_slice(), [moved]);
    }

    #[test]
    fn blank_id_clears_only_that_zone_and_is_not_stored() {
        let mut pairings = list(&[(1, SENSOR_A), (2, SENSOR_B)]);
        assert_eq!(pairings.apply(pairing(1, BLANK)), Change::Removed);
        assert_eq!(pairings, list(&[(2, SENSOR_B)]));
        assert_eq!(pairings.apply(pairing(1, BLANK)), Change::Nothing);
        assert_eq!(pairings.apply(pairing(3, BLANK)), Change::Nothing);
        assert_eq!(pairings, list(&[(2, SENSOR_B)]));
    }

    #[test]
    fn missing_file_is_empty_quiet_and_not_created() {
        let dir = TempDir::new();
        let path = dir.0.join("state").join("pairings.json");
        let ((mut file, pairings), log) = logged(|| PairingFile::load(path));
        assert_eq!(pairings, Pairings::default());
        assert_eq!(log, "");
        file.save(&pairings).unwrap();
        assert_eq!(dir.names(), Vec::<String>::new());
    }

    #[test]
    fn save_creates_the_directory_and_reloads() {
        let dir = TempDir::new();
        let path = dir.0.join("a").join("b").join("pairings.json");
        let (mut file, _) = PairingFile::load(path.clone());
        let pairings = list(&[(1, SENSOR_A)]);
        file.save(&pairings).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), ONE_ENTRY);
        assert!(!with_suffix(&path, ".tmp").exists());
        assert_eq!(PairingFile::load(path).1, pairings);
    }

    #[test]
    fn order_of_writes_does_not_change_the_file() {
        let dir = TempDir::new();
        let (first, second) = (dir.0.join("1.json"), dir.0.join("2.json"));
        PairingFile::load(first.clone())
            .0
            .save(&list(&[(1, SENSOR_A), (2, SENSOR_B)]))
            .unwrap();
        PairingFile::load(second.clone())
            .0
            .save(&list(&[(2, SENSOR_B), (1, SENSOR_A)]))
            .unwrap();
        assert_eq!(fs::read(first).unwrap(), fs::read(second).unwrap());
    }

    #[test]
    fn unchanged_list_is_not_written() {
        let dir = TempDir::new();
        let path = dir.file();
        let (mut file, _) = PairingFile::load(path.clone());
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        // Every write renames a new file into place, so the inode shows it.
        let saved = inode(&path);
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert_eq!(inode(&path), saved);
        file.save(&list(&[(1, SENSOR_B)])).unwrap();
        assert_ne!(inode(&path), saved);
        file.save(&Pairings::default()).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), r#"{"pairings":[]}"#);
    }

    #[test]
    fn loaded_list_is_not_written_back() {
        let dir = TempDir::new();
        let path = dir.file();
        // Spaced and out of order, as a person might edit it.
        let text = r#"{"pairings": [
            {"unit_id": "abcde", "zone": 2, "sensor_uid": "0D0E0F"},
            {"unit_id": "abcde", "zone": 1, "sensor_uid": "a1b2c3"}
        ]}"#;
        fs::write(&path, text).unwrap();
        let loaded = inode(&path);
        let ((mut file, pairings), log) = logged(|| PairingFile::load(path.clone()));
        assert_eq!(pairings, list(&[(1, SENSOR_A), (2, SENSOR_B)]));
        assert_eq!(log, "");
        file.save(&pairings).unwrap();
        assert_eq!(inode(&path), loaded);
        assert_eq!(fs::read_to_string(&path).unwrap(), text);
    }

    /// Save A, break saving with `block`, fail to save B, then `unblock`.
    fn check_failed_save(block: impl FnOnce(&Path), unblock: impl FnOnce(&Path)) {
        let dir = TempDir::new();
        let path = dir.file();
        let temp = with_suffix(&path, ".tmp");
        let (mut file, _) = PairingFile::load(path.clone());
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        let saved = inode(&path);

        block(&temp);
        assert!(file.save(&list(&[(1, SENSOR_B)])).is_err());
        assert_eq!(inode(&path), saved);
        assert_eq!(fs::read_to_string(&path).unwrap(), ONE_ENTRY);
        unblock(&temp);

        // Even the list saved before the failure is written again.
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert_ne!(inode(&path), saved);
        let rewritten = inode(&path);
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert_eq!(inode(&path), rewritten);
    }

    #[test]
    fn failed_create_keeps_the_previous_file() {
        check_failed_save(
            |temp| fs::create_dir(temp).unwrap(),
            |temp| fs::remove_dir(temp).unwrap(),
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn failed_write_keeps_the_previous_file() {
        // /dev/full fails every write with "no space left", even for root. The
        // failed save leaves the link there, so remove it.
        check_failed_save(
            |temp| symlink("/dev/full", temp).unwrap(),
            |temp| fs::remove_file(temp).unwrap(),
        );
    }

    #[test]
    fn a_save_does_not_replace_a_link_or_directory_put_there_later() {
        let dir = TempDir::new();
        let path = dir.file();
        let (mut file, _) = PairingFile::load(path.clone());
        let pairings = list(&[(1, SENSOR_A)]);

        fs::create_dir(&path).unwrap();
        assert!(file.save(&pairings).is_err());
        assert!(path.is_dir());
        fs::remove_dir(&path).unwrap();

        let target = dir.0.join("elsewhere");
        symlink(&target, &path).unwrap();
        assert!(file.save(&pairings).is_err());
        assert_eq!(fs::read_link(&path).unwrap(), target);
        assert_eq!(dir.names(), ["sensor-pairings.json"]);
        fs::remove_file(&path).unwrap();

        file.save(&pairings).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), ONE_ENTRY);
    }

    fn entry(unit_id: &str, zone: u8, sensor_uid: &str) -> String {
        format!(r#"{{"unit_id":"{unit_id}","zone":{zone},"sensor_uid":"{sensor_uid}"}}"#)
    }

    fn file_of(entries: &[String]) -> Vec<u8> {
        format!(r#"{{"pairings":[{}]}}"#, entries.join(",")).into_bytes()
    }

    #[test]
    fn corrupt_file_is_moved_aside() {
        let good = entry("abcde", 1, "a1b2c3");
        let cases: Vec<Vec<u8>> = vec![
            Vec::new(),
            b"{\"pairings\": [".to_vec(),
            b"{}".to_vec(),
            b"\xff\xfe".to_vec(),
            file_of(&[entry("abcdg", 1, "a1b2c3")]),
            file_of(&[entry("abcd", 1, "a1b2c3")]),
            file_of(&[entry("abcde", 1, "a1b2cg")]),
            file_of(&[entry("abcde", 1, "a1b2")]),
            file_of(&[entry("abcde", 1, "+1b2c3")]),
            file_of(&[entry("abcde", 0, "a1b2c3")]),
            file_of(&[entry("abcde", 11, "a1b2c3")]),
            file_of(&[entry("abcde", 1, "000000")]),
            file_of(&[good.clone(), good.clone()]),
            file_of(&[good.clone(), entry("abcde", 1, "0d0e0f")]),
            file_of(&[good.clone(), entry("abcde", 2, "a1b2c3")]),
            file_of(&[good, entry("00001", 2, "a1b2c3")]),
        ];
        for bytes in cases {
            let case = String::from_utf8_lossy(&bytes).into_owned();
            let dir = TempDir::new();
            let path = dir.file();
            fs::write(&path, &bytes).unwrap();
            let ((mut file, pairings), log) = logged(|| PairingFile::load(path.clone()));
            assert_eq!(pairings, Pairings::default(), "{case}");
            assert!(log.contains("WARN"), "{case}: {log}");
            assert_eq!(dir.names(), ["sensor-pairings.json.corrupt-1"], "{case}");
            let kept = with_suffix(&path, ".corrupt-1");
            assert_eq!(fs::read(kept).unwrap(), bytes, "{case}");
            // Saving carries on as normal.
            file.save(&list(&[(1, SENSOR_B)])).unwrap();
            assert_eq!(PairingFile::load(path).1, list(&[(1, SENSOR_B)]), "{case}");
        }
    }

    #[test]
    fn earlier_kept_copies_are_not_replaced() {
        let dir = TempDir::new();
        let path = dir.file();
        for text in ["first", "second"] {
            fs::write(&path, text).unwrap();
            PairingFile::load(path.clone());
        }
        let kept = |n: u8| fs::read_to_string(with_suffix(&path, &format!(".corrupt-{n}")));
        assert_eq!(kept(1).unwrap(), "first");
        assert_eq!(kept(2).unwrap(), "second");
    }

    #[test]
    fn a_directory_is_left_alone() {
        // The directory could be anything, such as /var/lib from a path cut
        // short.
        let dir = TempDir::new();
        let other = dir.file().join("other-service");
        fs::create_dir_all(&other).unwrap();
        let ((mut file, pairings), log) = logged(|| PairingFile::load(dir.file()));
        assert_eq!(pairings, Pairings::default());
        assert!(log.contains("WARN"), "{log}");
        assert!(other.is_dir());
        assert_eq!(dir.names(), ["sensor-pairings.json"]);
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert_eq!(dir.names(), ["sensor-pairings.json"]);
    }

    #[test]
    fn a_socket_is_left_alone() {
        // A socket can't be opened (a directory can). A device would be nearer
        // a real mistake, but a broken check run as root could then harm the
        // machine's own.
        let dir = TempDir::new();
        // A socket's whole path has to be under 108 bytes, so keep it short.
        let path = dir.0.join("s");
        let _socket = UnixListener::bind(&path).unwrap();
        let ((mut file, pairings), log) = logged(|| PairingFile::load(path.clone()));
        assert_eq!(pairings, Pairings::default());
        assert!(log.contains("WARN"), "{log}");
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());
        assert_eq!(dir.names(), ["s"]);
    }

    #[test]
    fn a_pipe_is_not_read() {
        let dir = TempDir::new();
        let path = dir.file();
        let made = Command::new("mkfifo").arg(&path).status().unwrap();
        assert!(made.success());
        let writer = path.clone();
        let writer = thread::spawn(move || {
            // Fails if the reader has closed its end first, which is fine.
            let _ = fs::write(writer, ONE_ENTRY);
        });
        let ((_, pairings), log) = logged(|| PairingFile::load(path.clone()));
        writer.join().unwrap();
        assert_eq!(pairings, Pairings::default());
        assert!(log.contains("WARN"), "{log}");
        assert!(fs::symlink_metadata(&path).unwrap().file_type().is_fifo());
    }

    #[test]
    fn a_symlink_and_its_target_are_left_alone() {
        // A good list, a bad file, and no file at all.
        for text in [Some(ONE_ENTRY), Some("bad"), None] {
            let dir = TempDir::new();
            let (path, target) = (dir.file(), dir.0.join("target.json"));
            if let Some(text) = text {
                fs::write(&target, text).unwrap();
            }
            symlink(&target, &path).unwrap();
            let names = dir.names();
            let ((mut file, pairings), log) = logged(|| PairingFile::load(path.clone()));
            assert_eq!(pairings, Pairings::default(), "{text:?}");
            assert!(log.contains("WARN"), "{log}");
            file.save(&list(&[(1, SENSOR_B)])).unwrap();
            assert_eq!(dir.names(), names);
            assert_eq!(fs::read_link(&path).unwrap(), target);
            assert_eq!(fs::read_to_string(&target).ok().as_deref(), text);
        }
    }

    #[test]
    fn a_load_given_up_on_leaves_a_bad_file_alone() {
        let dir = TempDir::new();
        let path = dir.file();
        fs::write(&path, "bad").unwrap();
        let (mut file, _) = PairingFile::load_unless(path.clone(), || true);
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "bad");
        assert_eq!(dir.names(), ["sensor-pairings.json"]);
    }

    #[test]
    fn bad_file_that_cannot_be_moved_is_never_written() {
        // The name fits the 255 byte limit, and so would the temporary file's,
        // but the kept copy's doesn't. So only the rename aside fails.
        let dir = TempDir::new();
        let name = "p".repeat(250);
        let path = dir.0.join(&name);
        fs::write(&path, "bad").unwrap();
        let ((mut file, mut pairings), log) = logged(|| PairingFile::load(path.clone()));
        assert_eq!(pairings, Pairings::default());
        assert!(log.contains("WARN"), "{log}");

        pairings.apply(pairing(1, SENSOR_A));
        file.save(&pairings).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "bad");
        // Still not written once the bad file is out of the way.
        fs::remove_file(&path).unwrap();
        file.save(&pairings).unwrap();
        assert_eq!(dir.names(), Vec::<String>::new());
    }

    #[test]
    fn parent_that_is_a_file_disables_saving() {
        let dir = TempDir::new();
        let parent = dir.0.join("state");
        fs::write(&parent, "").unwrap();
        let (mut file, pairings) = PairingFile::load(parent.join("pairings.json"));
        assert_eq!(pairings, Pairings::default());
        fs::remove_file(&parent).unwrap();
        file.save(&list(&[(1, SENSOR_A)])).unwrap();
        assert!(!parent.exists());
    }
}
