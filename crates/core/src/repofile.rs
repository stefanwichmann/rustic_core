use std::{
    borrow::Cow,
    ops::Deref,
    sync::atomic::{AtomicU64, Ordering},
};

use jiff::{
    Timestamp, ZonedDateTime,
    civil::Time,
    fmt::temporal::{DateTimePrinter, Pieces},
    tz::{Offset, TimeZone},
};
use log::warn;
use serde::{Deserialize, Deserializer, Serialize, de, de::DeserializeOwned};
use serde_with::{DeserializeAs, SerializeAs};

pub(crate) mod configfile;
pub(crate) mod indexfile;
pub(crate) mod keyfile;
pub(crate) mod packfile;
pub(crate) mod snapshotfile;

/// Marker trait for repository files which are stored as JSON
pub trait RepoFile: Serialize + DeserializeOwned + Sized + Send + Sync + 'static {
    /// The [`FileType`] associated with the repository file
    const TYPE: FileType;
    /// Indicate whether the files are stored encrypted
    const ENCRYPTED: bool = true;
    /// The Id type associated with the repository file
    type Id: RepoId;
}

/// Marker trait for Ids which identify repository files
pub trait RepoId: Deref<Target = Id> + From<Id> + Sized + Copy + Send + Sync + 'static {
    /// The [`FileType`] associated with Id type
    const TYPE: FileType;
}

#[macro_export]
/// Generate newtypes for `Id`s identifying Repository files
macro_rules! impl_repoid {
    ($a:ident, $b: expr) => {
        $crate::define_new_id_struct!($a, concat!("repository file of type", stringify!($b)));
        impl $crate::repofile::RepoId for $a {
            const TYPE: FileType = $b;
        }
    };
}

#[macro_export]
/// Generate newtypes for `Id`s identifying Repository files implementing `RepoFile`
macro_rules! impl_repofile {
    ($a:ident, $b: expr, $c: ty) => {
        $crate::impl_repoid!($a, $b);
        impl RepoFile for $c {
            const TYPE: FileType = $b;
            type Id = $a;
        }
    };
}

/// helper struct for serializing and deserializing
///
/// This is used in order to stay compatible with the restic repository format.
/// It can be directly used via `serde_as` or by using its methods for parsing and printing.
#[derive(Debug, Clone, Copy)]
pub struct RusticTime;

impl RusticTime {
    /// Best-effort parsing of a string into a `Zoned`.
    ///
    /// An offset alone decides the instant. A zone name beside it is ignored: the rules of a zone
    /// change, and this system may not know it. The zone name counts only where no offset is
    /// given, and `default_zone` where neither is.
    ///
    /// # Errors
    ///
    /// * If the string is no time, or one out of jiff's range.
    /// * If it has no offset, but a time zone this system does not know.
    pub fn parse(
        s: &str,
        default_time: Time,
        default_zone: TimeZone,
    ) -> Result<ZonedDateTime, jiff::Error> {
        Self::parse_or(s, default_time, || Ok(default_zone))
    }

    /// Parses a string that says itself which instant it means, by an offset or a time zone.
    ///
    /// # Errors
    ///
    /// * As [`Self::parse`], and if the string has neither an offset nor a time zone.
    pub(crate) fn parse_exact(s: &str) -> Result<ZonedDateTime, jiff::Error> {
        Self::parse_or(s, Time::MIN, || {
            Err(jiff::Error::from_args(format_args!(
                "the time `{s}` has neither an offset nor a time zone"
            )))
        })
    }

    /// The one reader of times, see [`Self::parse`].
    fn parse_or(
        s: &str,
        default_time: Time,
        default_zone: impl FnOnce() -> Result<TimeZone, jiff::Error>,
    ) -> Result<ZonedDateTime, jiff::Error> {
        let s = cut_fraction(s);
        let pieces = Pieces::parse(&*s)?;
        let time = pieces.time().unwrap_or(default_time);
        let dt = pieces.date().to_datetime(time);
        let Some(offset) = pieces.to_numeric_offset() else {
            let zone = pieces.to_time_zone()?.map_or_else(default_zone, Ok)?;
            return dt.to_zoned_datetime(zone);
        };
        // restic reads no offset of more than a day, and one of a day it cannot write back
        let kept = if offset.seconds().unsigned_abs() < 24 * 60 * 60 {
            offset
        } else {
            Offset::UTC
        };
        Ok(offset
            .to_timestamp(dt)?
            .to_zoned_datetime(TimeZone::fixed(kept)))
    }

    /// Best-effort parsing of a string into a `Zoned`.
    ///
    /// Uses 00:00 if no time is given and the system timezone if no zone is given.
    ///
    /// # Errors
    pub fn parse_system(s: &str) -> Result<ZonedDateTime, jiff::Error> {
        Self::parse(s, Time::MIN, TimeZone::system())
    }

    /// Best-effort parsing of a string into a `Zoned`.
    ///
    /// Uses 00:00 if no time is given and UTC if no zone is given.
    ///
    /// # Errors
    pub fn parse_utc(s: &str) -> Result<ZonedDateTime, jiff::Error> {
        Self::parse(s, Time::MIN, TimeZone::UTC)
    }

    /// Display a `Zoned` in a restic-compatible way, i.e. with offset, but without timezone
    ///
    /// The text gives the exact instant, in the form restic writes: `Z` where there is no offset,
    /// and an offset in whole minutes, as the format has no seconds there.
    #[must_use]
    pub fn to_string(source: &ZonedDateTime) -> String {
        Self::write(source.timestamp(), source.offset())
    }

    /// The one writer of times, see [`Self::to_string`].
    ///
    /// The offset is rounded to a minute first, and the time of day follows from it. Before
    /// standard time offsets have seconds, and without this the instant would be off by them. An
    /// offset restic cannot read, of a day, or with which the year would leave 0000 to 9999, gives
    /// way to `Z`.
    fn write(time: Timestamp, offset: Offset) -> String {
        let seconds = offset.seconds();
        let minutes = (seconds + 30 * seconds.signum()) / 60;
        let offset = Offset::from_seconds(minutes * 60).ok().filter(|offset| {
            minutes != 0
                && minutes.abs() < 24 * 60
                && (0..=9999).contains(&offset.to_datetime(time).year())
        });
        let printer = DateTimePrinter::new();
        offset.map_or_else(
            || printer.timestamp_to_string(&time),
            |offset| printer.timestamp_with_offset_to_string(&time, offset),
        )
    }
}

/// Cuts the fraction of a second after nine digits, as restic does. jiff refuses more.
fn cut_fraction(s: &str) -> Cow<'_, str> {
    const DIGITS: usize = 9;
    let Some(point) = s.find(['.', ',']) else {
        return Cow::Borrowed(s);
    };
    let (kept, fraction) = s.split_at(point + 1);
    let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
    if digits <= DIGITS {
        return Cow::Borrowed(s);
    }
    Cow::Owned([kept, &fraction[..DIGITS], &fraction[digits..]].concat())
}

impl SerializeAs<ZonedDateTime> for RusticTime {
    fn serialize_as<S>(source: &ZonedDateTime, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(&Self::to_string(source))
    }
}

impl<'de> DeserializeAs<'de, ZonedDateTime> for RusticTime {
    fn deserialize_as<D>(deserializer: D) -> Result<ZonedDateTime, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <Cow<'de, str>>::deserialize(deserializer)?;
        Self::parse_utc(&s).map_err(de::Error::custom)
    }
}

impl SerializeAs<Timestamp> for RusticTime {
    fn serialize_as<S>(source: &Timestamp, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&Self::write(*source, TimeZone::system().to_offset(*source)))
    }
}

impl<'de> DeserializeAs<'de, Timestamp> for RusticTime {
    fn deserialize_as<D>(deserializer: D) -> Result<Timestamp, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <Cow<'de, str>>::deserialize(deserializer)?;
        Self::parse_exact(&s)
            .map(|time| time.timestamp())
            .map_err(de::Error::custom)
    }
}

/// A stored time its file can do without: one that cannot be read is unknown, `None`, with a
/// warning, so that it does not cost the file around it.
///
/// Whoever reads such a time has to take `None` for the case that keeps data. The field needs
/// `#[serde(default)]`, as a missing time is unknown too.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SideTime;

impl<T> SerializeAs<Option<T>> for SideTime
where
    RusticTime: SerializeAs<T>,
{
    fn serialize_as<S>(source: &Option<T>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        Option::<RusticTime>::serialize_as(source, serializer)
    }
}

impl<'de, T> DeserializeAs<'de, Option<T>> for SideTime
where
    RusticTime: for<'a> DeserializeAs<'a, T>,
{
    fn deserialize_as<D>(deserializer: D) -> Result<Option<T>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let read: ReadTime<T> = Self::deserialize_as(deserializer)?;
        Ok(read.time)
    }
}

/// A time beside the data as it was read: one its file does not have and one that cannot be read
/// are both unknown, and `unread` tells them apart.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadTime<T = Timestamp> {
    /// The time, if it is known.
    pub(crate) time: Option<T>,
    /// Whether the file gives a time that cannot be read.
    pub(crate) unread: bool,
}

impl<T> Default for ReadTime<T> {
    fn default() -> Self {
        Self {
            time: None,
            unread: false,
        }
    }
}

impl<'de, T> DeserializeAs<'de, ReadTime<T>> for SideTime
where
    RusticTime: for<'a> DeserializeAs<'a, T>,
{
    fn deserialize_as<D>(deserializer: D) -> Result<ReadTime<T>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        Ok(match Option::<RusticTime>::deserialize_as(&value) {
            Ok(time) => ReadTime {
                time,
                unread: false,
            },
            Err(err) => {
                warn_of_unread_time(&value.to_string(), &err.to_string());
                ReadTime {
                    time: None,
                    unread: true,
                }
            }
        })
    }
}

/// Warns that a time is taken for unknown, at the first one, the second, the fourth and so on: a
/// repository can hold as many as three for each file.
fn warn_of_unread_time(value: &str, err: &str) {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let count = COUNT.fetch_add(1, Ordering::Relaxed) + 1;
    if count.is_power_of_two() {
        warn!(
            "taking a time that cannot be read for unknown, {}: {} ({count} so far)",
            shortened(value),
            shortened(err)
        );
    }
}

/// The start of a text that a file holds and that can be of any length.
fn shortened(text: &str) -> Cow<'_, str> {
    const MAX: usize = 100;
    text.char_indices()
        .nth(MAX)
        .map_or(Cow::Borrowed(text), |(end, _)| {
            Cow::Owned(format!("{}...", &text[..end]))
        })
}

// Part of public API
use crate::Id;

pub use {
    crate::{
        backend::{
            ALL_FILE_TYPES, FileType,
            node::{ExtendedAttribute, Metadata, Node, NodeType},
        },
        blob::{ALL_BLOB_TYPES, BlobType, tree::Tree},
    },
    configfile::{Chunker, ConfigFile},
    indexfile::{IndexBlob, IndexFile, IndexId, IndexPack},
    keyfile::{KeyFile, KeyId, MasterKey},
    packfile::{HeaderEntry, PackHeader, PackHeaderLength, PackHeaderRef, PackId},
    snapshotfile::{
        DeleteOption, PathList, SnapshotFile, SnapshotId, SnapshotModification, SnapshotSummary,
        StringList,
    },
};

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_with::de::DeserializeAsWrap;

    use super::*;

    /// 12:00 in Berlin's summer
    const NOON: &str = "2030-07-02T10:00:00Z";

    fn stored<T>(text: &str) -> Result<T, serde_json::Error>
    where
        RusticTime: for<'de> DeserializeAs<'de, T>,
    {
        serde_json::from_value::<DeserializeAsWrap<T, RusticTime>>(text.into())
            .map(DeserializeAsWrap::into_inner)
    }

    fn after(text: &str) -> Result<DeleteOption, serde_json::Error> {
        serde_json::from_value(serde_json::json!({ "After": text }))
    }

    /// Each stored time is read by its offset: a snapshot's, a node's and a deletion date.
    #[rstest]
    #[case::offset_only("2030-07-02T12:00:00+02:00", NOON, 2 * 3600)]
    #[case::zone("2030-07-02T12:00:00+02:00[Europe/Berlin]", NOON, 2 * 3600)]
    #[case::unknown_zone("2030-07-02T12:00:00+02:00[Mars/Phobos]", NOON, 2 * 3600)]
    #[case::disagreeing_offset("2030-07-02T11:00:00+01:00[Europe/Berlin]", NOON, 3600)]
    #[case::offset_as_zone("2030-07-02T12:00:00+02:00[+02:00]", NOON, 2 * 3600)]
    #[case::utc("2030-07-02T10:00:00Z", NOON, 0)]
    #[case::utc_beside_a_zone("2030-07-02T10:00:00Z[Europe/Berlin]", NOON, 0)]
    #[case::zero("2030-07-02T10:00:00+00:00", NOON, 0)]
    #[case::negative_zero("2030-07-02T10:00:00-00:00", NOON, 0)]
    #[case::lower_case("2030-07-02t10:00:00z", NOON, 0)]
    #[case::space("2030-07-02 12:00:00+02:00", NOON, 2 * 3600)]
    #[case::short_offsets("2030-07-02T12:00:00+02", NOON, 2 * 3600)]
    #[case::offset_without_colon("2030-07-02T12:00:00+0200", NOON, 2 * 3600)]
    #[case::leap_second("2030-07-02T10:00:60Z", "2030-07-02T10:00:59Z", 0)]
    #[case::nine_digits(
        "2030-07-02T12:00:00.123456789+02:00",
        "2030-07-02T10:00:00.123456789Z",
        2 * 3600
    )]
    #[case::ten_digits(
        "2030-07-02T12:00:00.1234567899+02:00[Mars/Phobos]",
        "2030-07-02T10:00:00.123456789Z",
        2 * 3600
    )]
    #[case::ten_digits_after_a_comma(
        "2030-07-02T10:00:00,1234567899Z",
        "2030-07-02T10:00:00.123456789Z",
        0
    )]
    #[case::largest_offset("2030-07-03T09:59:00+23:59", NOON, 24 * 3600 - 60)]
    #[case::offset_of_a_day("2030-07-03T10:00:00+24:00", NOON, 0)]
    #[case::offset_beyond_a_day("2030-07-03T11:00:00+25:00", NOON, 0)]
    #[case::offset_with_seconds("1890-07-02T12:53:28+00:53:28", "1890-07-02T12:00:00Z", 3208)]
    #[case::year_zero("0000-01-01T00:00:00Z", "0000-01-01T00:00:00Z", 0)]
    fn the_offset_decides(#[case] text: &str, #[case] instant: &str, #[case] offset: i32) {
        let instant: Timestamp = instant.parse().unwrap();
        let time: ZonedDateTime = stored(text).unwrap();
        assert_eq!(time.timestamp(), instant);
        assert_eq!(time.offset().seconds(), offset);

        assert_eq!(stored::<Timestamp>(text).unwrap(), instant);

        let DeleteOption::After(time) = after(text).unwrap() else {
            panic!("no deletion date")
        };
        assert_eq!(time.timestamp(), instant);
        assert_eq!(time.offset().seconds(), offset);
    }

    /// Without an offset a snapshot's time is read as before: by its zone, or as UTC.
    #[rstest]
    #[case("2030-07-02T12:00:00[Europe/Berlin]", NOON)]
    #[case("2030-07-02T10:00:00", NOON)]
    #[case("2030-07-02", "2030-07-02T00:00:00Z")]
    fn a_time_without_offset(#[case] text: &str, #[case] instant: &str) {
        let instant: Timestamp = instant.parse().unwrap();
        let time: ZonedDateTime = stored(text).unwrap();
        assert_eq!(time.timestamp(), instant);
    }

    #[test]
    fn a_deletion_date_with_a_zone_alone_is_read() {
        assert_eq!(
            after("2030-07-02T12:00:00[Europe/Berlin]").unwrap(),
            after(NOON).unwrap()
        );
    }

    /// A deletion date protects its snapshot, so one that cannot be read is an error: never no
    /// date, and never a guess.
    #[rstest]
    #[case::no_time("soon")]
    #[case::empty("")]
    #[case::no_offset("2030-07-02T12:00:00")]
    #[case::unknown_zone_alone("2030-07-02T12:00:00[Mars/Phobos]")]
    #[case::beyond_jiffs_range("9999-12-31T12:00:00Z")]
    #[case::beyond_every_offset("2030-07-02T12:00:00+26:00")]
    fn an_unreadable_deletion_date_is_an_error(#[case] text: &str) {
        assert!(after(text).is_err());
        assert!(stored::<Timestamp>(text).is_err());
    }

    /// What restic writes for the same time and offset, but where restic would lose the instant.
    #[rstest]
    #[case::utc("UTC", NOON, NOON)]
    #[case::winter_in_britain("Europe/London", "2030-01-02T10:00:00Z", "2030-01-02T10:00:00Z")]
    #[case::summer_in_britain("Europe/London", NOON, "2030-07-02T11:00:00+01:00")]
    #[case::berlin("Europe/Berlin", NOON, "2030-07-02T12:00:00+02:00")]
    #[case::west("America/St_Johns", NOON, "2030-07-02T07:30:00-02:30")]
    #[case::fraction(
        "Europe/Berlin",
        "2030-07-02T10:00:00.123456789Z",
        "2030-07-02T12:00:00.123456789+02:00"
    )]
    #[case::trailing_zeros("UTC", "2030-07-02T10:00:00.120000000Z", "2030-07-02T10:00:00.12Z")]
    #[case::before_standard_time(
        "Europe/Berlin",
        "1890-07-02T12:00:00Z",
        "1890-07-02T12:53:00+00:53"
    )]
    #[case::rounded_up(
        "America/New_York",
        "1880-07-02T12:00:00Z",
        "1880-07-02T07:04:00-04:56"
    )]
    #[case::rounded_to_nothing(
        "Africa/Abidjan",
        "1900-01-01T00:00:00Z",
        "1899-12-31T23:44:00-00:16"
    )]
    #[case::restics_zero_time("Europe/Berlin", "0001-01-01T00:00:00Z", "0001-01-01T00:53:00+00:53")]
    #[case::west_in_year_one(
        "America/New_York",
        "0001-01-01T00:00:00Z",
        "0000-12-31T19:04:00-04:56"
    )]
    #[case::before_year_zero("America/New_York", "0000-01-01T00:00:00Z", "0000-01-01T00:00:00Z")]
    #[case::largest(
        "Asia/Tokyo",
        "9999-12-30T22:00:00.999999999Z",
        "9999-12-31T07:00:00.999999999+09:00"
    )]
    fn a_time_is_written_as_restic_writes_it(
        #[case] zone: &str,
        #[case] instant: &str,
        #[case] text: &str,
    ) {
        let instant: Timestamp = instant.parse().unwrap();
        let zone = TimeZone::get(zone).unwrap();
        assert_eq!(RusticTime::write(instant, zone.to_offset(instant)), text);
        assert_eq!(
            RusticTime::to_string(&instant.to_zoned_datetime(zone)),
            text
        );
        assert_eq!(stored::<Timestamp>(text).unwrap(), instant);
    }

    /// In every zone there is, also before its standard time, a written time gives the instant it
    /// was written for, to earlier versions too, and comes out the same when written again.
    #[test]
    fn a_written_time_keeps_its_instant() {
        let instants: Vec<Timestamp> = [
            "0000-01-01T00:00:00Z",
            "0001-01-01T00:00:00Z",
            "1800-07-02T12:00:00.5Z",
            "1890-07-02T12:00:00.123456789Z",
            "1925-01-02T12:00:00Z",
            "1971-07-02T12:00:00Z",
            NOON,
            "9999-12-30T22:00:00.999999999Z",
        ]
        .map(|text| text.parse().unwrap())
        .into();
        let mut with_seconds = 0;
        for name in jiff::tz::db().available() {
            let zone = TimeZone::get(name.as_str()).unwrap();
            for &instant in &instants {
                let offset = zone.to_offset(instant);
                with_seconds += usize::from(offset.seconds() % 60 != 0);
                let text = RusticTime::write(instant, offset);
                assert_eq!(
                    text.parse::<Timestamp>().unwrap(),
                    instant,
                    "{name}: {text}"
                );
                let read: ZonedDateTime = stored(&text).unwrap();
                assert_eq!(read.timestamp(), instant, "{name}: {text}");
                assert_eq!(RusticTime::to_string(&read), text, "{name}");
                assert!(text.as_bytes()[0].is_ascii_digit(), "{name}: {text}");
            }
        }
        assert!(with_seconds > 100, "{with_seconds}");
    }

    /// An offset of a day, which restic cannot read, and those that round to one or to none.
    #[rstest]
    #[case(24 * 3600, "2030-07-02T10:00:00Z")]
    #[case(24 * 3600 - 1, "2030-07-02T10:00:00Z")]
    #[case(24 * 3600 - 60, "2030-07-03T09:59:00+23:59")]
    #[case(-25 * 3600, "2030-07-02T10:00:00Z")]
    #[case(29, "2030-07-02T10:00:00Z")]
    #[case(-29, "2030-07-02T10:00:00Z")]
    #[case(-30, "2030-07-02T09:59:00-00:01")]
    fn an_offset_is_written_in_whole_minutes(#[case] offset: i32, #[case] text: &str) {
        let offset = Offset::from_seconds(offset).unwrap();
        assert_eq!(RusticTime::write(NOON.parse().unwrap(), offset), text);
    }

    /// A deletion date keeps the form every version reads, which needs a zone in brackets.
    #[test]
    fn a_deletion_date_is_written_as_earlier_versions_read_it() {
        let written = |option: &DeleteOption| {
            serde_json::to_value(option).unwrap()["After"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let berlin = "2030-07-02T12:00:00+02:00[Europe/Berlin]";
        assert_eq!(
            written(&DeleteOption::After(berlin.parse().unwrap())),
            berlin
        );

        let read_and_written = written(&after("2030-07-02T12:00:00+02:00").unwrap());
        assert_eq!(read_and_written, "2030-07-02T12:00:00+02:00[+02:00]");
        let utc = written(&after(NOON).unwrap());
        assert_eq!(utc, "2030-07-02T10:00:00+00:00[UTC]");
        // how earlier versions read it
        for text in [read_and_written, utc] {
            let earlier: ZonedDateTime = text.parse().unwrap();
            assert_eq!(earlier.timestamp(), NOON.parse::<Timestamp>().unwrap());
        }
    }

    /// Values another program may store that are no time to the engine. The first is one restic
    /// writes and reads.
    fn unreadable_times() -> [serde_json::Value; 5] {
        [
            "9999-12-31T12:00:00Z".into(),
            "soon".into(),
            "".into(),
            42.into(),
            serde_json::json!({ "seconds": 1 }),
        ]
    }

    /// Reads `file` with each unreadable time at `field`, with null there and without the field.
    fn read_with_unknown<T: DeserializeOwned>(
        file: &serde_json::Value,
        object: &str,
        field: &str,
    ) -> Vec<T> {
        let read = |value: Option<serde_json::Value>| {
            let mut file = file.clone();
            let fields = file.pointer_mut(object).unwrap().as_object_mut().unwrap();
            match value {
                Some(value) => _ = fields.insert(field.to_string(), value),
                None => _ = fields.remove(field),
            }
            serde_json::from_value(file.clone()).unwrap_or_else(|err| panic!("{file}: {err}"))
        };
        unreadable_times()
            .into_iter()
            .map(Some)
            .chain([Some(serde_json::Value::Null), None])
            .map(read)
            .collect()
    }

    #[test]
    fn a_long_text_is_shortened_for_a_warning() {
        assert_eq!(shortened("2026-07-02"), "2026-07-02");
        let long = "\u{fc}".repeat(101);
        assert_eq!(shortened(&long), format!("{}...", "\u{fc}".repeat(100)));
    }

    #[test]
    fn an_unreadable_node_time_is_unknown() {
        let time = "2030-07-02T12:00:00+02:00";
        let tree = serde_json::json!({ "nodes": [
            { "name": "a", "type": "file", "mtime": time, "atime": time, "ctime": time, "size": 3 },
            { "name": "b", "type": "dir", "mtime": time },
        ] });
        let times = |meta: &Metadata| [meta.mtime, meta.atime, meta.ctime];
        for (unknown, field) in ["mtime", "atime", "ctime"].into_iter().enumerate() {
            for tree in read_with_unknown::<Tree>(&tree, "/nodes/0", field) {
                let mut expected = [Some(NOON.parse().unwrap()); 3];
                expected[unknown] = None;
                assert_eq!(times(&tree.nodes[0].meta), expected, "{field}");
                assert_eq!(tree.nodes[0].meta.size, 3);
                assert_eq!(tree.nodes[1].meta.mtime, Some(NOON.parse().unwrap()));
            }
        }
    }

    /// Only a modification time that was stored and cannot be read is told, and nothing of it is
    /// written.
    #[test]
    fn an_unreadable_modification_time_differs_from_none() {
        let tree = serde_json::json!({ "nodes": [
            { "name": "a", "type": "file", "mtime": NOON, "atime": NOON, "ctime": NOON },
        ] });
        let unread = |field| {
            read_with_unknown::<Tree>(&tree, "/nodes/0", field)
                .iter()
                .map(|tree| tree.nodes[0].meta.mtime_unread)
                .collect::<Vec<_>>()
        };
        // the five values that are no time, null, and no field
        let expected = [true, true, true, true, true, false, false];
        assert_eq!(unread("mtime"), expected);
        assert_eq!(unread("atime"), [false; 7]);
        assert_eq!(unread("ctime"), [false; 7]);

        let mut soon = tree;
        soon["nodes"][0]["mtime"] = "soon".into();
        let node = &serde_json::from_value::<Tree>(soon).unwrap().nodes[0];
        let written = serde_json::to_value(node).unwrap();
        assert!(node.meta.mtime_unread);
        for field in ["mtime", "mtime_unread"] {
            assert!(written.get(field).is_none(), "{written}");
        }
    }

    #[test]
    fn an_unreadable_summary_time_is_unknown() {
        let time = "2030-07-02T12:00:00+02:00";
        let snapshot = serde_json::json!({
            "time": time, "tree": Id::default(), "paths": ["/a"],
            "summary": { "files_new": 7, "backup_start": time, "backup_end": time },
        });
        for snap in read_with_unknown::<SnapshotFile>(&snapshot, "/summary", "backup_start") {
            let summary = snap.summary.unwrap();
            assert_eq!(summary.backup_start, None);
            assert!(summary.backup_end.is_some());
            assert_eq!(summary.files_new, 7);
        }
        for snap in read_with_unknown::<SnapshotFile>(&snapshot, "/summary", "backup_end") {
            let summary = snap.summary.unwrap();
            assert!(summary.backup_start.is_some());
            assert_eq!(summary.backup_end, None);
            let written = serde_json::to_value(&summary).unwrap();
            assert!(written.get("backup_end").is_none(), "{written}");
        }
    }

    /// The snapshot's own time and its deletion date decide what may be removed.
    #[test]
    fn an_unreadable_decisive_time_costs_the_snapshot() {
        let snapshot = serde_json::json!({
            "time": NOON, "tree": Id::default(), "paths": ["/a"], "delete": { "After": NOON },
        });
        assert!(serde_json::from_value::<SnapshotFile>(snapshot.clone()).is_ok());
        for value in ["9999-12-31T12:00:00Z", "soon", ""] {
            for (object, field) in [("", "time"), ("/delete", "After")] {
                let mut snapshot = snapshot.clone();
                snapshot.pointer_mut(object).unwrap()[field] = value.into();
                assert!(
                    serde_json::from_value::<SnapshotFile>(snapshot.clone()).is_err(),
                    "{snapshot}"
                );
            }
        }
    }

    #[test]
    fn an_unreadable_key_time_is_unknown() {
        let key = serde_json::json!({
            "created": NOON, "kdf": "scrypt", "N": 1, "r": 1, "p": 1, "data": "", "salt": "",
        });
        for key in read_with_unknown::<KeyFile>(&key, "", "created") {
            assert_eq!(key.created, None);
        }
    }

    #[test]
    fn an_unreadable_pack_time_is_unknown() {
        let pack = serde_json::json!({ "id": Id::default(), "blobs": [], "time": NOON });
        let index = serde_json::json!({ "packs": [pack], "packs_to_delete": [pack] });
        for index in read_with_unknown::<IndexFile>(&index, "/packs/0", "time") {
            assert_eq!(index.packs[0].time, None);
            assert!(index.packs_to_delete[0].time.is_some());
        }
        for index in read_with_unknown::<IndexFile>(&index, "/packs_to_delete/0", "time") {
            assert!(index.packs[0].time.is_some());
            assert_eq!(index.packs_to_delete[0].time, None);
        }
    }
}
