use std::{borrow::Cow, ops::Deref};

use jiff::{
    Timestamp, ZonedDateTime,
    civil::Time,
    fmt::temporal::{DateTimePrinter, Pieces},
    tz::{Offset, TimeZone},
};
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
    #[must_use]
    pub fn to_string(source: &ZonedDateTime) -> String {
        DateTimePrinter::new().timestamp_with_offset_to_string(&source.timestamp(), source.offset())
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
        let offset = TimeZone::system().to_offset(*source);
        serializer.collect_str(&source.display_with_offset(offset).to_string())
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
        // how earlier versions read it
        let earlier: ZonedDateTime = read_and_written.parse().unwrap();
        assert_eq!(earlier.timestamp(), NOON.parse::<Timestamp>().unwrap());
    }
}
