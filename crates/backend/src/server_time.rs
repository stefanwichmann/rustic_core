//! The time a server gives with its answers, for an application to compare
//! with this machine's.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::SystemTime,
};

/// A server's time and this machine's at one moment: when an answer came.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerTime {
    /// The time the answer's `Date` gives, in whole seconds.
    pub server: SystemTime,
    /// This machine's time when the answer's headers were read.
    pub local: SystemTime,
}

/// Holds the server's time of the last answer that gave one.
///
/// A REST, S3 or Dropbox backend built with it notes each answer's `Date`,
/// whatever the answer's status. Requests run in parallel, and the last answer to
/// come decides: each time stands beside this machine's of the same moment,
/// so every pair is true, and the newest also shows a clock that was set
/// meanwhile. An answer without a usable `Date` leaves the last one, and so
/// does one from a cache, which carries the `Date` it was first given.
#[derive(Debug, Default)]
pub struct ServerClock(Mutex<Option<ServerTime>>);

impl ServerClock {
    /// A clock no answer has set yet.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// The time the last answer with a usable `Date` gave, or `None` when
    /// there was none.
    #[must_use]
    pub fn latest(&self) -> Option<ServerTime> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes the `Date` of an answer that has just come, and returns it with
    /// this machine's time, or `None` when it is missing or malformed, or
    /// older than the answer's coming by its `Age`. An `Age` that is no
    /// number counts as old, since only a cache sends one.
    #[cfg(feature = "reqwest")]
    pub fn note(&self, headers: &reqwest::header::HeaderMap) -> Option<ServerTime> {
        use reqwest::header::{AGE, DATE};

        if headers.get(AGE).is_some_and(|age| age != "0") {
            return None;
        }
        let date = headers.get(DATE)?.to_str().ok()?;
        let date = jiff::fmt::rfc2822::DateTimeParser::new()
            .parse_timestamp(date)
            .ok()?;
        let server = SystemTime::try_from(date).ok()?;
        // This machine's time is read under the lock, so the pair kept is
        // the newest.
        let mut latest = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let time = ServerTime {
            server,
            local: SystemTime::now(),
        };
        *latest = Some(time);
        Some(time)
    }
}

#[cfg(all(test, feature = "reqwest"))]
mod tests {
    use std::time::Duration;

    use reqwest::header::{AGE, DATE, HeaderMap, HeaderValue};
    use rstest::rstest;

    use super::*;

    fn dated(date: &'static str) -> HeaderMap {
        HeaderMap::from_iter([(DATE, HeaderValue::from_static(date))])
    }

    #[test]
    fn a_date_is_kept_beside_this_machines_time() {
        let clock = ServerClock::new();
        assert_eq!(clock.latest(), None);

        let before = SystemTime::now();
        let time = clock.note(&dated("Tue, 29 Dec 2026 15:04:51 GMT")).unwrap();
        assert_eq!(
            time.server,
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_798_556_691)
        );
        assert!(before <= time.local && time.local <= SystemTime::now());
        assert_eq!(clock.latest(), Some(time));

        let later = clock.note(&dated("Tue, 29 Dec 2026 15:04:52 GMT"));
        assert_eq!(clock.latest(), later);
        assert_eq!(
            later.unwrap().server,
            time.server + Duration::from_secs(1),
            "the last answer decides"
        );
    }

    #[rstest]
    #[case("0", true)]
    #[case("1", false)]
    #[case("3600", false)]
    #[case("old", false)]
    fn a_cached_answers_date_is_not_its_time(#[case] age: &'static str, #[case] noted: bool) {
        let clock = ServerClock::new();
        let kept = clock.note(&dated("Tue, 29 Dec 2026 15:04:51 GMT"));
        let mut headers = dated("Tue, 29 Dec 2026 14:04:51 GMT");
        _ = headers.insert(AGE, HeaderValue::from_static(age));
        let time = clock.note(&headers);
        assert_eq!(time.is_some(), noted);
        assert_eq!(clock.latest(), time.or(kept));
    }

    #[rstest]
    #[case(None)]
    #[case(Some(""))]
    #[case(Some("yesterday"))]
    #[case(Some("1798556691"))]
    #[case(Some("Tue, 29 Dec 2026 25:04:51 GMT"))]
    fn an_answer_without_a_usable_date_leaves_the_last(#[case] date: Option<&'static str>) {
        let headers = date.map(dated).unwrap_or_default();
        let clock = ServerClock::new();
        assert_eq!(clock.note(&headers), None);
        assert_eq!(clock.latest(), None);

        let kept = clock.note(&dated("Tue, 29 Dec 2026 15:04:51 GMT"));
        assert_eq!(clock.note(&headers), None);
        assert_eq!(clock.latest(), kept);
    }
}
