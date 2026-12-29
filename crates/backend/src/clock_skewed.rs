//! Tells an S3 request refused for its time from a refused credential, as a
//! typed error in the source chain, and notes the server's time.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use futures_util::stream;
use opendal::{Buffer, HttpBody, HttpTransport};
use reqwest::{StatusCode, header::HeaderMap};
use thiserror::Error;

use crate::{
    server_time::{ServerClock, ServerTime},
    wrong_region::element,
};

/// How far a request's time may lie from the service's, as AWS documents it
/// for a signed request.
const ALLOWED_SKEW: Duration = Duration::from_mins(15);

/// An S3 service refused a request because the time it is signed with lies
/// too far from the service's own.
///
/// The `OpenDAL` backend puts it in the source chain of the error a refused
/// request ends with.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("the time the request is signed with lies too far from the service's: {}{}",
    .code.as_ref().map_or_else(|| "a 403 without a body, inferred from its Date".to_string(), |code| format!("a 403 with the code {code}")),
    .request_id.as_ref().map_or_else(String::new, |id| format!(", request ID {id}")))]
#[non_exhaustive]
pub struct ClockSkewed {
    /// The service's time, or `None` when the answer had no usable `Date`.
    pub time: Option<ServerTime>,
    /// The S3 error code that says so, or `None` when the refusal is
    /// inferred from `time`.
    pub code: Option<String>,
    /// The ID the service gave the request, from the answer's
    /// `x-amz-request-id`.
    pub request_id: Option<String>,
}

/// When a request was signed: by this machine's clock, as the request says,
/// and by a clock nobody sets, for how long ago that is.
#[derive(Clone, Copy, Debug)]
pub struct Signed {
    time: SystemTime,
    since: Instant,
}

impl Signed {
    /// Reads a request about to be sent from its `x-amz-date`, or returns
    /// `None` for an unsigned one.
    #[must_use]
    pub fn of(headers: &HeaderMap) -> Option<Self> {
        let time: jiff::Timestamp = headers.get("x-amz-date")?.to_str().ok()?.parse().ok()?;
        Some(Self {
            time: time.try_into().ok()?,
            since: Instant::now(),
        })
    }

    /// Whether `server`, the time of the answer that has just come, lies more
    /// than `ALLOWED_SKEW` from every moment between the signing and now, so
    /// that neither a slow upload nor a clock set meanwhile decides it.
    fn is_skewed(&self, server: SystemTime) -> bool {
        let now = self.time + self.since.elapsed();
        let beyond = |later: SystemTime, earlier: SystemTime| {
            later
                .duration_since(earlier)
                .is_ok_and(|skew| skew > ALLOWED_SKEW)
        };
        beyond(self.time, server) || beyond(server, now)
    }
}

impl ClockSkewed {
    /// Reads an S3 service's answer, or returns `None` when it is no such
    /// refusal.
    ///
    /// A refusal is a `403` whose S3 error code is `RequestTimeTooSkewed`, or
    /// a `403` without a body, as an answer to a `HEAD` has none, to a
    /// request `signed` more than 15 minutes from `time`, the answer's. The
    /// second is inferred: a wrong key reads as the same while the clock is
    /// that far off.
    #[must_use]
    pub fn from_answer(
        status: StatusCode,
        headers: &HeaderMap,
        body: &[u8],
        time: Option<ServerTime>,
        signed: Option<Signed>,
    ) -> Option<Self> {
        if status != StatusCode::FORBIDDEN {
            return None;
        }
        let body = String::from_utf8_lossy(body);
        let code = element(&body, "Code").filter(|code| *code == "RequestTimeTooSkewed");
        let inferred = body.is_empty()
            && matches!((signed, time), (Some(signed), Some(time)) if signed.is_skewed(time.server));
        (code.is_some() || inferred).then(|| Self {
            time,
            code: code.map(str::to_string),
            request_id: headers
                .get("x-amz-request-id")
                .and_then(|id| id.to_str().ok())
                .map(str::to_string),
        })
    }
}

/// An HTTP transport for an S3 service that notes each answer's time, fails
/// a request refused for its time with a [`ClockSkewed`] and hands on every
/// other answer unchanged.
pub(crate) struct ClockCheckedTransport<T> {
    pub(crate) inner: T,
    pub(crate) clock: Arc<ServerClock>,
}

impl<T: HttpTransport> HttpTransport for ClockCheckedTransport<T> {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        let signed = Signed::of(request.headers());
        let response = self.inner.fetch(request).await?;
        let time = self.clock.note(response.headers());
        if response.status() != StatusCode::FORBIDDEN {
            return Ok(response);
        }
        let (parts, mut body) = response.into_parts();
        let body = body.to_buffer().await?;
        if let Some(refusal) =
            ClockSkewed::from_answer(parts.status, &parts.headers, &body.to_bytes(), time, signed)
        {
            // Permanent, as `OpenDAL` makes a new error: a retry is signed by
            // the same clock.
            return Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "the S3 service refused the request's time",
            )
            .set_source(refusal));
        }
        let body = HttpBody::new(stream::iter([Ok(body)]), None);
        Ok(http::Response::from_parts(parts, body))
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use reqwest::header::DATE;
    use rstest::rstest;

    use super::*;

    const SKEWED: &str = "<Error><Code>RequestTimeTooSkewed</Code></Error>";
    const DENIED: &str = "<Error><Code>AccessDenied</Code></Error>";

    /// Answers every request with one status, `Date` and body.
    struct Answering(u16, Option<String>, &'static str);

    impl HttpTransport for Answering {
        fn fetch(
            &self,
            _: http::Request<Buffer>,
        ) -> impl Future<Output = opendal::Result<http::Response<HttpBody>>> + Send {
            let mut response = http::Response::builder().status(self.0);
            if let Some(date) = &self.1 {
                response = response.header(DATE, date);
            }
            response = response.header("x-amz-request-id", "4442587FB7D0A2F9");
            let body = HttpBody::new(stream::iter([Ok(Buffer::from(self.2))]), None);
            std::future::ready(Ok(response.body(body).unwrap()))
        }
    }

    fn block_on<T>(future: impl Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    /// The time `minutes` from now, as `format` writes it.
    fn in_minutes(minutes: i64, format: &str) -> String {
        (jiff::Timestamp::now() + jiff::SignedDuration::from_mins(minutes))
            .strftime(format)
            .to_string()
    }

    fn date(minutes: i64) -> String {
        in_minutes(minutes, "%a, %d %b %Y %T GMT")
    }

    /// What a request signed now ends with, and the time noted.
    fn fetched(
        answer: Answering,
        signed: bool,
    ) -> (
        opendal::Result<http::Response<HttpBody>>,
        Option<ServerTime>,
    ) {
        let transport = ClockCheckedTransport {
            inner: answer,
            clock: ServerClock::new(),
        };
        let mut request = http::Request::new(Buffer::new());
        if signed {
            let now = in_minutes(0, "%Y%m%dT%H%M%SZ").parse().unwrap();
            _ = request.headers_mut().insert("x-amz-date", now);
        }
        let answer = block_on(transport.fetch(request));
        (answer, transport.clock.latest())
    }

    #[rstest]
    #[case(Some(date(60)), SKEWED)]
    #[case(Some(date(-60)), SKEWED)]
    #[case(Some(date(0)), SKEWED)]
    #[case(None, SKEWED)]
    #[case(Some("yesterday".to_string()), SKEWED)]
    #[case(Some(date(60)), "")]
    #[case(Some(date(-60)), "")]
    #[case(Some(date(17)), "")]
    fn a_refused_time_is_a_typed_permanent_error(
        #[case] date: Option<String>,
        #[case] body: &'static str,
    ) {
        let (answer, noted) = fetched(Answering(403, date, body), true);
        let error = answer.err().unwrap();
        let refusal = error.source().unwrap().downcast_ref::<ClockSkewed>();
        assert_eq!(refusal.unwrap().time, noted);
        assert!(error.is_permanent());
        let means = if body.is_empty() {
            "a 403 without a body, inferred from its Date"
        } else {
            "a 403 with the code RequestTimeTooSkewed"
        };
        let details = format!("{means}, request ID 4442587FB7D0A2F9");
        assert!(error.to_string().ends_with(&details), "{error}");
    }

    #[rstest]
    #[case(403, Some(date(0)), "", true)]
    #[case(403, Some(date(13)), "", true)]
    #[case(403, Some(date(-13)), "", true)]
    #[case(403, None, "", true)]
    #[case(403, Some("yesterday".to_string()), "", true)]
    #[case(403, Some(date(60)), DENIED, true)]
    #[case(403, Some(date(60)), "<html>a proxy's page</html>", true)]
    #[case(403, Some(date(60)), "", false)]
    #[case(400, Some(date(60)), "", true)]
    #[case(200, Some(date(60)), SKEWED, true)]
    fn any_other_answer_is_handed_on_unchanged(
        #[case] status: u16,
        #[case] date: Option<String>,
        #[case] body: &'static str,
        #[case] signed: bool,
    ) {
        let (answer, _) = fetched(Answering(status, date.clone(), body), signed);
        let mut response = answer.unwrap();
        assert_eq!(response.status(), status);
        let header = response.headers().get(DATE).cloned();
        assert_eq!(
            header.map(|value| value.to_str().unwrap().to_string()),
            date
        );
        let read = block_on(response.body_mut().to_buffer()).unwrap();
        assert_eq!(read.to_vec(), body.as_bytes());
    }

    #[test]
    fn a_long_requests_own_duration_is_no_skew() {
        let time = SystemTime::now();
        let after = |minutes| time + Duration::from_mins(minutes);
        // signed twenty minutes ago
        let Some(since) = Instant::now().checked_sub(Duration::from_mins(20)) else {
            return;
        };
        let signed = Signed { time, since };
        assert!(!signed.is_skewed(after(34)));
        assert!(signed.is_skewed(after(36)));
        assert!(!signed.is_skewed(time - Duration::from_mins(14)));
        assert!(signed.is_skewed(time - Duration::from_mins(16)));
    }
}
