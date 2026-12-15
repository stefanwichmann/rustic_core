//! Tells an S3 request signed for another region than its bucket's from any
//! other failure, as a typed error in the source chain.
//!
//! `OpenDAL` parses an S3 error's code and message, but keeps the region the
//! service names only in the text its error renders. The `OpenDAL` backend
//! therefore reads it from the answer itself, in a wrapper around its HTTP
//! transport.

use futures_util::stream;
use opendal::{Buffer, HttpBody, HttpTransport};
use reqwest::{StatusCode, header::HeaderMap};
use thiserror::Error;

/// An S3 service refused a request because it is signed for another region
/// than the bucket's, or was sent to another region's endpoint.
///
/// The `OpenDAL` backend puts it in the source chain of the error a refused
/// request ends with.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("the request is signed for another region than the bucket's{}", .region.as_ref().map_or_else(String::new, |region| format!(", `{region}`")))]
#[non_exhaustive]
pub struct WrongRegion {
    /// The bucket's region, from the answer's `x-amz-bucket-region`, or
    /// `None` when the answer does not name it.
    pub region: Option<String>,
}

impl WrongRegion {
    /// Reads an S3 service's answer, or returns `None` when it is no such
    /// refusal.
    ///
    /// A refusal is a `400` whose S3 error code is
    /// `AuthorizationHeaderMalformed`, or a `400` without a code that carries
    /// `x-amz-bucket-region`, as an answer to a `HEAD` has no body. A `301`
    /// is one when it carries the header, under the code `PermanentRedirect`
    /// or none.
    #[must_use]
    pub fn from_answer(status: StatusCode, headers: &HeaderMap, body: &[u8]) -> Option<Self> {
        if !may_refuse(status) {
            return None;
        }
        let region = headers
            .get("x-amz-bucket-region")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let body = String::from_utf8_lossy(body);
        let code = error_code(&body);
        let refused = if status == StatusCode::BAD_REQUEST {
            code == Some("AuthorizationHeaderMalformed") || (code.is_none() && region.is_some())
        } else {
            region.is_some() && matches!(code, None | Some("PermanentRedirect"))
        };
        refused.then_some(Self { region })
    }
}

/// Whether an answer with `status` can be a refusal, so that only such an
/// answer's body is read ahead.
fn may_refuse(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::MOVED_PERMANENTLY
    )
}

/// The code in an S3 error's body, or `None` when it holds none.
fn error_code(body: &str) -> Option<&str> {
    let (_, rest) = body.split_once("<Code>")?;
    let (code, _) = rest.split_once("</Code>")?;
    Some(code).filter(|code| !code.is_empty())
}

/// An HTTP transport for an S3 service that fails a request refused for its
/// region with a [`WrongRegion`] and hands on every other answer unchanged.
pub(crate) struct RegionCheckedTransport<T>(pub(crate) T);

impl<T: HttpTransport> HttpTransport for RegionCheckedTransport<T> {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        let response = self.0.fetch(request).await?;
        if !may_refuse(response.status()) {
            return Ok(response);
        }
        let (parts, mut body) = response.into_parts();
        let body = body.to_buffer().await?;
        if let Some(refusal) =
            WrongRegion::from_answer(parts.status, &parts.headers, &body.to_bytes())
        {
            // Permanent, as `OpenDAL` makes a new error: a retry is signed
            // for the same region.
            return Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "the S3 service refused the request's region",
            )
            .set_source(refusal));
        }
        let body = HttpBody::new(stream::iter([Ok(body)]), None);
        Ok(http::Response::from_parts(parts, body))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use std::error::Error as _;

    const MALFORMED: &str = "<Error><Code>AuthorizationHeaderMalformed</Code></Error>";
    const REDIRECT: &str = "<Error><Code>PermanentRedirect</Code></Error>";
    const OTHER: &str = "<Error><Code>InvalidArgument</Code></Error>";

    /// Answers every request with one status, header and body.
    struct Answering(u16, Option<&'static str>, &'static str);

    impl HttpTransport for Answering {
        fn fetch(
            &self,
            _: http::Request<Buffer>,
        ) -> impl Future<Output = opendal::Result<http::Response<HttpBody>>> + Send {
            let mut response = http::Response::builder().status(self.0);
            if let Some(region) = self.1 {
                response = response.header("x-amz-bucket-region", region);
            }
            let body = Buffer::from(self.2);
            let size = body.len() as u64;
            let body = HttpBody::new(stream::iter([Ok(body)]), Some(size));
            std::future::ready(Ok(response.body(body).unwrap()))
        }
    }

    fn fetched(answer: Answering) -> opendal::Result<http::Response<HttpBody>> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(RegionCheckedTransport(answer).fetch(http::Request::new(Buffer::new())))
    }

    #[rstest]
    #[case(400, Some("eu-central-1"), "")]
    #[case(400, Some("eu-central-1"), MALFORMED)]
    #[case(400, None, MALFORMED)]
    #[case(301, Some("eu-central-1"), "")]
    #[case(301, Some("eu-central-1"), REDIRECT)]
    fn a_refused_region_is_a_typed_permanent_error(
        #[case] status: u16,
        #[case] region: Option<&'static str>,
        #[case] body: &'static str,
    ) {
        let error = fetched(Answering(status, region, body)).err().unwrap();
        let refusal = error.source().unwrap().downcast_ref::<WrongRegion>();
        assert_eq!(refusal.unwrap().region.as_deref(), region);
        assert!(error.is_permanent());
    }

    #[rstest]
    #[case(400, Some("eu-central-1"), OTHER)]
    #[case(400, None, "")]
    #[case(400, Some(""), "")]
    #[case(403, Some("eu-central-1"), "")]
    #[case(301, None, "")]
    #[case(301, None, REDIRECT)]
    #[case(301, Some("eu-central-1"), OTHER)]
    #[case(200, Some("eu-central-1"), MALFORMED)]
    fn any_other_answer_is_handed_on_unchanged(
        #[case] status: u16,
        #[case] region: Option<&'static str>,
        #[case] body: &'static str,
    ) {
        let mut response = fetched(Answering(status, region, body)).unwrap();
        assert_eq!(response.status(), status);
        let header = response.headers().get("x-amz-bucket-region").cloned();
        assert_eq!(header.as_ref().map(|value| value.to_str().unwrap()), region);
        let read = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(response.body_mut().to_buffer())
            .unwrap();
        assert_eq!(read.to_vec(), body.as_bytes());
    }
}
