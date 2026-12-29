//! Tells an S3 request signed for another region than its bucket's from any
//! other failure, as a typed error in the source chain.
//!
//! `OpenDAL` parses an S3 error's code and message, but keeps the region the
//! service names only in the text its error renders. The `OpenDAL` backend
//! therefore reads it from the answer itself, in a wrapper around its HTTP
//! transport.

use futures_util::stream;
use opendal::{Buffer, HttpBody, HttpTransport};
use reqwest::{
    StatusCode,
    header::{AUTHORIZATION, HeaderMap},
};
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
    /// The bucket's region, from the answer's `x-amz-bucket-region` or its
    /// body's `Region`, or `None` when the answer does not name it.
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
    /// or none. The region is the header's, or else the one the body of an
    /// `AuthorizationHeaderMalformed` names.
    #[must_use]
    pub fn from_answer(status: StatusCode, headers: &HeaderMap, body: &[u8]) -> Option<Self> {
        if !may_refuse(status) {
            return None;
        }
        let region = bucket_region(headers);
        let body = String::from_utf8_lossy(body);
        let code = element(&body, "Code");
        if status == StatusCode::BAD_REQUEST && code == Some("AuthorizationHeaderMalformed") {
            let region = region.or_else(|| element(&body, "Region"));
            return Some(Self {
                region: region.map(str::to_string),
            });
        }
        let refused = region.is_some()
            && (code.is_none()
                || (status == StatusCode::MOVED_PERMANENTLY && code == Some("PermanentRedirect")));
        refused.then(|| Self {
            region: region.map(str::to_string),
        })
    }
}

/// The region an answer's `x-amz-bucket-region` names.
fn bucket_region(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("x-amz-bucket-region")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
}

/// Whether an answer with `status` can be a refusal, so that only such an
/// answer's body is read ahead.
fn may_refuse(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::MOVED_PERMANENTLY
    )
}

/// The text of the element `name` in an S3 error's body, or `None` when it
/// holds none.
pub(crate) fn element<'a>(body: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = body.split_once(&format!("<{name}>"))?;
    let (text, _) = rest.split_once(&format!("</{name}>"))?;
    Some(text).filter(|text| !text.is_empty())
}

/// Where an S3 backend's requests name its bucket.
#[derive(Clone, Debug)]
pub(crate) struct Addressed {
    /// The bucket's name.
    pub(crate) bucket: String,
    /// Whether the host names the bucket, rather than the path.
    pub(crate) virtual_host_style: bool,
}

impl Addressed {
    /// The bucket's own URL, from that of a request for an object in it.
    fn bucket_url(&self, object: &http::Uri) -> Option<http::Uri> {
        let path = if self.virtual_host_style {
            "/".to_string()
        } else {
            let named = format!("/{}", self.bucket);
            let start = object.path().find(&format!("{named}/"))?;
            object.path()[..start + named.len()].to_string()
        };
        let mut parts = object.clone().into_parts();
        parts.path_and_query = Some(path.parse().ok()?);
        http::Uri::from_parts(parts).ok()
    }
}

/// The region `headers` sign a request for, from the credential scope of
/// its `Authorization`: `Credential=<key>/<date>/<region>/s3/aws4_request`.
fn signed_region(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (_, scope) = value.split_once("Credential=")?;
    scope
        .split(',')
        .next()?
        .rsplit('/')
        .nth(2)
        .map(str::to_string)
}

/// An HTTP transport for an S3 service that fails a request refused for its
/// region with a [`WrongRegion`] and hands on every other answer unchanged.
///
/// AWS answers a `HEAD` of an object signed for another region with a bare
/// `400`, which says nothing of the region. The transport then asks for the
/// bucket itself, unsigned: AWS refuses that too, and names the bucket's
/// region as it does.
pub(crate) struct RegionCheckedTransport<T> {
    pub(crate) inner: T,
    pub(crate) addressed: Addressed,
}

impl<T: HttpTransport> RegionCheckedTransport<T> {
    /// The bucket's region, when the service names one other than `signed`.
    async fn other_region(&self, bucket: http::Uri, signed: &str) -> Option<WrongRegion> {
        let request = http::Request::head(bucket).body(Buffer::new()).ok()?;
        let answer = self.inner.fetch(request).await.ok()?;
        let region = bucket_region(answer.headers()).filter(|region| *region != signed)?;
        Some(WrongRegion {
            region: Some(region.to_string()),
        })
    }
}

impl<T: HttpTransport> HttpTransport for RegionCheckedTransport<T> {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        let head = (request.method() == http::Method::HEAD)
            .then(|| {
                let bucket = self.addressed.bucket_url(request.uri())?;
                Some((bucket, signed_region(request.headers())?))
            })
            .flatten();
        let response = self.inner.fetch(request).await?;
        if !may_refuse(response.status()) {
            return Ok(response);
        }
        let (parts, mut body) = response.into_parts();
        let body = body.to_buffer().await?;
        let mut refusal = WrongRegion::from_answer(parts.status, &parts.headers, &body.to_bytes());
        if let (None, StatusCode::BAD_REQUEST, true, Some((bucket, signed))) =
            (&refusal, parts.status, body.is_empty(), head)
        {
            refusal = self.other_region(bucket, &signed).await;
        }
        if let Some(refusal) = refusal {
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

    fn addressed(virtual_host_style: bool) -> Addressed {
        Addressed {
            bucket: "b".to_string(),
            virtual_host_style,
        }
    }

    fn fetched(answer: Answering) -> opendal::Result<http::Response<HttpBody>> {
        let transport = RegionCheckedTransport {
            inner: answer,
            addressed: addressed(false),
        };
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(transport.fetch(http::Request::new(Buffer::new())))
    }

    /// Answers as AWS does: an object's `HEAD` a bare `400`, and an unsigned
    /// `HEAD` of the bucket a `403` that names the region, where there is one.
    struct Aws(Option<&'static str>, std::sync::Mutex<Vec<String>>);

    impl HttpTransport for Aws {
        fn fetch(
            &self,
            request: http::Request<Buffer>,
        ) -> impl Future<Output = opendal::Result<http::Response<HttpBody>>> + Send {
            let signed = request.headers().contains_key(AUTHORIZATION);
            self.1.lock().unwrap().push(request.uri().to_string());
            let mut response = http::Response::builder().status(if signed { 400 } else { 403 });
            if let (false, Some(region)) = (signed, self.0) {
                response = response.header("x-amz-bucket-region", region);
            }
            let body = HttpBody::new(stream::iter([Ok(Buffer::new())]), Some(0));
            std::future::ready(Ok(response.body(body).unwrap()))
        }
    }

    #[rstest]
    #[case("https://s3.example/b/repo/config", false, "https://s3.example/b")]
    #[case("https://b.s3.example/repo/config", true, "https://b.s3.example/")]
    fn a_bare_400_is_a_wrong_region_where_the_bucket_names_another(
        #[case] object: &str,
        #[case] virtual_host_style: bool,
        #[case] bucket: &str,
        #[values(Some("eu-central-1"), Some("us-east-1"), None)] region: Option<&'static str>,
    ) {
        let transport = RegionCheckedTransport {
            inner: Aws(region, std::sync::Mutex::default()),
            addressed: addressed(virtual_host_style),
        };
        let request = http::Request::head(object)
            .header(
                AUTHORIZATION,
                "AWS4-HMAC-SHA256 Credential=k/ey/20261216/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=0",
            )
            .body(Buffer::new())
            .unwrap();
        let answer = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(transport.fetch(request));

        assert_eq!(*transport.inner.1.lock().unwrap(), [object, bucket]);
        if region == Some("eu-central-1") {
            let error = answer.err().unwrap();
            let refusal = error.source().unwrap().downcast_ref::<WrongRegion>();
            assert_eq!(refusal.unwrap().region.as_deref(), region);
        } else {
            assert_eq!(answer.unwrap().status(), 400);
        }
    }

    #[test]
    fn a_malformed_authorization_names_the_region_in_its_body() {
        let body = b"<Error><Code>AuthorizationHeaderMalformed</Code><Region>eu-central-1</Region></Error>";
        let refusal = WrongRegion::from_answer(StatusCode::BAD_REQUEST, &HeaderMap::new(), body);
        assert_eq!(refusal.unwrap().region.as_deref(), Some("eu-central-1"));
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
