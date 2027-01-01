//! Signs a Dropbox backend's requests, and tells the refusals an application
//! recovers from apart as a typed error in the source chain.
//!
//! `OpenDAL`'s Dropbox service refreshes an access token only with an app's
//! secret, which an application signed in with PKCE has none of, and holds
//! the token within one backend. The `OpenDAL` backend therefore signs its
//! requests in a wrapper around its HTTP transport, from a [`DropboxSession`]
//! that several backends can share.

use std::{
    fmt,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::stream;
use http::{Request, Response, Uri, header, uri::PathAndQuery};
use opendal::{Buffer, HttpBody, HttpTransport};
use reqwest::{
    StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde::Deserialize;
use thiserror::Error;
use tokio::sync::Mutex;

use crate::missing_folder::{DataFolderMissing, RequiredFolders, SnapshotsFolderMissing};
use rustic_core::FileType;

const TOKEN_URL: &str = "https://api.dropboxapi.com/oauth2/token";

/// Where a listing's first page is asked for.
const LIST_PATH: &str = "/2/files/list_folder";

/// Where a listing's later pages are asked for.
const LIST_CONTINUE_PATH: &str = "/2/files/list_folder/continue";

/// How long before its expiry an access token is replaced.
const EXPIRY_MARGIN: Duration = Duration::from_mins(2);

/// The longest an access token is used without a new one, whatever its answer says. Dropbox gives
/// four hours; a number no clock can add would panic.
const LONGEST_LIFETIME: Duration = Duration::from_hours(24);

/// Why Dropbox refused a request, where the recovery differs.
///
/// The `OpenDAL` backend puts it in the source chain of the error a refused
/// request ends with.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum DropboxRefusal {
    /// The app may no longer reach the account, or lacks a permission: the
    /// user signs in again.
    #[error("Dropbox refused the app's access to the account")]
    AccessRefused,
    /// Too many requests, or too many writes at once.
    #[error("Dropbox limits the rate of requests")]
    RateLimited {
        /// How long Dropbox asks to wait before the next attempt, when it
        /// says so.
        retry_after: Option<Duration>,
    },
    /// The account has no space left.
    #[error("the Dropbox account is out of space")]
    StorageFull,
    /// A folder went away while it was listed, so the pages read are not
    /// all of it.
    #[error("the folder went away while Dropbox listed it, so the listing is incomplete")]
    ListingIncomplete,
}

impl DropboxRefusal {
    fn into_error(self) -> opendal::Error {
        let (kind, temporary) = match self {
            Self::AccessRefused => (opendal::ErrorKind::PermissionDenied, false),
            Self::RateLimited { .. } => (opendal::ErrorKind::RateLimited, true),
            // Not `NotFound`, which `OpenDAL` ends a listing on without an
            // error.
            Self::StorageFull | Self::ListingIncomplete => (opendal::ErrorKind::Unexpected, false),
        };
        let error = opendal::Error::new(kind, "Dropbox refused the request").set_source(self);
        if temporary {
            error.set_temporary()
        } else {
            error
        }
    }

    /// Reads an answer's refusal, or returns `None` for one `OpenDAL` is to
    /// classify.
    fn from_answer(status: StatusCode, headers: &HeaderMap, body: &[u8]) -> Option<Self> {
        match status {
            StatusCode::UNAUTHORIZED => Some(Self::AccessRefused),
            StatusCode::TOO_MANY_REQUESTS => Some(Self::RateLimited {
                retry_after: retry_after(headers),
            }),
            StatusCode::CONFLICT => {
                // Such as `path/insufficient_space/..`: the tags that lead to
                // the error, which an upload's nests one deeper than a
                // deletion's.
                let answer: ErrorAnswer = serde_json::from_slice(body).ok()?;
                let mut tags = answer.error_summary.split('/');
                tags.find_map(|tag| match tag {
                    "insufficient_space" => Some(Self::StorageFull),
                    "too_many_write_operations" => Some(Self::RateLimited {
                        retry_after: retry_after(headers),
                    }),
                    _ => None,
                })
            }
            _ => None,
        }
    }
}

/// Whether an answer with `status` can be a refusal, so that only such an
/// answer's body is read ahead.
fn may_refuse(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::TOO_MANY_REQUESTS | StatusCode::CONFLICT
    )
}

/// Whether an answer says that what the request names does not exist, as
/// `OpenDAL` reads it.
fn is_not_found(status: StatusCode, body: &[u8]) -> bool {
    status == StatusCode::NOT_FOUND
        || serde_json::from_slice::<ErrorAnswer>(body).is_ok_and(|answer| {
            answer
                .error_summary
                .split('/')
                .any(|tag| tag == "not_found")
        })
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds = headers.get(header::RETRY_AFTER)?.to_str().ok()?;
    seconds.parse().ok().map(Duration::from_secs)
}

#[derive(Deserialize)]
struct ErrorAnswer {
    error_summary: String,
}

#[derive(Deserialize)]
struct TokenAnswer {
    access_token: String,
    expires_in: u64,
}

#[derive(Deserialize)]
struct TokenRefusal {
    error: String,
}

/// An access token, and when it is to be replaced.
struct Access {
    token: HeaderValue,
    until: Instant,
}

/// A user's sign-in to Dropbox with an app that has no secret, as PKCE gives
/// one.
///
/// It exchanges the refresh token for an access token when a request first
/// needs one, and again before it expires or once Dropbox refuses it. It
/// holds the access token in memory for every backend that shares it.
pub struct DropboxSession {
    app_key: String,
    refresh_token: String,
    endpoint: Option<Uri>,
    access: Mutex<Option<Access>>,
}

impl fmt::Debug for DropboxSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DropboxSession")
            .field("app_key", &self.app_key)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl DropboxSession {
    /// The sign-in `refresh_token` stands for, of the app `app_key` names.
    #[must_use]
    pub fn new(app_key: impl Into<String>, refresh_token: impl Into<String>) -> Self {
        Self {
            app_key: app_key.into(),
            refresh_token: refresh_token.into(),
            endpoint: None,
            access: Mutex::new(None),
        }
    }

    /// Sends every request to `endpoint`'s scheme and host instead of
    /// Dropbox's, for a test against a server of its own.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: Uri) -> Self {
        self.endpoint = Some(endpoint);
        self
    }

    /// `uri` at the endpoint the session addresses.
    fn addressed(&self, uri: &Uri) -> opendal::Result<Uri> {
        let Some(endpoint) = &self.endpoint else {
            return Ok(uri.clone());
        };
        let mut parts = endpoint.clone().into_parts();
        parts.path_and_query = Some(
            uri.path_and_query()
                .cloned()
                .unwrap_or_else(|| PathAndQuery::from_static("/")),
        );
        Uri::from_parts(parts).map_err(|err| {
            opendal::Error::new(
                opendal::ErrorKind::ConfigInvalid,
                "the Dropbox endpoint is not a URL with a host",
            )
            .set_source(err)
        })
    }

    /// The `Authorization` a request carries. `refused` is one Dropbox just
    /// refused, which is replaced unless another request has done so since.
    async fn authorization(
        &self,
        transport: &impl HttpTransport,
        refused: Option<&HeaderValue>,
    ) -> opendal::Result<HeaderValue> {
        // Held while the token is refreshed, so requests that start together
        // refresh it once.
        let mut access = self.access.lock().await;
        if let Some(held) = access.as_ref()
            && held.until > Instant::now()
            && Some(&held.token) != refused
        {
            return Ok(held.token.clone());
        }
        *access = None;
        let fresh = self.refreshed(transport).await?;
        let token = fresh.token.clone();
        *access = Some(fresh);
        drop(access);
        Ok(token)
    }

    async fn refreshed(&self, transport: &impl HttpTransport) -> opendal::Result<Access> {
        // No `client_secret`: Dropbox refuses an empty one.
        let form = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "refresh_token")
            .append_pair("refresh_token", &self.refresh_token)
            .append_pair("client_id", &self.app_key)
            .finish();
        let request = Request::post(self.addressed(&Uri::from_static(TOKEN_URL))?)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::CONTENT_LENGTH, form.len())
            .body(Buffer::from(form))
            .map_err(|err| unexpected("the token request could not be built").set_source(err))?;
        let (parts, mut body) = transport.fetch(request).await?.into_parts();
        let body = body.to_buffer().await?.to_bytes();
        // No error names the body, which may hold a token.
        if parts.status == StatusCode::OK {
            let answer: TokenAnswer = serde_json::from_slice(&body)
                .map_err(|_| unexpected("Dropbox's answer holds no access token"))?;
            let mut token = HeaderValue::try_from(format!("Bearer {}", answer.access_token))
                .map_err(|_| unexpected("Dropbox's access token does not fit a header"))?;
            token.set_sensitive(true);
            let lifetime = Duration::from_secs(answer.expires_in)
                .min(LONGEST_LIFETIME)
                .saturating_sub(EXPIRY_MARGIN);
            return Ok(Access {
                token,
                until: Instant::now() + lifetime,
            });
        }
        if let Some(refusal) = DropboxRefusal::from_answer(parts.status, &parts.headers, &body) {
            return Err(refusal.into_error());
        }
        let code = serde_json::from_slice::<TokenRefusal>(&body).map(|refusal| refusal.error);
        if parts.status == StatusCode::BAD_REQUEST
            && code.is_ok_and(|code| {
                code.starts_with("invalid_grant") || code.starts_with("invalid_client")
            })
        {
            return Err(DropboxRefusal::AccessRefused.into_error());
        }
        let error = unexpected("Dropbox gave no access token")
            .with_context("status", parts.status.as_u16().to_string());
        Err(if parts.status.is_server_error() {
            error.set_temporary()
        } else {
            error
        })
    }
}

fn unexpected(message: &str) -> opendal::Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, message)
}

/// An HTTP transport for Dropbox that signs each request from a session,
/// fails a refused one with a [`DropboxRefusal`] and hands on every other
/// answer unchanged, but for a listing's later page that is not found.
///
/// `OpenDAL` takes "not found" on any page for the listing's end. On the
/// first it is a folder that does not exist, which has no files. On a later
/// one the folder went away while it was listed, as when it is moved, and
/// the pages before are not all of it: that fails the listing. The failure
/// is permanent, since a retry begun anew could find no folder and return an
/// empty listing for one that had files.
///
/// A first page "not found" for the snapshots or the data folder fails too,
/// where the backend requires that folder (see
/// [`missing_folder`](crate::missing_folder)).
pub(crate) struct SignedTransport<T> {
    transport: T,
    session: Arc<DropboxSession>,
    required_folders: RequiredFolders,
}

/// The type of the files whose listing `request` asks the first page of, where
/// a backend may require their folder.
fn lists_first(request: &Request<Buffer>) -> Option<FileType> {
    #[derive(Deserialize)]
    struct ListFolder {
        path: String,
    }
    if request.uri().path() != LIST_PATH {
        return None;
    }
    let listed = serde_json::from_slice::<ListFolder>(&request.body().to_bytes()).ok()?;
    let folder = listed.path.trim_end_matches('/').rsplit('/').next()?;
    [FileType::Snapshot, FileType::Pack]
        .into_iter()
        .find(|tpe| tpe.dirname() == folder)
}

impl<T> SignedTransport<T> {
    pub(crate) const fn new(
        transport: T,
        session: Arc<DropboxSession>,
        required_folders: RequiredFolders,
    ) -> Self {
        Self {
            transport,
            session,
            required_folders,
        }
    }
}

impl<T: HttpTransport> HttpTransport for SignedTransport<T> {
    async fn fetch(&self, mut request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        *request.uri_mut() = self.session.addressed(request.uri())?;
        let continues_listing = request.uri().path() == LIST_CONTINUE_PATH;
        let needed_folder = lists_first(&request).filter(|tpe| self.required_folders.has(*tpe));
        let needs_folder = needed_folder.is_some();
        let mut refused = None;
        loop {
            let token = self
                .session
                .authorization(&self.transport, refused.as_ref())
                .await?;
            _ = request
                .headers_mut()
                .insert(header::AUTHORIZATION, token.clone());
            let response = self.transport.fetch(request.clone()).await?;
            // A token can be refused before its expiry: once, it is replaced.
            if response.status() == StatusCode::UNAUTHORIZED && refused.is_none() {
                refused = Some(token);
                continue;
            }
            let ends_listing =
                (continues_listing || needs_folder) && response.status() == StatusCode::NOT_FOUND;
            if !may_refuse(response.status()) && !ends_listing {
                return Ok(response);
            }
            let (parts, mut body) = response.into_parts();
            let body = body.to_buffer().await?;
            if let Some(refusal) =
                DropboxRefusal::from_answer(parts.status, &parts.headers, &body.to_bytes())
            {
                return Err(refusal.into_error());
            }
            if (continues_listing || needs_folder) && is_not_found(parts.status, &body.to_bytes()) {
                return Err(if continues_listing {
                    DropboxRefusal::ListingIncomplete.into_error()
                } else {
                    // Permanent, and not `NotFound`, which `OpenDAL` ends a
                    // listing on without an error.
                    let missing = unexpected("Dropbox found no folder to list");
                    match needed_folder {
                        Some(FileType::Pack) => missing.set_source(DataFolderMissing),
                        _ => missing.set_source(SnapshotsFolderMissing),
                    }
                });
            }
            let body = HttpBody::new(stream::iter([Ok(body)]), None);
            return Ok(Response::from_parts(parts, body));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rstest::rstest;
    use std::error::Error as _;

    /// A Dropbox that knows the app `app` with the refresh token `user+1`,
    /// counts the access tokens it gives, and accepts only the newest.
    #[derive(Clone)]
    pub(crate) struct FakeDropbox(Arc<std::sync::Mutex<State>>);

    struct State {
        tokens: usize,
        expires_in: u64,
        refresh: (u16, &'static str),
        answer: (u16, Option<&'static str>, &'static str),
        requests: Vec<(Uri, String)>,
    }

    impl FakeDropbox {
        pub(crate) fn new() -> Self {
            Self(Arc::new(std::sync::Mutex::new(State {
                tokens: 0,
                expires_in: 14400,
                refresh: (200, ""),
                answer: (200, None, r#"{".tag":"folder","name":"x"}"#),
                requests: Vec::new(),
            })))
        }

        fn set(&self, change: impl FnOnce(&mut State)) {
            change(&mut self.0.lock().unwrap());
        }

        /// Answers every request but a token's with `status` and `body`.
        pub(crate) fn answer(&self, status: u16, body: &'static str) {
            self.set(|state| state.answer = (status, None, body));
        }

        /// The paths requested, with the bodies.
        pub(crate) fn requests(&self) -> Vec<(Uri, String)> {
            self.0.lock().unwrap().requests.clone()
        }

        fn refreshes(&self) -> usize {
            let requests = self.requests();
            let token = |(uri, _): &&(Uri, String)| uri.path() == "/oauth2/token";
            requests.iter().filter(token).count()
        }
    }

    impl HttpTransport for FakeDropbox {
        fn fetch(
            &self,
            request: Request<Buffer>,
        ) -> impl Future<Output = opendal::Result<Response<HttpBody>>> + Send {
            let mut state = self.0.lock().unwrap();
            let body = String::from_utf8_lossy(&request.body().to_bytes()).into_owned();
            state.requests.push((request.uri().clone(), body));
            let (status, retry_after, body) = if request.uri().path() == "/oauth2/token" {
                if state.refresh.0 == 200 {
                    state.tokens += 1;
                    let body = format!(
                        r#"{{"access_token":"access-{}","expires_in":{}}}"#,
                        state.tokens, state.expires_in
                    );
                    (200, None, body)
                } else {
                    (state.refresh.0, None, state.refresh.1.to_string())
                }
            } else if request.headers().get(header::AUTHORIZATION).unwrap()
                != &format!("Bearer access-{}", state.tokens)
            {
                let refused = r#"{"error_summary":"expired_access_token/."}"#;
                (401, None, refused.to_string())
            } else {
                (state.answer.0, state.answer.1, state.answer.2.to_string())
            };
            drop(state);
            let mut response = Response::builder().status(status);
            if let Some(seconds) = retry_after {
                response = response.header(header::RETRY_AFTER, seconds);
            }
            let body = HttpBody::new(stream::iter([Ok(Buffer::from(body))]), None);
            std::future::ready(Ok(response.body(body).unwrap()))
        }
    }

    pub(crate) fn session() -> Arc<DropboxSession> {
        Arc::new(DropboxSession::new("app", "user+1"))
    }

    fn fetched(
        dropbox: &FakeDropbox,
        session: &Arc<DropboxSession>,
    ) -> opendal::Result<Response<HttpBody>> {
        fetched_from(
            dropbox,
            session,
            "https://content.dropboxapi.com/2/files/upload",
        )
    }

    fn fetched_from(
        dropbox: &FakeDropbox,
        session: &Arc<DropboxSession>,
        url: &str,
    ) -> opendal::Result<Response<HttpBody>> {
        let transport =
            SignedTransport::new(dropbox.clone(), session.clone(), RequiredFolders::default());
        let request = Request::post(url).body(Buffer::from("pack")).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(transport.fetch(request))
    }

    fn refusal(error: &opendal::Error) -> Option<DropboxRefusal> {
        error.source()?.downcast_ref().copied()
    }

    #[test]
    fn backends_sharing_a_session_refresh_once_and_send_no_secret() {
        let (dropbox, session) = (FakeDropbox::new(), session());
        for _ in 0..2 {
            assert_eq!(fetched(&dropbox, &session).unwrap().status(), 200);
        }
        let requests = dropbox.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].0, TOKEN_URL);
        assert_eq!(
            requests[0].1,
            "grant_type=refresh_token&refresh_token=user%2B1&client_id=app"
        );
    }

    #[test]
    fn a_token_about_to_expire_is_replaced_before_the_request() {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.expires_in = 60);
        for _ in 0..2 {
            assert_eq!(fetched(&dropbox, &session).unwrap().status(), 200);
        }
        assert_eq!(dropbox.refreshes(), 2);
        assert_eq!(dropbox.requests().len(), 4);
    }

    #[test]
    fn a_token_that_claims_to_last_for_ever_is_used() {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.expires_in = u64::MAX);
        for _ in 0..2 {
            assert_eq!(fetched(&dropbox, &session).unwrap().status(), 200);
        }
        assert_eq!(dropbox.refreshes(), 1);
    }

    #[test]
    fn a_token_refused_before_its_expiry_is_replaced_and_the_request_sent_again() {
        let (dropbox, session) = (FakeDropbox::new(), session());
        _ = fetched(&dropbox, &session).unwrap();
        dropbox.set(|state| state.tokens += 1);
        assert_eq!(fetched(&dropbox, &session).unwrap().status(), 200);
        assert_eq!(dropbox.refreshes(), 2);
        assert_eq!(dropbox.requests().last().unwrap().1, "pack");
    }

    #[test]
    fn a_request_refused_with_a_new_token_too_ends() {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.answer = (401, None, r#"{"error_summary":"missing_scope/."}"#));
        let error = fetched(&dropbox, &session).err().unwrap();
        assert_eq!(refusal(&error), Some(DropboxRefusal::AccessRefused));
        assert!(error.is_permanent());
        assert_eq!(dropbox.refreshes(), 2);
    }

    #[rstest]
    #[case(
        400,
        r#"{"error":"invalid_grant"}"#,
        Some(DropboxRefusal::AccessRefused)
    )]
    #[case(
        400,
        r#"{"error":"invalid_client: Invalid client_id"}"#,
        Some(DropboxRefusal::AccessRefused)
    )]
    #[case(429, "", Some(DropboxRefusal::RateLimited { retry_after: None }))]
    #[case(400, r#"{"error":"unsupported_grant_type"}"#, None)]
    #[case(503, "secret body", None)]
    fn a_refused_refresh_is_typed(
        #[case] status: u16,
        #[case] body: &'static str,
        #[case] expected: Option<DropboxRefusal>,
    ) {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.refresh = (status, body));
        let error = fetched(&dropbox, &session).err().unwrap();
        assert_eq!(refusal(&error), expected);
        assert_eq!(error.is_temporary(), status == 429 || status == 503);
        assert!(!format!("{error:?}").contains("secret body"));
    }

    #[rstest]
    #[case(429, Some("7"), "", DropboxRefusal::RateLimited { retry_after: Some(Duration::from_secs(7)) })]
    #[case(
        409,
        None,
        r#"{"error_summary":"path/too_many_write_operations/.."}"#,
        DropboxRefusal::RateLimited { retry_after: None }
    )]
    #[case(
        409,
        None,
        r#"{"error_summary":"path/insufficient_space/..."}"#,
        DropboxRefusal::StorageFull
    )]
    fn a_refused_request_is_typed(
        #[case] status: u16,
        #[case] retry_after: Option<&'static str>,
        #[case] body: &'static str,
        #[case] expected: DropboxRefusal,
    ) {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.answer = (status, retry_after, body));
        let error = fetched(&dropbox, &session).err().unwrap();
        assert_eq!(refusal(&error), Some(expected));
        assert_eq!(
            error.is_temporary(),
            matches!(expected, DropboxRefusal::RateLimited { .. })
        );
    }

    #[rstest]
    #[case(409, r#"{"error_summary":"path/not_found/."}"#)]
    #[case(409, "no json")]
    #[case(500, "broken")]
    fn any_other_answer_is_handed_on_unchanged(#[case] status: u16, #[case] body: &'static str) {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.answer = (status, None, body));
        let mut response = fetched(&dropbox, &session).unwrap();
        assert_eq!(response.status(), status);
        let read = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(response.body_mut().to_buffer())
            .unwrap();
        assert_eq!(read.to_vec(), body.as_bytes());
    }

    const LISTING: &str = "https://api.dropboxapi.com/2/files/list_folder";
    const NEXT_PAGE: &str = "https://api.dropboxapi.com/2/files/list_folder/continue";

    #[rstest]
    #[case(409, r#"{"error_summary":"path/not_found/."}"#)]
    #[case(404, "")]
    fn a_later_page_not_found_fails_the_listing(#[case] status: u16, #[case] body: &'static str) {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.answer = (status, None, body));
        let error = fetched_from(&dropbox, &session, NEXT_PAGE).err().unwrap();
        assert_eq!(refusal(&error), Some(DropboxRefusal::ListingIncomplete));
        assert_eq!(error.kind(), opendal::ErrorKind::Unexpected);
        assert!(error.is_permanent());

        // On the first page it is a folder that does not exist.
        let first = fetched_from(&dropbox, &session, LISTING).unwrap();
        assert_eq!(first.status(), status);
    }

    #[rstest]
    #[case(200, r#"{"entries":[],"cursor":"not_found","has_more":false}"#)]
    #[case(409, r#"{"error_summary":"reset/."}"#)]
    #[case(500, "broken")]
    fn any_other_later_page_is_handed_on_unchanged(
        #[case] status: u16,
        #[case] body: &'static str,
    ) {
        let (dropbox, session) = (FakeDropbox::new(), session());
        dropbox.set(|state| state.answer = (status, None, body));
        let mut response = fetched_from(&dropbox, &session, NEXT_PAGE).unwrap();
        assert_eq!(response.status(), status);
        let read = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(response.body_mut().to_buffer())
            .unwrap();
        assert_eq!(read.to_vec(), body.as_bytes());
    }

    #[test]
    fn an_endpoint_takes_every_request() {
        let dropbox = FakeDropbox::new();
        let session = DropboxSession::new("app", "user+1")
            .with_endpoint(Uri::from_static("http://127.0.0.1:9"));
        _ = fetched(&dropbox, &Arc::new(session)).unwrap();
        let uris: Vec<_> = dropbox.requests().into_iter().map(|(uri, _)| uri).collect();
        assert_eq!(uris[0], "http://127.0.0.1:9/oauth2/token");
        assert_eq!(uris[1], "http://127.0.0.1:9/2/files/upload");
    }

    #[test]
    fn debug_shows_no_token() {
        let (dropbox, session) = (FakeDropbox::new(), session());
        _ = fetched(&dropbox, &session).unwrap();
        let shown = format!("{session:?}");
        assert!(shown.contains("app"));
        assert!(!shown.contains("user+1") && !shown.contains("access-"));
    }
}
