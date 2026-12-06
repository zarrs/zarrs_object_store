#![allow(missing_docs)]

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::TryStreamExt;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
};
use zarrs_object_store::AsyncObjectStore;
use zarrs_storage::{
    AsyncReadableStorageTraits, AsyncWritableStorageTraits, byte_range::ByteRange,
};

#[derive(Clone, Debug)]
struct FullRangeHttp {
    body: &'static [u8],
    content_length: Option<u64>,
    calls: Arc<AtomicUsize>,
}

impl FullRangeHttp {
    fn new(body: &'static [u8], content_length: Option<u64>) -> Self {
        Self {
            body,
            content_length,
            calls: Arc::default(),
        }
    }

    fn store(&self) -> object_store::Result<AsyncObjectStore<object_store::http::HttpStore>> {
        object_store::http::HttpBuilder::new()
            .with_url("https://store.example")
            .with_http_connector(self.clone())
            .build()
            .map(AsyncObjectStore::new)
    }
}

impl HttpConnector for FullRangeHttp {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl HttpService for FullRangeHttp {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        let range = request.headers().get("range");
        match (call, self.content_length) {
            (0, content_length) => {
                assert_eq!(request.method(), "GET");
                assert!(range.is_none());
                let mut response = HttpResponse::new(self.body.to_vec().into());
                if let Some(length) = content_length {
                    response
                        .headers_mut()
                        .insert("content-length", length.into());
                }
                Ok(response)
            }
            (1, None) => {
                assert_eq!(request.method(), "HEAD");
                assert!(range.is_none());
                let mut response = HttpResponse::new(Vec::new().into());
                response
                    .headers_mut()
                    .insert("content-length", self.body.len().into());
                Ok(response)
            }
            (2, None) => {
                assert_eq!(request.method(), "GET");
                assert_eq!(range.unwrap(), "bytes=0-3");
                let mut response = HttpResponse::new(self.body.to_vec().into());
                *response.status_mut() = 206_u16.try_into().unwrap();
                let headers = response.headers_mut();
                headers.insert("content-length", self.body.len().into());
                headers.insert("content-range", "bytes 0-3/4".parse().unwrap());
                Ok(response)
            }
            _ => panic!("unexpected request: {request:?}"),
        }
    }
}

#[tokio::test]
async fn full_range_uses_one_get() -> Result<(), Box<dyn Error>> {
    let connector = FullRangeHttp::new(b"data", Some(4));
    let bytes = connector
        .store()?
        .get_partial(&"chunk".try_into()?, ByteRange::from(..))
        .await?;
    assert_eq!(bytes.as_deref(), Some(b"data".as_slice()));
    assert_eq!(connector.calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn full_range_falls_back_without_content_length() -> Result<(), Box<dyn Error>> {
    let connector = FullRangeHttp::new(b"data", None);
    let bytes = connector
        .store()?
        .get_partial(&"chunk".try_into()?, ByteRange::from(..))
        .await?;
    assert_eq!(bytes.as_deref(), Some(b"data".as_slice()));
    assert_eq!(connector.calls.load(Ordering::Relaxed), 3);
    Ok(())
}

#[tokio::test]
async fn full_range_rejects_a_short_body() -> Result<(), Box<dyn Error>> {
    let connector = FullRangeHttp::new(b"da", Some(4));
    let err = connector
        .store()?
        .get_partial(&"chunk".try_into()?, ByteRange::from(..))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Unexpected length of bytes returned, expected 4, got 2"
    );
    assert_eq!(connector.calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn full_range_followed_by_a_suffix() -> Result<(), Box<dyn Error>> {
    let store = AsyncObjectStore::new(object_store::memory::InMemory::new());
    let key = "chunk".try_into()?;
    store.set(&key, "data".into()).await?;
    let ranges = [ByteRange::from(..), ByteRange::Suffix(2)];
    let parts: Vec<_> = store
        .get_partial_many(&key, Box::new(ranges.into_iter()))
        .await?
        .unwrap()
        .try_collect()
        .await?;
    assert_eq!(parts, ["data", "ta"]);
    Ok(())
}
