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
    content_length: u64,
    calls: Arc<AtomicUsize>,
}

impl FullRangeHttp {
    fn new(body: &'static [u8], content_length: u64) -> Self {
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
        assert_eq!(request.method(), "GET");
        assert!(!request.headers().contains_key("range"));
        self.calls.fetch_add(1, Ordering::Relaxed);

        let mut response = HttpResponse::new(self.body.to_vec().into());
        response
            .headers_mut()
            .insert("content-length", self.content_length.into());
        Ok(response)
    }
}

#[tokio::test]
async fn full_range_uses_one_get() -> Result<(), Box<dyn Error>> {
    let connector = FullRangeHttp::new(b"data", 4);
    let bytes = connector
        .store()?
        .get_partial(&"chunk".try_into()?, ByteRange::from(..))
        .await?;
    assert_eq!(bytes.as_deref(), Some(b"data".as_slice()));
    assert_eq!(connector.calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn get_rejects_a_short_body() -> Result<(), Box<dyn Error>> {
    let connector = FullRangeHttp::new(b"da", 4);
    let err = connector
        .store()?
        .get(&"chunk".try_into()?)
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
async fn full_range_rejects_a_short_body() -> Result<(), Box<dyn Error>> {
    let connector = FullRangeHttp::new(b"da", 4);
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
