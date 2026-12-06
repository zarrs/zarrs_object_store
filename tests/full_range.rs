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

#[derive(Clone, Debug, Default)]
struct GetOnly {
    calls: Arc<AtomicUsize>,
}

impl HttpConnector for GetOnly {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl HttpService for GetOnly {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        assert_eq!(request.method(), "GET");
        assert!(!request.headers().contains_key("range"));
        self.calls.fetch_add(1, Ordering::Relaxed);

        let mut response = HttpResponse::new(b"data".to_vec().into());
        response.headers_mut().insert("content-length", 4.into());
        Ok(response)
    }
}

#[tokio::test]
async fn full_range_uses_one_get() -> Result<(), Box<dyn Error>> {
    let connector = GetOnly::default();
    let http = object_store::http::HttpBuilder::new()
        .with_url("https://store.example")
        .with_http_connector(connector.clone())
        .build()?;
    let store = AsyncObjectStore::new(http);
    let bytes = store
        .get_partial(&"chunk".try_into()?, ByteRange::from(..))
        .await?;
    assert_eq!(bytes.as_deref(), Some(b"data".as_slice()));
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
