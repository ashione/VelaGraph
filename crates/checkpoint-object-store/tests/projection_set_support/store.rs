use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::{path::Path, *};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Mutex, OnceLock,
};
pub type Meter = ObservedStore<memory::InMemory>;

#[derive(Debug, Default)]
pub struct ObservedStore<S> {
    pub acknowledgment: Option<super::ambiguous::Observer>,
    inner: S,
    before_put: Option<fn(&Path, &PutPayload)>,
    pub trace_io: AtomicBool,
    puts: AtomicU64,
    gets: AtomicU64,
    pub blob_gets: AtomicU64,
    // Opt in only for small fixtures that check the exact requested keys.
    pub get_keys: OnceLock<Mutex<Vec<Path>>>,
    pub deny_blob_get: AtomicBool,
    pub created_blobs: AtomicU64,
    pub obstruct_during_blob: Mutex<Option<std::path::PathBuf>>,
    sent: AtomicU64,
    read: AtomicU64,
    // Test source appends its retained suffix at the first successful restore GET.
    pub advance_on_get: Mutex<Option<std::sync::Arc<AtomicU64>>>,
    pub fail_before: Mutex<Option<Path>>,
    // Withhold one blob body while a specific member is being restored.
    pub stall_blob_after: Mutex<Option<(std::path::PathBuf, tokio::sync::mpsc::Sender<()>)>>,
}
impl<S> ObservedStore<S> {
    pub fn observing(inner: S, before_put: fn(&Path, &PutPayload)) -> Self {
        Self {
            before_put: Some(before_put),
            ..Self::new(inner)
        }
    }

    pub fn new(inner: S) -> Self {
        Self {
            inner,
            acknowledgment: None,
            before_put: None,
            trace_io: false.into(),
            puts: 0.into(),
            gets: 0.into(),
            blob_gets: 0.into(),
            get_keys: OnceLock::new(),
            deny_blob_get: false.into(),
            created_blobs: 0.into(),
            obstruct_during_blob: Mutex::default(),
            sent: 0.into(),
            read: 0.into(),
            advance_on_get: Mutex::default(),
            fail_before: Mutex::default(),
            stall_blob_after: Mutex::default(),
        }
    }
    pub fn counts(&self) -> [u64; 4] {
        [&self.puts, &self.gets, &self.sent, &self.read].map(|n| n.load(Ordering::Relaxed))
    }
}
impl<S> std::fmt::Display for ObservedStore<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("metered object store")
    }
}
#[async_trait]
impl<S: ObjectStore> ObjectStore for ObservedStore<S> {
    async fn put_opts(&self, p: &Path, data: PutPayload, o: PutOptions) -> Result<PutResult> {
        if let Some(observe) = self.before_put {
            observe(p, &data);
        }
        if self.trace_io.load(Ordering::Relaxed) {
            eprintln!("object_io PUT {} {}", p, data.content_length());
        }
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.sent
            .fetch_add(data.content_length() as u64, Ordering::Relaxed);
        if self.fail_before.lock().unwrap().as_ref() == Some(p) {
            return Err(object_store::Error::Generic {
                store: "fixture",
                source: std::io::Error::other("interrupted").into(),
            });
        }
        let result = if let Some(observer) = &self.acknowledgment {
            // Preserve the submitted bytes only for the small synthetic fault test.
            let payload = data.clone();
            assert_eq!(o.mode, PutMode::Create);
            let outcome = self.inner.put_opts(p, data, o).await;
            observer.after_put(p, payload, outcome)?
        } else {
            self.inner.put_opts(p, data, o).await?
        };
        if p.as_ref().contains("/blobs/") {
            self.created_blobs.fetch_add(1, Ordering::Relaxed);
        }
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> Result<GetResult> {
        if let Some(keys) = self.get_keys.get() {
            keys.lock().unwrap().push(p.clone());
        }
        if p.as_ref().contains("/blobs/") {
            self.blob_gets.fetch_add(1, Ordering::Relaxed);
            if self.deny_blob_get.load(Ordering::Relaxed) {
                return Err(Error::PermissionDenied {
                    path: p.to_string(),
                    source: std::io::Error::other("fixture refused blob read").into(),
                });
            }
            if let Some(path) = self.obstruct_during_blob.lock().unwrap().take() {
                std::fs::create_dir(path).unwrap();
            }
        }
        if let Some(observer) = &self.acknowledgment {
            observer.before_get(p)?;
        }
        let trace = self.trace_io.load(Ordering::Relaxed);
        if trace {
            assert!(!o.head && o.range.is_none(), "expected a full GET");
            eprintln!("object_io GET {p}");
        }
        let result = self.inner.get_opts(p, o).await?;
        if trace {
            eprintln!(
                "object_io response {} {}",
                p,
                result.range.end - result.range.start
            );
        }
        if let Some(head) = self.advance_on_get.lock().unwrap().take() {
            head.store(3, Ordering::Release);
        }

        self.gets.fetch_add(1, Ordering::Relaxed);
        self.read.fetch_add(result.meta.size, Ordering::Relaxed);
        if p.as_ref().contains("/blobs/") {
            let stall = self
                .stall_blob_after
                .lock()
                .unwrap()
                .take_if(|(dir, _)| dir.is_dir());
            if let Some((_, started)) = stall {
                if started.send(()).await.is_ok() {
                    started.closed().await;
                }
            }
        }
        Ok(result)
    }
    fn delete_stream(
        &self,
        p: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(p)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}
