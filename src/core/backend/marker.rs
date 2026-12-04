//! An `ObjectStore` double shared by the CLI and GUI unit tests.

use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetResult, ObjectMeta};
use std::sync::Mutex;

/// An `InMemory` store that also lists the console folder marker `p/sub/` the
/// way S3 does: as `p/sub`, with size 0. The marker is not an addressable key.
/// It records the key of every read in `reads`.
#[derive(Debug, Default)]
pub struct MarkerStore {
    inner: InMemory,
    pub reads: Mutex<Vec<String>>,
}

impl std::fmt::Display for MarkerStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MarkerStore")
    }
}

forward_object_store! {
    impl ObjectStore for MarkerStore => inner;
    forward [put_opts, put_multipart_opts, delete_stream, list_with_delimiter, copy_opts];
    {
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.reads
                .lock()
                .expect("lock")
                .push(location.as_ref().to_owned());
            self.inner.get_opts(location, options).await
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            let marker = ObjectMeta {
                location: ObjectPath::from("p/sub"),
                last_modified: chrono::DateTime::UNIX_EPOCH,
                size: 0,
                e_tag: None,
                version: None,
            };
            futures::stream::iter([Ok(marker)])
                .chain(self.inner.list(prefix))
                .boxed()
        }
    }
}
