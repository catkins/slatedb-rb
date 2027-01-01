use std::sync::Arc;

use magnus::prelude::*;
use magnus::typed_data::Obj;
use magnus::{function, Error, RHash, Ruby};
use slatedb::object_store::{memory::InMemory, ObjectStore};
use slatedb::SlateDbMirrorPolicy;
use slatedb_mirror::ObjectStoreMirror;

use crate::errors::invalid_argument_error;
use crate::runtime::block_on_result;
use crate::utils::{get_optional, resolve_object_store};

#[magnus::wrap(class = "SlateDb::ObjectStoreMirror", free_immediately, size)]
pub struct Mirror {
    inner: Arc<ObjectStoreMirror>,
}

impl Mirror {
    pub fn new(url: String, directory: String, kwargs: RHash) -> Result<Self, Error> {
        let concurrency = get_optional::<usize>(&kwargs, "download_concurrency")?.unwrap_or(8);
        let max_retries = get_optional::<u32>(&kwargs, "max_retries")?;
        if directory.is_empty() || concurrency == 0 {
            return Err(invalid_argument_error(
                "mirror needs a directory and positive download_concurrency",
            ));
        }
        let inner = block_on_result(async {
            ObjectStoreMirror::builder(
                directory,
                resolve_object_store(&url)?,
                SlateDbMirrorPolicy::builder().build(),
            )
            .with_download_concurrency(concurrency)
            .with_max_retries(max_retries)
            .build()
            .await
            .map_err(|e| slatedb::Error::unavailable(e.to_string()))
        })?;
        Ok(Self { inner })
    }
}

pub fn store_from_kwargs(url: Option<&str>, kwargs: &RHash) -> Result<Arc<dyn ObjectStore>, Error> {
    if let Some(mirror) = get_optional::<Obj<Mirror>>(kwargs, "mirror")? {
        if url.is_some() {
            return Err(invalid_argument_error(
                "url and mirror are mutually exclusive",
            ));
        }
        return Ok(mirror.inner.clone());
    }
    match url {
        Some(url) => block_on_result(async { resolve_object_store(url) }),
        None => Ok(Arc::new(InMemory::new())),
    }
}

pub fn define_mirror_class(ruby: &Ruby, module: &magnus::RModule) -> Result<(), Error> {
    let class = module.define_class("ObjectStoreMirror", ruby.class_object())?;
    class.define_singleton_method("_new", function!(Mirror::new, 3))?;
    Ok(())
}
