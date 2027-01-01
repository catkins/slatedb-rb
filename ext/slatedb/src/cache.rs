use std::sync::{Arc, Mutex};

use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, PsyncIoEngineConfig,
};
use magnus::prelude::*;
use magnus::typed_data::Obj;
use magnus::{function, method, Error, RHash, Ruby};
use slatedb::db_cache::{foyer_hybrid::FoyerHybridCache, CachedEntry, DbCache};

use crate::errors::{closed_error, invalid_argument_error};
use crate::runtime::block_on_result;
use crate::utils::get_optional;

#[magnus::wrap(class = "SlateDb::HybridCache", free_immediately, size)]
pub struct HybridCache {
    inner: Mutex<Option<Arc<FoyerHybridCache>>>,
}

impl HybridCache {
    pub fn new(
        directory: String,
        memory_capacity: usize,
        disk_capacity: usize,
    ) -> Result<Self, Error> {
        if directory.is_empty() || memory_capacity == 0 || disk_capacity < 1024 * 1024 {
            return Err(invalid_argument_error(
                "cache needs a directory, positive memory_capacity, and disk_capacity >= 1048576",
            ));
        }

        let cache = block_on_result(async {
            let device = FsDeviceBuilder::new(directory)
                .with_capacity(disk_capacity)
                .build()
                .map_err(|e| slatedb::Error::invalid(e.to_string()))?;
            let cache = HybridCacheBuilder::new()
                .memory(memory_capacity)
                .with_weighter(|_, value: &CachedEntry| value.size())
                .storage()
                .with_io_engine_config(PsyncIoEngineConfig::new())
                .with_engine_config(BlockEngineConfig::new(device).with_block_size(64 * 1024))
                .build()
                .await
                .map_err(|e| slatedb::Error::unavailable(e.to_string()))?;
            Ok(Arc::new(FoyerHybridCache::new_with_cache(cache)))
        })?;

        Ok(Self {
            inner: Mutex::new(Some(cache)),
        })
    }

    fn cache(&self) -> Result<Arc<FoyerHybridCache>, Error> {
        self.inner
            .lock()
            .expect("cache mutex poisoned")
            .clone()
            .ok_or_else(|| closed_error("cache is closed"))
    }

    pub fn flush(&self) -> Result<(), Error> {
        let cache = self.cache()?;
        block_on_result(async { cache.flush_scope(0).await })
    }

    pub fn close(&self) -> Result<(), Error> {
        let cache = self.inner.lock().expect("cache mutex poisoned").take();
        if let Some(cache) = cache {
            block_on_result(async { cache.close().await })?;
        }
        Ok(())
    }
}

pub fn cache_from_kwargs(kwargs: &RHash) -> Result<Option<Arc<dyn DbCache>>, Error> {
    get_optional::<Obj<HybridCache>>(kwargs, "cache")?
        .map(|cache| cache.cache().map(|cache| cache as Arc<dyn DbCache>))
        .transpose()
}

pub fn define_cache_class(ruby: &Ruby, module: &magnus::RModule) -> Result<(), Error> {
    let class = module.define_class("HybridCache", ruby.class_object())?;
    class.define_singleton_method("_new", function!(HybridCache::new, 3))?;
    class.define_method("flush", method!(HybridCache::flush, 0))?;
    class.define_method("close", method!(HybridCache::close, 0))?;
    Ok(())
}
