use std::io::{self, ErrorKind};

use nessa_storage_project::coordinated::cache::PageCache;

pub(crate) const MAX_PAGE_CACHE_MIB: u32 = 1024;

pub(crate) fn page_cache(mib: u32) -> io::Result<Box<dyn PageCache>> {
    if !(1..=MAX_PAGE_CACHE_MIB).contains(&mib) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("page cache budget must be between 1 and {MAX_PAGE_CACHE_MIB} MiB"),
        ));
    }

    #[cfg(target_os = "linux")]
    {
        Ok(Box::new(linux::MemfdPages::new_memfd(mib)))
    }

    #[cfg(not(target_os = "linux"))]
    {
        Err(io::Error::new(
            ErrorKind::Unsupported,
            "page caching requires Linux",
        ))
    }
}

#[cfg(target_os = "linux")]
mod linux;
