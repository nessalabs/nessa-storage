use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::{io, ptr};

use crate::{IndexPin, ProjectView};

type Registry = Mutex<HashMap<String, Weak<PathPin>>>;

#[derive(Default)]
pub(super) struct Pins(Arc<Registry>);

struct PathPin {
    path: String,
    registry: Weak<Registry>,
    index: Mutex<Option<Arc<dyn IndexPin>>>,
}

impl IndexPin for PathPin {}

impl Drop for PathPin {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let mut entries = registry.lock().unwrap_or_else(|poison| poison.into_inner());
            if entries
                .get(&self.path)
                .is_some_and(|entry| ptr::eq(entry.as_ptr(), self))
            {
                entries.remove(&self.path);
            }
        }
    }
}

pub(super) struct PreparedPin {
    path: Arc<PathPin>,
    index: Option<Arc<dyn IndexPin>>,
}

impl PreparedPin {
    pub(super) fn install(self) {
        *self
            .path
            .index
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = self.index;
    }
}

impl Pins {
    pub(super) fn retain(&self, path: &str, index: Option<Arc<dyn IndexPin>>) -> Arc<dyn IndexPin> {
        let mut entries = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
        if let Some(pin) = entries.get(path).and_then(Weak::upgrade) {
            drop(entries);
            if let Some(index) = index {
                let mut current = pin
                    .index
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                current.get_or_insert(index);
            }
            return pin;
        }
        let guard = Arc::new(PathPin {
            path: path.to_owned(),
            registry: Arc::downgrade(&self.0),
            index: Mutex::new(index),
        });
        entries.insert(path.to_owned(), Arc::downgrade(&guard));
        guard
    }

    pub(super) fn prepare(&self, view: &ProjectView) -> io::Result<Vec<PreparedPin>> {
        let paths: Vec<_> = self
            .0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        paths
            .into_iter()
            .map(|path| {
                let index = view.pin(&path.path)?;
                Ok(PreparedPin { path, index })
            })
            .collect()
    }
}
