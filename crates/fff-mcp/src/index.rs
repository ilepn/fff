use crate::server::FffServer;
use fff::file_picker::FilePicker;
use fff::{FilePickerOptions, SharedFilePicker, SharedFrecency};
use rmcp::ErrorData;
use rmcp::model::{CallToolResult, ContentBlock};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub(crate) struct SearchIndex {
    pub path: PathBuf,
    pub picker: SharedFilePicker,
    pub server: FffServer,
    pub watch: bool,
}

impl SearchIndex {
    pub fn validate_cursor(&self, cursor: Option<&str>) -> Result<(), ErrorData> {
        if let Some(cursor) = cursor
            && !self.server.has_cursor(cursor)
        {
            return Err(unknown_cursor());
        }
        Ok(())
    }

    pub fn wait_for_scan(&self, timeout: std::time::Duration) -> Result<(), ErrorData> {
        if !self.picker.wait_for_scan(timeout) {
            return Err(ErrorData::internal_error(
                "Index is still building; retry shortly",
                None,
            ));
        }
        let guard = self
            .picker
            .read()
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        let picker = guard
            .as_ref()
            .ok_or_else(|| ErrorData::internal_error("File picker not initialized", None))?;
        if let Some(error) = picker.scan_error() {
            return Err(ErrorData::internal_error(
                format!("Directory scan failed: {error}; retry without a cursor to rebuild"),
                None,
            ));
        }
        Ok(())
    }

    pub fn append_watcher_notice(&self, result: &mut CallToolResult) -> Result<(), ErrorData> {
        if !self.watch {
            return Ok(());
        }
        let guard = self
            .picker
            .read()
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        if let Some(picker) = guard.as_ref() {
            if let Some(error) = picker.watcher_error() {
                result.content.push(ContentBlock::text(format!("Warning: filesystem watcher failed: {error}. Results are a snapshot and may become stale.")));
            } else if !picker.get_scan_progress().is_watcher_ready {
                result.content.push(ContentBlock::text("Filesystem watcher is still starting; results are a snapshot until it is ready."));
            }
        }
        Ok(())
    }
}

fn unknown_cursor() -> ErrorData {
    ErrorData::invalid_params(
        "Unknown or expired cursor for this directory; repeat the search without a cursor",
        None,
    )
}

struct ThreadView {
    id: String,
    index: Arc<SearchIndex>,
    server: FffServer,
}

const MAX_THREAD_VIEWS: usize = 4;

pub(crate) struct IndexManager {
    views: Mutex<std::collections::VecDeque<ThreadView>>,
    active: Mutex<Option<Arc<SearchIndex>>>,
    default_path: Option<PathBuf>,
    options: FilePickerOptions,
    frecency: SharedFrecency,
}

impl IndexManager {
    pub fn new(
        default_path: Option<PathBuf>,
        options: FilePickerOptions,
        frecency: SharedFrecency,
    ) -> Result<Self, ErrorData> {
        let manager = Self {
            active: Mutex::new(None),
            views: Mutex::default(),
            default_path,
            options,
            frecency,
        };
        if manager.default_path.is_some() {
            manager.select(None)?;
        }
        Ok(manager)
    }

    pub fn is_lazy(&self) -> bool {
        self.default_path.is_none()
    }

    pub fn select(&self, path: Option<&str>) -> Result<Arc<SearchIndex>, ErrorData> {
        self.select_for_search(path, None)
    }

    pub fn select_for_search(
        &self,
        path: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<Arc<SearchIndex>, ErrorData> {
        let path = self.resolve(path)?;
        let mut active = self.active.lock().map_err(|_| {
            ErrorData::internal_error("Failed to acquire index selection lock", None)
        })?;
        if let Some(index) = active.as_ref().filter(|index| index.path == path) {
            if self.is_lazy() {
                index.validate_cursor(cursor)?;
            }
            let failed = index
                .picker
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().and_then(|picker| picker.scan_error()))
                .is_some();
            if !failed {
                return Ok(Arc::clone(index));
            }
        }
        if self.is_lazy() && cursor.is_some() {
            return Err(unknown_cursor());
        }

        let index = self.open_index(path)?;
        let previous = active.replace(Arc::clone(&index));
        drop(active);
        // In-flight searches retain their own index until their request completes.
        drop(previous);
        Ok(index)
    }

    fn open_index(&self, path: PathBuf) -> Result<Arc<SearchIndex>, ErrorData> {
        let picker = SharedFilePicker::default();
        FilePicker::new_with_shared_state(
            picker.clone(),
            self.frecency.clone(),
            FilePickerOptions {
                base_path: path
                    .to_str()
                    .ok_or_else(|| ErrorData::invalid_params("path must be valid UTF-8", None))?
                    .to_owned(),
                enable_mmap_cache: self.options.enable_mmap_cache,
                enable_content_indexing: self.options.enable_content_indexing,
                mode: self.options.mode,
                cache_budget: self.options.cache_budget.as_ref().map(|budget| {
                    let mut copy = fff::ContentCacheBudget::with_max_files(budget.max_files);
                    copy.max_bytes = budget.max_bytes;
                    copy.max_file_size = budget.max_file_size;
                    copy
                }),
                watch: self.options.watch,
                follow_symlinks: self.options.follow_symlinks,
                enable_fs_root_scanning: self.options.enable_fs_root_scanning,
                enable_home_dir_scanning: self.options.enable_home_dir_scanning,
                git_recency: self.options.git_recency,
            },
        )
        .map_err(|error| {
            ErrorData::invalid_params(format!("Failed to initialize directory: {error}"), None)
        })?;
        let index = Arc::new(SearchIndex {
            path,
            server: FffServer::new(picker.clone()),
            picker,
            watch: self.options.watch,
        });
        Ok(index)
    }

    fn resolve(&self, path: Option<&str>) -> Result<PathBuf, ErrorData> {
        let path = match (self.default_path.as_ref(), path) {
            (Some(default), _) => default.clone(),
            (None, Some(path)) => {
                let path = Path::new(path);
                if !path.is_absolute() {
                    return Err(ErrorData::invalid_params(
                        "path must be an absolute directory",
                        None,
                    ));
                }
                canonical_directory(path)?
            }
            (None, None) => {
                return Err(ErrorData::invalid_params(
                    "Lazy mode requires an explicit absolute directory in path on every search",
                    None,
                ));
            }
        };
        if self.is_lazy() {
            validate_lazy_root(&path)?;
        }

        Ok(path)
    }

    pub fn for_thread(
        &self,
        id: String,
        path: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<(Arc<SearchIndex>, FffServer), ErrorData> {
        let root = self.resolve(path)?;
        let mut opened = None;
        loop {
            let mut views = self
                .views
                .lock()
                .map_err(|_| ErrorData::internal_error("Thread view lock failed", None))?;
            let current = views.iter().position(|v| v.id == id);
            let usable = |v: &ThreadView| {
                v.index.path == root
                    && v.index
                        .picker
                        .read()
                        .is_ok_and(|guard| guard.as_ref().is_some_and(|p| p.scan_error().is_none()))
            };
            let matching = current.and_then(|i| views.get(i)).filter(|v| usable(v));
            if let Some(key) = cursor
                && !matching.is_some_and(|v| v.server.has_cursor(key))
            {
                return Err(unknown_cursor());
            }
            let index = if let Some(view) = matching.or_else(|| views.iter().find(|v| usable(v))) {
                Arc::clone(&view.index)
            } else if let Some(index) = opened.take() {
                index
            } else {
                // A concurrent first search may have published this root while we opened it.
                drop(views);
                opened = Some(self.open_index(root.clone())?);
                continue;
            };
            let server = matching
                .filter(|v| Arc::ptr_eq(&v.index, &index))
                .map(|v| v.server.clone())
                .unwrap_or_else(|| FffServer::new(index.picker.clone()));
            let previous = if let Some(slot) = current {
                views.remove(slot)
            } else if views.len() >= MAX_THREAD_VIEWS {
                views.pop_front()
            } else {
                None
            };
            views.push_back(ThreadView {
                id,
                index: Arc::clone(&index),
                server: server.clone(),
            });
            drop(views);
            drop(previous);
            return Ok((index, server));
        }
    }

    pub fn shutdown(&self) {
        if let Ok(mut views) = self.views.lock() {
            views.clear();
        }
        if let Ok(mut active) = self.active.lock() {
            let previous = active.take();
            drop(active);
            drop(previous);
        }
    }
}

impl Drop for SearchIndex {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.picker.write() {
            if let Some(picker) = guard.as_mut() {
                picker.stop_background_monitor();
            }
            // Taking the picker cancels background scan jobs and breaks watcher ownership.
            guard.take();
        }
    }
}

pub(crate) fn canonical_directory(path: &Path) -> Result<PathBuf, ErrorData> {
    let path = fff::path_utils::canonicalize(path).map_err(|error| {
        ErrorData::invalid_params(format!("Cannot resolve directory: {error}"), None)
    })?;
    if !path.is_dir() {
        return Err(ErrorData::invalid_params(
            "path must name a directory",
            None,
        ));
    }
    Ok(path)
}

fn validate_lazy_root(path: &Path) -> Result<(), ErrorData> {
    let contains_home = dirs::home_dir()
        .and_then(|home| fff::path_utils::canonicalize(home).ok())
        .is_some_and(|home| home.starts_with(path));
    if path.parent().is_none() || contains_home {
        return Err(ErrorData::invalid_params(
            "Choose a narrower directory: lazy mode does not index home, its ancestors, or filesystem roots",
            None,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manager() -> IndexManager {
        IndexManager::new(
            None,
            FilePickerOptions {
                watch: false,
                ..Default::default()
            },
            SharedFrecency::default(),
        )
        .unwrap()
    }

    #[test]
    fn pooled_views_share_picker_and_bound_retention() {
        let root = tempfile::tempdir().unwrap();
        let manager = manager();
        let open = |id: &str| {
            manager
                .for_thread(id.to_owned(), root.path().to_str(), None)
                .unwrap()
                .0
        };
        let first = open("a");
        assert!(Arc::ptr_eq(&first, &open("b")));
        for i in 0..10 {
            open(&i.to_string());
        }
        assert_eq!(manager.views.lock().unwrap().len(), MAX_THREAD_VIEWS);
        assert!(manager.active.lock().unwrap().is_none());
        manager.shutdown();
        assert_eq!(Arc::strong_count(&first), 1);
    }

    #[test]
    fn lazy_start_has_no_picker_and_missing_path_does_not_initialize() {
        let manager = manager();
        assert!(manager.active.lock().unwrap().is_none());
        assert!(manager.select(None).is_err());
        assert!(manager.select(Some(".")).is_err());
        assert!(manager.active.lock().unwrap().is_none());
    }

    #[test]
    fn home_and_ancestors_are_rejected() {
        let manager = manager();
        let home = dirs::home_dir().unwrap();
        for path in home.ancestors() {
            assert!(manager.select(path.to_str()).is_err());
        }
        assert!(manager.select(home.join(".").to_str()).is_err());
        assert!(manager.active.lock().unwrap().is_none());
    }

    #[test]
    fn explicit_subdirectory_is_not_promoted_to_git_root_and_is_reused() {
        let repo = tempfile::tempdir().unwrap();
        git2::Repository::init(repo.path()).unwrap();
        let child = repo.path().join("child");
        std::fs::create_dir(&child).unwrap();
        let manager = manager();
        let first = manager.select(child.to_str()).unwrap();
        let again = manager.select(child.join(".").to_str()).unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(first.path, canonical_directory(&child).unwrap());
        let old = Arc::downgrade(&first);
        drop(first);
        drop(again);
        manager.select(repo.path().to_str()).unwrap();
        assert!(old.upgrade().is_none());
    }

    #[test]
    fn bad_directory_preserves_current_index() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, "fixture").unwrap();
        let manager = manager();
        let first = manager.select(dir.path().to_str()).unwrap();
        assert!(manager.select(file.to_str()).is_err());
        assert!(manager.select(dir.path().join("missing").to_str()).is_err());
        assert!(Arc::ptr_eq(
            &first,
            &manager.select(dir.path().to_str()).unwrap()
        ));
    }

    #[test]
    fn stale_cursor_does_not_switch_or_start_an_index() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let manager = manager();
        assert!(
            manager
                .select_for_search(a.path().to_str(), Some("stale"))
                .is_err()
        );
        assert!(manager.active.lock().unwrap().is_none());
        let first = manager.select(a.path().to_str()).unwrap();
        assert!(
            manager
                .select_for_search(b.path().to_str(), Some("stale"))
                .is_err()
        );
        assert!(Arc::ptr_eq(
            &first,
            manager.active.lock().unwrap().as_ref().unwrap()
        ));
    }

    #[test]
    fn switched_index_lives_until_its_last_request_finishes() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let manager = manager();
        let request = manager.select(a.path().to_str()).unwrap();
        let picker = request.picker.clone();
        manager.select(b.path().to_str()).unwrap();
        request
            .wait_for_scan(std::time::Duration::from_secs(10))
            .unwrap();
        assert!(picker.read().unwrap().is_some());
        drop(request);
        assert!(picker.read().unwrap().is_none());
    }

    #[test]
    fn failed_rescan_is_reported_and_next_selection_rebuilds() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("project");
        std::fs::create_dir(&root).unwrap();
        let manager = manager();
        let first = manager.select(root.to_str()).unwrap();
        first
            .wait_for_scan(std::time::Duration::from_secs(10))
            .unwrap();
        assert!(
            first
                .picker
                .wait_for_indexing_complete(std::time::Duration::from_secs(10))
        );
        std::fs::remove_dir(&root).unwrap();
        first
            .picker
            .trigger_full_rescan_async(&manager.frecency)
            .unwrap();
        let error = first
            .wait_for_scan(std::time::Duration::from_secs(10))
            .unwrap_err();
        assert!(error.message.contains("Directory scan failed"), "{error}");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("recovered.txt"), "fixture").unwrap();
        let retry = manager.select(root.to_str()).unwrap();
        assert!(!Arc::ptr_eq(&first, &retry));
        retry
            .wait_for_scan(std::time::Duration::from_secs(10))
            .unwrap();
        assert_eq!(
            retry
                .picker
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .get_files()
                .len(),
            1
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlink_to_home_is_rejected_and_project_alias_reuses_index() {
        let dir = tempfile::tempdir().unwrap();
        let home_link = dir.path().join("home-link");
        std::os::unix::fs::symlink(dirs::home_dir().unwrap(), &home_link).unwrap();
        let manager = manager();
        assert!(manager.select(home_link.to_str()).is_err());
        let project = tempfile::tempdir().unwrap();
        let project_link = dir.path().join("project-link");
        std::os::unix::fs::symlink(project.path(), &project_link).unwrap();
        let first = manager.select(project.path().to_str()).unwrap();
        assert!(Arc::ptr_eq(
            &first,
            &manager.select(project_link.to_str()).unwrap()
        ));
    }

    #[cfg(windows)]
    #[test]
    fn home_case_variant_is_rejected() {
        let home = dirs::home_dir().unwrap().to_string_lossy().to_uppercase();
        assert!(manager().select(Some(&home)).is_err());
    }
}
