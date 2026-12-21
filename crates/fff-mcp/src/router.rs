use crate::index::IndexManager;
use crate::server::FffServer;
use fff::SharedFilePicker;
use rmcp::model::*;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SCAN_READY_TIMEOUT: Duration = Duration::from_secs(30);
const SEARCH_TOOLS: [&str; 3] = ["find_files", "grep", "multi_grep"];
const LAZY_PATH_DESCRIPTION: &str = "Absolute project directory to search. Required on every call. Selects exactly this directory as the index root.";
const LAZY_INSTRUCTIONS: &str = "LAZY DIRECTORY MODE: Pass an explicit absolute project directory in path on EVERY search. No directory is indexed at startup. Home, its ancestors, and filesystem roots are rejected. Paths select exactly that directory, not its parent Git repository. Changing directories invalidates your previous cursors. Shared workers keep four recent thread views. Repeat the search if your cursor expires.";

/// Serves the search tools from the index of the directory each call selects.
#[derive(Clone)]
pub struct IndexRouter {
    indexes: Arc<IndexManager>,
    template: FffServer,
    scoped: Arc<std::sync::OnceLock<bool>>,
}

impl IndexRouter {
    pub fn new(indexes: Arc<IndexManager>) -> Self {
        Self {
            indexes,
            scoped: Arc::default(),
            template: FffServer::new(SharedFilePicker::default()),
        }
    }

    pub fn last_activity(&self) -> Arc<AtomicU64> {
        self.template.last_activity()
    }

    fn lazy_selection(
        request: &mut CallToolRequestParams,
    ) -> Result<(Option<String>, Option<String>), ErrorData> {
        let Some(arguments) = request.arguments.as_mut() else {
            return Ok((None, None));
        };
        let path = match arguments.remove("path") {
            None | Some(Value::Null) => None,
            Some(Value::String(path)) => Some(path),
            Some(_) => {
                return Err(ErrorData::invalid_params("path must be a string", None));
            }
        };
        let cursor = arguments
            .get("cursor")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok((path, cursor))
    }
}

impl ServerHandler for IndexRouter {
    fn get_info(&self) -> ServerConfig {
        let mut info = self.template.get_info();
        if self.indexes.is_lazy() {
            info.instructions = info
                .instructions
                .map(|instructions| format!("{LAZY_INSTRUCTIONS}\n\n{instructions}"));
        }
        info
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let mut result = self.template.list_tools(request, context).await?;
        if self.indexes.is_lazy() {
            for tool in &mut result.tools {
                require_directory_path(tool);
            }
        }
        Ok(result)
    }

    async fn call_tool(
        &self,
        mut request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if !SEARCH_TOOLS.contains(&request.name.as_ref()) {
            return self.template.call_tool(request, context).await;
        }
        self.template
            .last_activity()
            .store(now_secs(), Ordering::Relaxed);
        let lazy = self.indexes.is_lazy();
        let (path, cursor) = if lazy {
            Self::lazy_selection(&mut request)?
        } else {
            (None, None)
        };
        let indexes = Arc::clone(&self.indexes);
        let owner = context
            .meta
            .get("threadId")
            .map(|value| {
                value
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 256)
                    .map(str::to_owned)
                    .ok_or_else(|| ErrorData::invalid_params("Invalid threadId", None))
            })
            .transpose()?;
        if *self.scoped.get_or_init(|| owner.is_some()) != owner.is_some() {
            return Err(ErrorData::invalid_params(
                "Inconsistent threadId metadata",
                None,
            ));
        }
        let (index, server) = tokio::task::spawn_blocking(move || {
            let (index, server) = if let Some(id) = owner {
                indexes.for_thread(id, path.as_deref(), cursor.as_deref())?
            } else {
                let index = indexes.select_for_search(path.as_deref(), cursor.as_deref())?;
                let server = index.server.clone();
                (index, server)
            };
            index.wait_for_scan(SCAN_READY_TIMEOUT)?;
            Ok::<_, ErrorData>((index, server))
        })
        .await
        .map_err(|error| {
            ErrorData::internal_error(format!("Search task failed: {error}"), None)
        })??;

        let response = server.call_tool(request, context).await?;
        let CallToolResponse::Complete(mut result) = response else {
            return Ok(response);
        };
        index.append_watcher_notice(&mut result)?;
        if lazy {
            result.content.insert(
                0,
                ContentBlock::text(format!("Directory: {}", index.path.display())),
            );
        }
        Ok(CallToolResponse::Complete(result))
    }
}

fn require_directory_path(tool: &mut Tool) {
    let mut schema = (*tool.input_schema).clone();
    if let Some(Value::Object(properties)) = schema.get_mut("properties") {
        properties.insert(
            "path".into(),
            json!({ "type": "string", "description": LAZY_PATH_DESCRIPTION }),
        );
    }
    let required = schema
        .entry("required")
        .or_insert_with(|| Value::Array(Vec::new()));
    if let Value::Array(names) = required
        && !names.iter().any(|name| name == "path")
    {
        names.push(Value::String("path".into()));
    }
    tool.input_schema = Arc::new(schema);
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
