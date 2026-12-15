//! The JS face of the project graph assembler. The file-map cache stays in
//! Rust behind a `NativeFileMapCache` handle, so the daemon can carry it from
//! one build to the next without copying it into JS.

use futures::FutureExt;
use futures::future::BoxFuture;
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use indexmap::IndexMap;
use nx_core::models::graph::{FileMap, ProjectGraph};
use nx_core::models::nx_json::NxJsonConfiguration;
use nx_core::models::plugins::{CreateNodesContext, CreateNodesResult};
use nx_core::models::project::ProjectConfiguration;
use nx_core::project_graph::assemble::GraphHook;
use nx_core::project_graph::assemble::built::{
    BuiltGraph, ConfigurationErrorOutput, ErrorOutput, ExecutorLookup, NativeGraphInput,
    record_hook,
};
use nx_core::project_graph::assemble::cache::{
    FileMapCache, hash_lock_files, read_file_map_cache, write_file_map_cache,
};
use nx_core::project_graph::assemble::file_map_from_workspace;
use nx_core::project_graph::assemble::hosted::{CoreGraphPlugin, HostedNodes, HostedPlugin};
use nx_core::project_graph::assemble::output::{
    GraphCachePaths, NativeGraphOutput, write_graph_cache,
};
use nx_core::project_graph::assemble::pipeline::{
    FileChanges, GraphState, PipelineInput, PipelineOutcome, PipelinePlugin, PreviousBuild,
    WorkspaceSnapshot, build_project_graph_from_plugins,
};
use nx_core::project_graph::assemble::prefetch::{self, Call, PrefetchedNodes};
use nx_core::project_graph::configuration::create_nodes::{NodesPlugin, NodesPluginRun};
use nx_core::project_graph::configuration::source_maps::ConfigurationSourceMaps;
use nx_core::project_graph::core_plugins::{CoreContext, CoreNodesPlugin, CorePlugin};
use nx_core::types::FileData as WorkspaceFileData;
use nx_core::workspace::types::ProjectFiles;

use crate::ipc::js::Js;
use crate::plugins::isolation::NativePluginWorkerHost;
use crate::workspace::context::WorkspaceContext;
use crate::workspace::types::NxWorkspaceFilesExternals;

pub type NativeFileMapCache = Arc<FileMapCache>;

/// A plugin as the graph build calls it, besides its host.
#[napi(object, object_to_js = false)]
pub struct NativeGraphPlugin {
    pub name: String,
    /// Its position in nx.json `plugins`; unset for default plugins.
    pub index: Option<u32>,
    /// Default plugins merge after nx.json's plugins and target defaults.
    pub is_default: bool,
    /// The config files its createNodes pattern matched; unset when it has
    /// no createNodes.
    pub create_nodes_files: Option<Vec<String>>,
    /// Results computed earlier for those files, which stand in for running
    /// createNodes again.
    #[napi(
        ts_type = "Array<readonly [plugin: string, file: string, result: import('../project-graph/plugins/public-api').CreateNodesResult]>"
    )]
    pub held_create_nodes: Option<Js<Vec<(String, String, CreateNodesResult)>>>,
    pub has_create_dependencies: bool,
    pub has_create_metadata: bool,
}

/// Files changed since the build whose state is passed along.
#[napi(object, object_to_js = false)]
pub struct NativeFileChanges {
    pub updated_files: HashMap<String, String>,
    pub deleted_files: Vec<String>,
}

#[napi(object, object_from_js = false)]
pub struct GraphHookSettled {
    /// `createNodes`, `createDependencies` or `createMetadata`.
    pub hook: String,
    pub plugin: String,
    pub duration_ms: f64,
}

/// Strong: the build is waiting on the hooks it reports.
pub(crate) type HookSettledCallback =
    ThreadsafeFunction<GraphHookSettled, Unknown<'static>, GraphHookSettled, Status, false, false>;

/// Answers whether each executor's schema says it is `continuous`.
pub(crate) type ResolveExecutorsCallback = ThreadsafeFunction<
    Js<ExecutorLookup>,
    Promise<HashMap<String, bool>>,
    Js<ExecutorLookup>,
    Status,
    false,
    false,
>;

pub type NativeGraphState = Arc<GraphState>;

#[napi(object, object_from_js = false)]
pub struct NativeProjectGraphBuild {
    #[napi(ts_type = "import('../config/project-graph').ProjectGraph")]
    pub project_graph: Js<Arc<ProjectGraph>>,
    /// The source maps and serialized graph, for `readNativeSourceMaps`,
    /// `serializeNativeGraph` and `writeNativeGraphCache`.
    #[napi(ts_type = "ExternalObject<NativeGraphOutput>")]
    pub output: External<NativeGraphOutput>,
    pub file_references: NxWorkspaceFilesExternals,
    /// What the next build of a daemon starts from; only a build without
    /// errors has one.
    #[napi(ts_type = "ExternalObject<NativeGraphState>")]
    pub state: Option<External<NativeGraphState>>,
    /// The file map cache to persist; only a build without errors has one.
    #[napi(ts_type = "ExternalObject<NativeFileMapCache>")]
    pub file_map_cache: Option<External<NativeFileMapCache>>,
    #[napi(
        ts_type = "Array<import('../project-graph/build-project-graph-native').NativeConfigurationError>"
    )]
    pub configuration_errors: Js<Arc<Vec<ConfigurationErrorOutput>>>,
    #[napi(
        ts_type = "Array<import('../project-graph/build-project-graph-native').NativeProjectGraphError>"
    )]
    pub errors: Js<Arc<Vec<ErrorOutput>>>,
}

/// Builds the project graph from the plugins up: createNodes, merging
/// project configurations, workspace files and assembly, with every plugin
/// hosted by the Rust plugin host. `hosts[i]` serves `plugins[i]`.
#[napi(ts_return_type = "Promise<NativeProjectGraphBuild>")]
#[allow(clippy::too_many_arguments)]
pub fn build_project_graph_native(
    env: Env,
    #[napi(
        ts_arg_type = "import('../project-graph/build-project-graph-native').NativeProjectGraphBuildInput"
    )]
    input: Js<NativeGraphInput>,
    context: &WorkspaceContext,
    hosts: Vec<Option<ClassInstance<'_, NativePluginWorkerHost>>>,
    plugins: Vec<NativeGraphPlugin>,
    // `prefetches[i]`, when set, is `plugins[i]`'s createNodes call already
    // under way for its `createNodesFiles`.
    prefetches: Vec<Option<ClassInstance<'_, NativeCreateNodesPrefetch>>>,
    #[napi(ts_arg_type = "ExternalObject<NativeGraphState> | null")] previous: Option<
        &External<NativeGraphState>,
    >,
    changes: Option<NativeFileChanges>,
    #[napi(ts_arg_type = "ExternalObject<NativeFileMapCache> | null")] previous_cache: Option<
        &External<NativeFileMapCache>,
    >,
    #[napi(
        ts_arg_type = "(lookup: { executors: string[]; projects: Record<string, import('../config/workspace-json-project-json').ProjectConfiguration> }) => Promise<Record<string, boolean>>"
    )]
    resolve_executors: ResolveExecutorsCallback,
    #[napi(ts_arg_type = "(settled: GraphHookSettled) => void")] on_hook_settled: Option<
        HookSettledCallback,
    >,
) -> Result<PromiseRaw<'static, NativeProjectGraphBuild>> {
    if hosts.len() != plugins.len() || prefetches.len() != plugins.len() {
        return Err(Error::from_reason(
            "Each plugin needs exactly one plugin host",
        ));
    }
    let input = input.0;
    let nodes_context = Arc::new(CreateNodesContext {
        nx_json_configuration: input.nx_json.clone(),
        workspace_root: input.workspace_root.clone(),
    });
    let core_context = Arc::new(CoreContext {
        workspace_root: std::path::PathBuf::from(&input.workspace_root),
        nx_json: input.nx_json.clone(),
        package_json: input.package_json.clone(),
    });
    let pipeline_plugins = hosts
        .iter()
        .zip(plugins)
        .zip(prefetches)
        .map(|((host, plugin), prefetch)| {
            // A plugin without a host is one of Nx's core plugins, run here.
            let Some(host) = host else {
                let core = CorePlugin::from_name(&plugin.name).ok_or_else(|| {
                    Error::from_reason(format!("\"{}\" has no plugin host", plugin.name))
                })?;
                return Ok(PipelinePlugin {
                    nodes: plugin
                        .create_nodes_files
                        .map(|config_files| NodesPluginRun {
                            plugin: Arc::new(CoreNodesPlugin {
                                plugin: core,
                                context: Arc::clone(&core_context),
                            }),
                            config_files,
                            held: plugin.held_create_nodes.map(|held| held.0),
                        }),
                    graph: Arc::new(CoreGraphPlugin(core)),
                    is_default: plugin.is_default,
                });
            };
            let host = host.plugin_host();
            let nodes = plugin.create_nodes_files.map(|config_files| {
                let hosted: Arc<dyn NodesPlugin> = Arc::new(HostedNodes {
                    host: host.clone(),
                    name: plugin.name.clone(),
                    index: plugin.index,
                    context: Arc::clone(&nodes_context),
                });
                NodesPluginRun {
                    plugin: match &prefetch {
                        Some(prefetch) => prefetch.nodes_plugin(hosted),
                        None => hosted,
                    },
                    config_files,
                    held: plugin.held_create_nodes.map(|held| held.0),
                }
            });
            Ok(PipelinePlugin {
                nodes,
                graph: Arc::new(HostedPlugin {
                    host,
                    name: plugin.name,
                    has_create_dependencies: plugin.has_create_dependencies,
                    has_create_metadata: plugin.has_create_metadata,
                }),
                is_default: plugin.is_default,
            })
        })
        .collect::<Result<Vec<PipelinePlugin>>>()?;
    let (files, reader) = context.inner.snapshot();
    let mut input = input;
    input.cache_inputs.lock_file_hash = hash_lock_files(&files, &input.lock_files)?;
    let previous = previous.map(|state| Arc::clone(state));
    let previous_cache = previous_cache.map(|cache| Arc::clone(cache));
    let changes = changes.map(|changes| FileChanges {
        updated: changes.updated_files,
        deleted: changes.deleted_files,
    });
    let resolve_executors = Arc::new(resolve_executors);

    let promise = env.spawn_future(async move {
        let on_settled = hook_settled_handler(on_hook_settled.map(Arc::new));
        let resolve = executor_resolver(resolve_executors);
        let outcome = build_project_graph_from_plugins(
            PipelineInput {
                nx_json: input.nx_json,
                workspace_root: input.workspace_root,
                cache_inputs: input.cache_inputs,
            },
            pipeline_plugins,
            WorkspaceSnapshot { files, reader },
            PreviousBuild {
                state: previous,
                changes,
                cache: previous_cache,
            },
            &resolve,
            &on_settled,
        )
        .await
        .map_err(|e| Error::from_reason(e.to_string()))?;
        Ok(build_output(outcome))
    })?;
    // SAFETY: the promise is a GC-managed JS value that outlives this frame.
    Ok(unsafe {
        std::mem::transmute::<
            PromiseRaw<'_, NativeProjectGraphBuild>,
            PromiseRaw<'static, NativeProjectGraphBuild>,
        >(promise)
    })
}

/// The JS file map of a workspace context's files, for callers that still
/// read `getFileMap().fileMap`. Its files carry no `deps`.
#[napi(ts_return_type = "import('../config/project-graph').FileMap")]
pub fn read_workspace_file_map(
    #[napi(ts_arg_type = "ExternalObject<Record<string, Array<FileData>>>")]
    project_files: &External<Arc<ProjectFiles>>,
    #[napi(ts_arg_type = "ExternalObject<Array<FileData>>")] global_files: &External<
        Arc<Vec<WorkspaceFileData>>,
    >,
) -> Js<FileMap> {
    Js(file_map_from_workspace(project_files, global_files))
}

/// `null` when the file is missing or unreadable.
#[napi(ts_return_type = "ExternalObject<NativeFileMapCache> | null")]
pub fn read_native_file_map_cache(path: String) -> Option<External<NativeFileMapCache>> {
    read_file_map_cache(Path::new(&path)).map(|cache| External::new(Arc::new(cache)))
}

#[napi]
pub fn write_native_file_map_cache(
    #[napi(ts_arg_type = "ExternalObject<NativeFileMapCache>")] cache: &External<
        NativeFileMapCache,
    >,
    path: String,
) -> anyhow::Result<()> {
    write_file_map_cache(cache, Path::new(&path))
}

/// Reports each settled plugin hook to JS, and records createNodes as a
/// native span; the JS side measures the other hooks per plugin.
pub(crate) fn hook_settled_handler(
    callback: Option<Arc<HookSettledCallback>>,
) -> impl Fn(GraphHook, &str, std::time::Duration) + Send + Sync {
    move |hook, plugin, duration| {
        record_hook(hook, plugin, duration);
        if let Some(callback) = &callback {
            callback.call(
                GraphHookSettled {
                    hook: hook.name().into(),
                    plugin: plugin.into(),
                    duration_ms: duration.as_secs_f64() * 1000.0,
                },
                ThreadsafeFunctionCallMode::NonBlocking,
            );
        }
    }
}

/// Asks JS whether each executor is `continuous`.
pub(crate) fn executor_resolver(
    callback: Arc<ResolveExecutorsCallback>,
) -> impl Fn(
    Vec<String>,
    IndexMap<String, ProjectConfiguration>,
) -> BoxFuture<'static, anyhow::Result<HashMap<String, bool>>>
+ Send
+ Sync {
    move |executors, projects| {
        let callback = Arc::clone(&callback);
        async move {
            let answers = callback
                .call_async(Js(ExecutorLookup {
                    executors,
                    projects,
                }))
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))?
                .await
                .map_err(|e| anyhow::anyhow!(e.to_string()))?;
            Ok(answers)
        }
        .boxed()
    }
}

/// A pipeline outcome as JS receives it.
pub(crate) fn build_output(outcome: PipelineOutcome) -> NativeProjectGraphBuild {
    project_graph_build(&BuiltGraph::from(outcome))
}

/// A finished build as JS receives it.
pub(crate) fn project_graph_build(built: &BuiltGraph) -> NativeProjectGraphBuild {
    let files = built.file_references();
    NativeProjectGraphBuild {
        project_graph: Js(Arc::clone(built.graph())),
        output: External::new(Arc::clone(built.output())),
        file_references: NxWorkspaceFilesExternals {
            project_files: External::new(Arc::clone(&files.project_files)),
            global_files: External::new(Arc::clone(&files.global_files)),
            all_workspace_files: External::new(Arc::clone(&files.all_workspace_files)),
            ignored_index: External::new(Arc::clone(&files.reader)),
        },
        file_map_cache: built
            .state()
            .and_then(|state| state.file_map_cache())
            .map(External::new),
        state: built.state().cloned().map(External::new),
        configuration_errors: Js(Arc::clone(built.configuration_errors())),
        errors: Js(Arc::clone(built.errors())),
    }
}

#[napi(
    ts_return_type = "import('../project-graph/utils/project-configuration/source-maps').ConfigurationSourceMaps"
)]
pub fn read_native_source_maps(
    #[napi(ts_arg_type = "ExternalObject<NativeGraphOutput>")] output: &External<NativeGraphOutput>,
) -> Js<Arc<ConfigurationSourceMaps>> {
    Js(Arc::clone(output.source_maps()))
}

#[napi(object, object_from_js = false)]
pub struct NativeSerializedGraph {
    pub project_graph: String,
    pub source_maps: String,
}

/// The graph and source maps as `JSON.stringify` would write them.
#[napi]
pub fn serialize_native_graph(
    #[napi(ts_arg_type = "ExternalObject<NativeGraphOutput>")] output: &External<NativeGraphOutput>,
) -> Result<NativeSerializedGraph> {
    let serialized = output.serialized().map_err(Error::from_reason)?;
    Ok(NativeSerializedGraph {
        project_graph: serialized.project_graph.clone(),
        source_maps: serialized.source_maps.clone(),
    })
}

#[napi(object)]
pub struct NativeGraphCachePaths {
    pub project_graph: String,
    pub source_maps: String,
    pub file_map: String,
}

pub struct WriteGraphCache {
    output: NativeGraphOutput,
    file_map_cache: Option<Arc<FileMapCache>>,
    paths: GraphCachePaths,
    computed_at: i64,
}

impl Task for WriteGraphCache {
    type Output = ();
    type JsValue = ();

    fn compute(&mut self) -> Result<()> {
        write_graph_cache(
            &self.output,
            self.file_map_cache.as_deref(),
            &self.paths,
            self.computed_at,
        )
        .map_err(|e| Error::from_reason(e.to_string()))
    }

    fn resolve(&mut self, _env: Env, _output: ()) -> Result<()> {
        Ok(())
    }
}

/// Writes the graph cache files from the serialized graph, off the JS
/// thread. The file map is written only when a cache is given.
#[napi(ts_return_type = "Promise<void>")]
pub fn write_native_graph_cache(
    #[napi(ts_arg_type = "ExternalObject<NativeGraphOutput>")] output: &External<NativeGraphOutput>,
    #[napi(ts_arg_type = "ExternalObject<NativeFileMapCache> | null")] file_map_cache: Option<
        &External<Arc<FileMapCache>>,
    >,
    paths: NativeGraphCachePaths,
    computed_at: i64,
) -> AsyncTask<WriteGraphCache> {
    AsyncTask::new(WriteGraphCache {
        output: Arc::clone(output),
        file_map_cache: file_map_cache.map(|cache| Arc::clone(cache)),
        paths: GraphCachePaths {
            project_graph: paths.project_graph,
            source_maps: paths.source_maps,
            file_map: paths.file_map,
        },
        computed_at,
    })
}

#[napi]
pub struct NativeCreateNodesPrefetch {
    host: nx_core::plugins::isolation::host::PluginHost,
    call: Arc<Mutex<Option<Call>>>,
}

#[napi]
impl NativeCreateNodesPrefetch {
    #[napi(factory)]
    pub fn start(
        host: &NativePluginWorkerHost,
        config_files: Vec<String>,
        #[napi(ts_arg_type = "import('../config/nx-json').NxJsonConfiguration")] nx_json: Js<
            NxJsonConfiguration,
        >,
        workspace_root: String,
    ) -> Self {
        let host = host.plugin_host();
        let context = CreateNodesContext {
            nx_json_configuration: nx_json.0,
            workspace_root,
        };
        let call = within_runtime_if_available(|| prefetch::start(&host, config_files, context));
        Self {
            host,
            call: Arc::new(Mutex::new(Some(call))),
        }
    }

    /// Closes the graph session the call opened, once the call settles.
    #[napi]
    pub fn release(&self) {
        let Some(call) = self.call.lock().unwrap().take() else {
            return;
        };
        within_runtime_if_available(|| prefetch::release(&self.host, call));
    }
}

impl NativeCreateNodesPrefetch {
    /// The prefetched call, for a plugin's createNodes in a graph build.
    pub fn nodes_plugin(&self, fallback: Arc<dyn NodesPlugin>) -> Arc<dyn NodesPlugin> {
        Arc::new(PrefetchedNodes::shared(Arc::clone(&self.call), fallback))
    }
}
