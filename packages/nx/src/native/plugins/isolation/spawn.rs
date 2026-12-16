//! Builds a plugin host from what JS resolved about a plugin.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::host::{
    MESSAGE_TIMEOUT, NO_TIMEOUT, PluginHost, PluginHostHooks, PluginHostOptions, WorkerTemplate,
};
use crate::ipc::framing::max_message_size;
use crate::models::nx_json::PluginConfiguration;
use crate::utils::socket_path::plugin_socket_path;

// Long enough to bridge two hook calls of one command, such as resolving a
// local plugin and then building the graph.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(1);

/// A plugin and how to start its worker, as JS resolves it.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginSpec {
    pub plugin: PluginConfiguration,
    /// The resolved plugin name, until the worker reports its own.
    pub name: String,
    pub root: String,
    pub plugin_path: String,
    #[serde(rename = "shouldRegisterTSTranspiler")]
    pub should_register_ts_transpiler: bool,
    pub workspace_root: String,
    pub worker: WorkerSpec,
}

/// How to start a worker. The host puts each worker's socket path into
/// `args` at `socket_arg`.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerSpec {
    pub program: String,
    pub args: Vec<String>,
    pub socket_arg: usize,
    pub cwd: String,
    /// What the first worker inherits, until the host is given another.
    pub env: HashMap<String, String>,
}

/// The limits a host enforces, read from the environment on the JS thread.
#[derive(Clone, Copy, Debug)]
pub struct HostLimits {
    no_timeouts: bool,
    max_message_size: Option<u64>,
}

impl HostLimits {
    pub fn from_env() -> Self {
        Self {
            no_timeouts: std::env::var("NX_PLUGIN_NO_TIMEOUTS").is_ok_and(|v| v == "true"),
            max_message_size: max_message_size(),
        }
    }
}

/// A host for one plugin.
pub fn host_from_spec(spec: PluginSpec, hooks: PluginHostHooks, limits: HostLimits) -> PluginHost {
    let worker = WorkerTemplate {
        program: spec.worker.program,
        args: spec.worker.args,
        socket_arg: spec.worker.socket_arg,
        cwd: spec.worker.cwd.into(),
    };
    let workspace_root = spec.workspace_root.clone();
    let options = PluginHostOptions {
        name: spec.name,
        plugin: spec.plugin,
        root: spec.root,
        plugin_path: spec.plugin_path,
        should_register_ts_transpiler: spec.should_register_ts_transpiler,
        workspace_root: spec.workspace_root,
        message_timeout: if limits.no_timeouts {
            NO_TIMEOUT
        } else {
            MESSAGE_TIMEOUT
        },
        max_message_size: limits.max_message_size,
        shutdown_grace: SHUTDOWN_GRACE,
        worker,
        socket_path: Arc::new(move || plugin_socket_path(&workspace_root, socket_id())),
    };
    PluginHost::new(options, hooks, spec.worker.env)
}

/// The pid for diagnostics, a counter so ids never repeat in this process,
/// and random bytes for a pid reused across runs.
fn socket_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let random = u32::from_be_bytes(rand::random());
    format!("{}-{}-{random:08x}", std::process::id(), base36(counter))
}

fn base36(mut n: u64) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut digits = Vec::new();
    loop {
        digits.push(DIGITS[(n % 36) as usize]);
        n /= 36;
        if n == 0 {
            break;
        }
    }
    digits.reverse();
    String::from_utf8(digits).expect("ASCII digits")
}
