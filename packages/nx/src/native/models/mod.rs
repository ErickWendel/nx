//! Rust mirrors of the config, graph and plugin types in `packages/nx/src`,
//! for the daemon client and the plugin host. Every declared field is typed;
//! open shapes keep undeclared keys in a `rest` bag. Their serde form is the
//! shape they have both on sockets and in JS.

pub mod graph;
pub mod nx_json;
pub mod plugins;
pub mod project;

#[cfg(test)]
mod tests;
