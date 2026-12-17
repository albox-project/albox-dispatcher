//! Manifest discovery and request handling for albox applications.
pub mod catalog;
pub mod ipc;
pub mod runtime;
pub use catalog::{AppManifest, Catalog, CatalogError, PreferenceAcl};
