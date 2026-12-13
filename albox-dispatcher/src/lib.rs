//! Manifest discovery and request handling for albox applications.

pub mod catalog;
pub mod ipc;

pub use catalog::{AppManifest, Catalog, CatalogError};
