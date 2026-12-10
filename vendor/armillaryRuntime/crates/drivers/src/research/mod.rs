//! Independent research providers; inference adapters do not own web access.
pub mod network;
mod providers;
pub use providers::{BraveSearch, SearchProviders, SearxngSearch, builtIn};
mod pages;
pub use pages::PageReader;
