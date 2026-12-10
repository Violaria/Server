//! Independent research providers; inference adapters do not own web access.
pub mod Network;
mod Providers;
pub use Providers::{BraveSearch, SearchProviders, SearxngSearch, builtIn};
mod Pages;
pub use Pages::PageReader;
