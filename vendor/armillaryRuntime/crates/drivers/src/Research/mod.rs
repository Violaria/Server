//! Independent research providers; inference adapters do not own web access.
pub mod Network;
mod Providers;
pub use Providers::{BraveSearch, BuiltIn, SearchProviders, SearxngSearch};
mod Pages;
pub use Pages::PageReader;
