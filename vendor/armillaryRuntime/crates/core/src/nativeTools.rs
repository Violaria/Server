//! Provider tools have separate authority from local executable tools.
use crate::{Fault, Result};
use armillaryProtocol::NativeToolPermission;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelToolMode {
    /// Every declaration must match the frozen Session/child/node permission.
    #[default]
    Authorized,
    /// Internal summaries and selectors never dispatch hosted tools.
    Disabled,
}

/// A scope that states no native tool permissions grants none.
fn granted(permissions: Option<&[NativeToolPermission]>) -> &[NativeToolPermission] {
    permissions.unwrap_or_default()
}

pub fn requireSubset(
    child: Option<&[NativeToolPermission]>,
    parent: Option<&[NativeToolPermission]>,
) -> Result<()> {
    let parent = granted(parent);
    for permission in granted(child) {
        if !parent
            .iter()
            .any(|allowed| allowed.tool == permission.tool && allowed.driver == permission.driver)
        {
            return Err(Fault::new(
                "model.toolAuthority",
                "Native tool permission exceeds the parent scope",
            ));
        }
    }
    Ok(())
}
