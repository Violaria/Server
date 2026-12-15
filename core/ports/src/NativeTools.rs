//! Provider tools have separate authority from local executable tools.
use crate::{Fault, Result};
use ArmillaryProtocol::NativeToolPermission;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelToolMode {
    /// Every declaration must match the frozen Session/child/node permission.
    #[default]
    Authorized,
    /// Internal summaries and selectors never dispatch hosted tools.
    Disabled,
}

/// A scope that states no native tool permissions grants none.
fn Granted(Permissions: Option<&[NativeToolPermission]>) -> &[NativeToolPermission] {
    match Permissions {
        Some(Explicit) => Explicit,
        // An omitted grant list confers no access.
        None => Default::default(),
    }
}

pub fn RequireSubset(
    Child: Option<&[NativeToolPermission]>,
    Parent: Option<&[NativeToolPermission]>,
) -> Result<()> {
    let Parent = Granted(Parent);
    for Permission in Granted(Child) {
        if !Parent
            .iter()
            .any(|Allowed| Allowed.Tool == Permission.Tool && Allowed.Driver == Permission.Driver)
        {
            return Err(Fault::New(
                "Model.ToolAuthority",
                "Native tool permission exceeds the parent scope",
            ));
        }
    }
    Ok(())
}
