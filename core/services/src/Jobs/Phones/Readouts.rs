//! A second, independent gate for public data. Values are never control aliases.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhoneReadoutGrant {
    PhoneId: String,
    BindingRevision: u64,
    Recipe: String,
    Workspace: String,
    Package: String,
    Fields: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) Visual: bool,
    /// Exact model binding allowed to see a crop on its next main turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) Models: Vec<ArmillaryProtocol::VersionRef>,
    /// Separate permission for the exact realtime capability binding and revision.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) Realtime: Vec<ArmillaryProtocol::VersionRef>,
}

impl PhoneReadoutGrant {
    pub(crate) fn Valid(&self) -> bool {
        self.PhoneId.len() == 64
            && self.PhoneId.bytes().all(|C| C.is_ascii_hexdigit())
            && self.BindingRevision > 0
            && [&self.Recipe, &self.Workspace, &self.Package]
                .iter()
                .all(|S| !S.is_empty() && S.len() <= 192)
            && (self.Visual || !self.Fields.is_empty())
            && ((self.Realtime.is_empty() && self.Models.is_empty()) || self.Visual)
            && self.Realtime.len() + self.Models.len() <= 16
            && self
                .Realtime
                .iter()
                .chain(&self.Models)
                .all(|R| R.Revision > 0 && !R.Id.is_empty() && R.Id.len() <= 192)
            && self.Fields.len() <= 64
            && self.Fields.iter().all(|Key| SafeAlias(Key))
    }

    pub(super) fn Matches(&self, Request: &PhoneDispatch, Recipe: &str, Workspace: &str) -> bool {
        self.PhoneId == Request.PhoneId
            && Some(self.BindingRevision) == Request.BindingRevision
            && self.Package == Request.Package
            && self.Recipe == Recipe
            && self.Workspace == Workspace
    }

    pub(super) fn Project(&self, Element: &PhoneElement) -> Option<Value> {
        let Key = Element.Role.strip_prefix("Readout.")?;
        if Element.Enabled || !self.Fields.iter().any(|F| F == Key) {
            return None;
        }
        let Text = Element.Label.as_deref()?;
        if Text.trim().is_empty() || Text.len()>192 || Text.chars().count()>64 ||
            Text.chars().any(|C| C.is_control() || matches!(C,'\u{200b}'..='\u{200f}'|'\u{2028}'..='\u{202e}'|'\u{2060}'..='\u{206f}'|'\u{feff}')) ||
            Text.split(|C:char| !C.is_numeric()).any(|Part| Part.chars().count()>6) {
            return None;
        }
        Some(json!({"Field":Key,"Value":Text}))
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn ReadoutsAreScopedAndInertAcrossLocales() {
        let Grant = PhoneReadoutGrant {
            PhoneId: "b".repeat(64),
            BindingRevision: 3,
            Recipe: "Reader".into(),
            Workspace: "Local".into(),
            Package: "example.catalog".into(),
            Visual: false,
            Realtime: vec![],
            Models: vec![],
            Fields: vec!["Title".into(), "Amount".into()],
        };
        assert!(Grant.Valid());
        let mut Additional = Grant.clone();
        Additional.Models.push(ArmillaryProtocol::VersionRef {
            Id: "vision".into(),
            Revision: 1,
        });
        assert!(!Additional.Valid());
        Additional.Visual = true;
        assert!(Additional.Valid());
        Additional.Models[0].Revision = 0;
        assert!(!Additional.Valid());
        let mut Request = PhoneDispatch {
            Screen: None,
            PhoneId: Grant.PhoneId.clone(),
            Package: Grant.Package.clone(),
            Action: PhoneAction::Observe,
            BindingRevision: Some(3),
            ConnectionId: String::new(),
            Generation: None,
            Registration: String::new(),
            Owner: String::new(),
            Phase: "Execute".into(),
            DeadlineMs: 1,
            Operation: None,
            Step: None,
        };
        assert!(Grant.Matches(&Request, "Reader", "Local"));
        assert!(!Grant.Matches(&Request, "Other", "Local"));
        assert!(!Grant.Matches(&Request, "Reader", "Other"));
        Request.BindingRevision = Some(4);
        assert!(!Grant.Matches(&Request, "Reader", "Local"));
        Request.BindingRevision = Some(3);
        Request.Package = "example.other".into();
        assert!(!Grant.Matches(&Request, "Reader", "Local"));
        let mut E = PhoneElement {
            Reference: "opaque".into(),
            Role: "Readout.Amount".into(),
            Label: None,
            Enabled: false,
        };
        for Text in ["£12.90", "$3.80", "¥8.9", "€ 7,50", "定食"] {
            E.Label = Some(Text.into());
            assert_eq!(
                Grant.Project(&E),
                Some(json!({"Field":"Amount","Value":Text}))
            );
        }
        for Text in ["", "a\nb", "\u{202e}hi", "1234567890"] {
            E.Label = Some(Text.into());
            assert!(Grant.Project(&E).is_none());
        }
        E.Label = Some("abc".into());
        E.Enabled = true;
        assert!(Grant.Project(&E).is_none());
        E.Enabled = false;
        E.Role = "Readout.Other".into();
        assert!(Grant.Project(&E).is_none());
    }
}
