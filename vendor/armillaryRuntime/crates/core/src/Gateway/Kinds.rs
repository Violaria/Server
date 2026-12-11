//! Gateway configuration kinds. The Protocol registry names each kind; a
//! constant here binds to the entry that carries its wire type.
use ArmillaryProtocol::GatewayConfigurationKinds;

pub const Routes: &str = KindOf("GatewayRoute");
pub const Policies: &str = KindOf("GatewayPolicy");
pub const Consumers: &str = KindOf("GatewayConsumerBinding");
pub const Quotas: &str = KindOf("GatewayQuotaGroup");
pub const InstancePolicies: &str = KindOf("GatewayInstancePolicy");
pub const Prices: &str = KindOf("GatewayPrice");

/// Every kind this crate names, in registry order.
pub const All: &[&str] = &[
    Routes,
    Policies,
    Consumers,
    Quotas,
    InstancePolicies,
    Prices,
];

const fn SameText(Left: &str, Right: &str) -> bool {
    let Left = Left.as_bytes();
    let Right = Right.as_bytes();
    if Left.len() != Right.len() {
        return false;
    }
    let mut Index = 0;
    while Index < Left.len() {
        if Left[Index] != Right[Index] {
            return false;
        }
        Index += 1;
    }
    true
}

/// The registered kind whose configurations carry `wireType`. A type the
/// registry does not list stops the build.
const fn KindOf(WireType: &str) -> &'static str {
    let mut Index = 0;
    while Index < GatewayConfigurationKinds.len() {
        let (Kind, Registered) = GatewayConfigurationKinds[Index];
        if SameText(Registered, WireType) {
            return Kind;
        }
        Index += 1;
    }
    panic!("Gateway configuration wire type is absent from the Protocol registry")
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn EveryRegisteredKindIsNamed() {
        let Registered: Vec<&str> = GatewayConfigurationKinds
            .iter()
            .map(|(Kind, _)| *Kind)
            .collect();
        assert_eq!(Registered, All);
    }

    #[test]
    fn TheInstancePolicyKindIsDistinctFromTheBackendInstanceKind() {
        assert!(crate::Configuration::WireType(InstancePolicies).is_err());
    }
}
