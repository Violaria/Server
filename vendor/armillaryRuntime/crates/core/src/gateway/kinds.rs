//! Gateway configuration kinds. The Protocol registry names each kind; a
//! constant here binds to the entry that carries its wire type.
use armillaryProtocol::GATEWAY_CONFIGURATION_KINDS;

pub const ROUTES: &str = kindOf("GatewayRoute");
pub const POLICIES: &str = kindOf("GatewayPolicy");
pub const CONSUMERS: &str = kindOf("GatewayConsumerBinding");
pub const QUOTAS: &str = kindOf("GatewayQuotaGroup");
pub const INSTANCE_POLICIES: &str = kindOf("GatewayInstancePolicy");
pub const PRICES: &str = kindOf("GatewayPrice");

/// Every kind this crate names, in registry order.
pub const ALL: &[&str] = &[
    ROUTES,
    POLICIES,
    CONSUMERS,
    QUOTAS,
    INSTANCE_POLICIES,
    PRICES,
];

const fn sameText(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// The registered kind whose configurations carry `wireType`. A type the
/// registry does not list stops the build.
const fn kindOf(wireType: &str) -> &'static str {
    let mut index = 0;
    while index < GATEWAY_CONFIGURATION_KINDS.len() {
        let (kind, registered) = GATEWAY_CONFIGURATION_KINDS[index];
        if sameText(registered, wireType) {
            return kind;
        }
        index += 1;
    }
    panic!("Gateway configuration wire type is absent from the Protocol registry")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn everyRegisteredKindIsNamed() {
        let registered: Vec<&str> = GATEWAY_CONFIGURATION_KINDS
            .iter()
            .map(|(kind, _)| *kind)
            .collect();
        assert_eq!(registered, ALL);
    }

    #[test]
    fn theInstancePolicyKindIsDistinctFromTheBackendInstanceKind() {
        assert!(crate::configuration::wireType(INSTANCE_POLICIES).is_err());
    }
}
