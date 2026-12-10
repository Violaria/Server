//! Exact nonnegative quantities. No binary float enters quota arithmetic.
use super::invalid;
use crate::Result;
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Amount(u128);
impl Amount {
    pub const ZERO: Self = Self(0);
    const SCALE: u128 = 1_000_000_000_000_000_000;
    pub fn checkedAdd(self, other: Self) -> Result<Self> {
        self.0
            .checked_add(other.0)
            .filter(|value| *value < Self::SCALE * Self::SCALE)
            .map(Self)
            .ok_or_else(|| invalid("Quantity overflow"))
    }
    pub fn checkedSub(self, other: Self) -> Result<Self> {
        self.0
            .checked_sub(other.0)
            .map(Self)
            .ok_or_else(|| invalid("Negative quantity"))
    }
    pub fn integer(self) -> Result<u64> {
        if !self.0.is_multiple_of(Self::SCALE) {
            return Err(invalid("Whole token quantity required"));
        }
        u64::try_from(self.0 / Self::SCALE).map_err(invalid)
    }
    /// Exact decimal product, rounded upward only at the declared price precision.
    pub fn mulCeil(self, rate: Self, precision: u64) -> Result<Self> {
        if precision > 18 {
            return Err(invalid("Price precision exceeds 18"));
        }
        let (whole, fraction) = (self.0 / Self::SCALE, self.0 % Self::SCALE);
        let (rateWhole, rateFraction) = (rate.0 / Self::SCALE, rate.0 % Self::SCALE);
        let frac = fraction * rateFraction;
        let value = whole
            .checked_mul(rateWhole)
            .and_then(|value| value.checked_mul(Self::SCALE))
            .and_then(|value| value.checked_add(whole * rateFraction))
            .and_then(|value| value.checked_add(rateWhole * fraction))
            .and_then(|value| value.checked_add(frac / Self::SCALE))
            .ok_or_else(|| invalid("Price product overflow"))?;
        let step = 10u128.pow(18 - precision as u32);
        let round = !value.is_multiple_of(step) || !frac.is_multiple_of(Self::SCALE);
        let rounded = (value / step)
            .checked_add(u128::from(round))
            .and_then(|value| value.checked_mul(step))
            .filter(|value| *value < Self::SCALE * Self::SCALE)
            .ok_or_else(|| invalid("Price product overflow"))?;
        Ok(Self(rounded))
    }
}
impl From<u64> for Amount {
    fn from(value: u64) -> Self {
        Self(u128::from(value) * Self::SCALE)
    }
}
impl FromStr for Amount {
    type Err = crate::Fault;
    fn from_str(value: &str) -> Result<Self> {
        // A decimal without a point has an empty fraction.
        let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
        if whole.is_empty()
            || whole.len() > 18
            || fraction.len() > 18
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
            || (whole.len() > 1 && whole.starts_with('0'))
            || (value.contains('.') && fraction.is_empty())
        {
            return Err(invalid("Invalid exact quantity"));
        }
        let integer: u128 = whole.parse().map_err(invalid)?;
        let fraction = if fraction.is_empty() {
            0
        } else {
            fraction.parse::<u128>().map_err(invalid)? * 10u128.pow(18 - fraction.len() as u32)
        };
        Ok(Self(integer * Self::SCALE + fraction))
    }
}
impl fmt::Display for Amount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let whole = self.0 / Self::SCALE;
        let fraction = self.0 % Self::SCALE;
        if fraction == 0 {
            write!(formatter, "{whole}")
        } else {
            write!(
                formatter,
                "{whole}.{}",
                format!("{fraction:018}").trim_end_matches('0')
            )
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn productsRoundOnceAtDeclaredPrecisionWithoutBinaryFloat() {
        for (amount, rate, precision, expected) in [
            ("0.1", "0.2", 18, "0.02"),
            (
                "0.000000000000000001",
                "0.000000000000000001",
                18,
                "0.000000000000000001",
            ),
            ("100000000000000000", "0.000000000000000001", 18, "0.1"),
            ("999999999999999999.9", "0.01", 2, "10000000000000000"),
            ("12.3", "0.00001", 4, "0.0002"),
            ("0", "999999999999999999", 0, "0"),
            ("1", "0.1", 0, "1"),
        ] {
            assert_eq!(
                amount
                    .parse::<Amount>()
                    .unwrap()
                    .mulCeil(rate.parse().unwrap(), precision)
                    .unwrap()
                    .to_string(),
                expected
            );
        }
        assert!(
            "999999999999999999"
                .parse::<Amount>()
                .unwrap()
                .mulCeil("2".parse().unwrap(), 18)
                .is_err()
        );
        assert!(Amount::ZERO.mulCeil(Amount::ZERO, 19).is_err());
    }
    #[test]
    fn exactFractionalQuantitiesNeverRoundThroughFloat() {
        let amount: Amount = "999999999999999999.000000000000000001".parse().unwrap();
        let addend: Amount = "0.000000000000000001".parse().unwrap();
        assert_eq!(
            amount.checkedAdd(addend).unwrap().to_string(),
            "999999999999999999.000000000000000002"
        );
        assert_eq!(
            "0.1"
                .parse::<Amount>()
                .unwrap()
                .checkedAdd("0.2".parse().unwrap())
                .unwrap()
                .to_string(),
            "0.3"
        );
        assert!(addend.integer().is_err());
        assert!(addend.checkedSub(amount).is_err());
        for bad in [
            "-1",
            "1e3",
            "NaN",
            "01",
            "1.",
            ".5",
            "1.0000000000000000001",
            "1000000000000000000",
        ] {
            assert!(bad.parse::<Amount>().is_err(), "{bad}");
        }
    }
}
