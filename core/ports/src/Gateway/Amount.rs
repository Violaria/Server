//! Exact nonnegative quantities. No binary float enters quota arithmetic.
use super::Invalid;
use crate::Result;
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Amount(u128);
impl Amount {
    pub const Zero: Self = Self(0);
    const Scale: u128 = 1_000_000_000_000_000_000;
    pub fn CheckedAdd(self, Other: Self) -> Result<Self> {
        self.0
            .checked_add(Other.0)
            .filter(|Value| *Value < Self::Scale * Self::Scale)
            .map(Self)
            .ok_or_else(|| Invalid("Quantity overflow"))
    }
    pub fn CheckedSub(self, Other: Self) -> Result<Self> {
        self.0
            .checked_sub(Other.0)
            .map(Self)
            .ok_or_else(|| Invalid("Negative quantity"))
    }
    pub fn Integer(self) -> Result<u64> {
        if !self.0.is_multiple_of(Self::Scale) {
            return Err(Invalid("Whole token quantity required"));
        }
        u64::try_from(self.0 / Self::Scale).map_err(Invalid)
    }
    /// Exact decimal product, rounded upward only at the declared price precision.
    pub fn MulCeil(self, Rate: Self, Precision: u64) -> Result<Self> {
        if Precision > 18 {
            return Err(Invalid("Price precision exceeds 18"));
        }
        let (Whole, Fraction) = (self.0 / Self::Scale, self.0 % Self::Scale);
        let (RateWhole, RateFraction) = (Rate.0 / Self::Scale, Rate.0 % Self::Scale);
        let Frac = Fraction * RateFraction;
        let Value = Whole
            .checked_mul(RateWhole)
            .and_then(|Value| Value.checked_mul(Self::Scale))
            .and_then(|Value| Value.checked_add(Whole * RateFraction))
            .and_then(|Value| Value.checked_add(RateWhole * Fraction))
            .and_then(|Value| Value.checked_add(Frac / Self::Scale))
            .ok_or_else(|| Invalid("Price product overflow"))?;
        let Step = 10u128.pow(18 - Precision as u32);
        let Round = !Value.is_multiple_of(Step) || !Frac.is_multiple_of(Self::Scale);
        let Rounded = (Value / Step)
            .checked_add(u128::from(Round))
            .and_then(|Value| Value.checked_mul(Step))
            .filter(|Value| *Value < Self::Scale * Self::Scale)
            .ok_or_else(|| Invalid("Price product overflow"))?;
        Ok(Self(Rounded))
    }
}
impl From<u64> for Amount {
    fn from(Value: u64) -> Self {
        Self(u128::from(Value) * Self::Scale)
    }
}
impl FromStr for Amount {
    type Err = crate::Fault;
    fn from_str(Value: &str) -> Result<Self> {
        // A decimal without a point has an empty fraction.
        let (Whole, Fraction) = Value.split_once('.').unwrap_or((Value, ""));
        if Whole.is_empty()
            || Whole.len() > 18
            || Fraction.len() > 18
            || !Whole.bytes().all(|Byte| Byte.is_ascii_digit())
            || !Fraction.bytes().all(|Byte| Byte.is_ascii_digit())
            || (Whole.len() > 1 && Whole.starts_with('0'))
            || (Value.contains('.') && Fraction.is_empty())
        {
            return Err(Invalid("Invalid exact quantity"));
        }
        let Integer: u128 = Whole.parse().map_err(Invalid)?;
        let Fraction = if Fraction.is_empty() {
            0
        } else {
            Fraction.parse::<u128>().map_err(Invalid)? * 10u128.pow(18 - Fraction.len() as u32)
        };
        Ok(Self(Integer * Self::Scale + Fraction))
    }
}
impl fmt::Display for Amount {
    fn fmt(&self, Formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Whole = self.0 / Self::Scale;
        let Fraction = self.0 % Self::Scale;
        if Fraction == 0 {
            write!(Formatter, "{Whole}")
        } else {
            write!(
                Formatter,
                "{Whole}.{}",
                format!("{Fraction:018}").trim_end_matches('0')
            )
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn ProductsRoundOnceAtDeclaredPrecisionWithoutBinaryFloat() {
        for (Quantity, Rate, Precision, Expected) in [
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
                Quantity
                    .parse::<Amount>()
                    .unwrap()
                    .MulCeil(Rate.parse().unwrap(), Precision)
                    .unwrap()
                    .to_string(),
                Expected
            );
        }
        assert!(
            "999999999999999999"
                .parse::<Amount>()
                .unwrap()
                .MulCeil("2".parse().unwrap(), 18)
                .is_err()
        );
        assert!(Amount::Zero.MulCeil(Amount::Zero, 19).is_err());
    }
    #[test]
    fn ExactFractionalQuantitiesNeverRoundThroughFloat() {
        let Quantity: Amount = "999999999999999999.000000000000000001".parse().unwrap();
        let Addend: Amount = "0.000000000000000001".parse().unwrap();
        assert_eq!(
            Quantity.CheckedAdd(Addend).unwrap().to_string(),
            "999999999999999999.000000000000000002"
        );
        assert_eq!(
            "0.1"
                .parse::<Amount>()
                .unwrap()
                .CheckedAdd("0.2".parse().unwrap())
                .unwrap()
                .to_string(),
            "0.3"
        );
        assert!(Addend.Integer().is_err());
        assert!(Addend.CheckedSub(Quantity).is_err());
        for Bad in [
            "-1",
            "1e3",
            "NaN",
            "01",
            "1.",
            ".5",
            "1.0000000000000000001",
            "1000000000000000000",
        ] {
            assert!(Bad.parse::<Amount>().is_err(), "{Bad}");
        }
    }
}
