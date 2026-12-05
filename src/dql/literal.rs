use std::fmt;

use anyhow::{Result, ensure};
use arrow_schema::DataType;
use bigdecimal::BigDecimal;
use datafusion::sql::sqlparser::ast::Value;

pub(super) enum Literal {
    Plain(Value),
    Decimal(String, i128, i128),
    Double(String),
}

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(value) => value.fmt(f),
            Self::Decimal(number, precision, scale) => {
                write!(f, "CAST('{number}' AS DECIMAL({precision}, {scale}))")
            }
            Self::Double(number) => write!(f, "CAST('{number}' AS DOUBLE)"),
        }
    }
}

impl Literal {
    pub(super) fn bind(value: Value, mut data_type: &DataType) -> Result<Self> {
        loop {
            data_type = match data_type {
                DataType::Dictionary(_, value) => value,
                DataType::RunEndEncoded(_, value) => value.data_type(),
                _ => break,
            }
        }
        let is_text = matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        );
        let is_bool = matches!(data_type, DataType::Boolean);
        ensure!(
            !(is_text && matches!(value, Value::Number(..))
                || data_type.is_numeric() && matches!(value, Value::EscapedStringLiteral(_))),
            "cannot compare a number with text"
        );
        ensure!(
            !(is_bool ^ matches!(value, Value::Boolean(_))),
            "boolean values can only be compared with boolean columns"
        );
        let Value::Number(number, _) = &value else {
            return Ok(Self::Plain(value));
        };
        if data_type.is_floating() {
            let value = number.parse::<f64>()?;
            ensure!(value.is_finite(), "numeric literal is out of range");
            if value == 0.0 {
                let mantissa = number.split(['e', 'E']).next().expect("number literal");
                ensure!(
                    !mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9')),
                    "numeric literal is below the floating-point range"
                );
            }
            // An integer RHS would otherwise be rounded to Float16/Float32 by coercion.
            return Ok(Self::Double(number.clone()));
        }
        // Only emit an uncast integer literal when DataFusion can coerce both operands
        // losslessly without widening through Float64 (e.g. Int64 vs u64 > i64::MAX or UInt64 vs < 0).
        let fits_lossless_int = match data_type {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32 => number.parse::<i64>().is_ok(),
            DataType::UInt64 => number.parse::<u64>().is_ok(),
            _ => false,
        };
        if fits_lossless_int {
            return Ok(Self::Plain(value));
        }

        let (field_precision, field_scale) = match data_type {
            DataType::Int8 | DataType::UInt8 => (3, 0),
            DataType::Int16 | DataType::UInt16 => (5, 0),
            DataType::Int32 | DataType::UInt32 => (10, 0),
            DataType::Int64 | DataType::UInt64 => (20, 0),
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s) => (*p, *s),
            _ => {
                ensure!(
                    number.parse::<f64>()?.is_finite(),
                    "numeric literal is out of range"
                );
                return Ok(Self::Plain(value));
            }
        };
        let decimal: BigDecimal = number.parse()?;
        // Bound the scale before formatting so exponent notation cannot expand without limit.
        ensure!(
            (-76..=76).contains(&decimal.fractional_digit_count()),
            "numeric literal is outside the exact decimal range"
        );
        let decimal = decimal.normalized();
        let literal_scale = i128::from(decimal.fractional_digit_count());
        let scale = literal_scale.max(i128::from(field_scale)).max(0);
        let whole_digits = (i128::from(field_precision) - i128::from(field_scale))
            .max(i128::from(decimal.digits()) - literal_scale);
        let precision = (whole_digits + scale).max(1);
        // Use a common exact type wide enough for both operands. Otherwise DataFusion can
        // lose significant digits during coercion, including when comparing large integers.
        ensure!(precision <= 76, "comparison exceeds 76 decimal digits");
        Ok(Self::Decimal(decimal.to_plain_string(), precision, scale))
    }
}
