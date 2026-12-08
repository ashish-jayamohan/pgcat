//! Conversion between the text and binary wire formats of a few Postgres types.
//!
//! Only the types pgcat itself produces or has to look at are supported;
//! anything else is an error, never a guess.

use crate::errors::Error;

pub const BOOL_OID: i32 = 16;
pub const BYTEA_OID: i32 = 17;
pub const NAME_OID: i32 = 19;
pub const INT8_OID: i32 = 20;
pub const INT2_OID: i32 = 21;
pub const INT4_OID: i32 = 23;
pub const TEXT_OID: i32 = 25;
pub const OID_OID: i32 = 26;
pub const JSON_OID: i32 = 114;
pub const FLOAT4_OID: i32 = 700;
pub const FLOAT8_OID: i32 = 701;
pub const UNKNOWN_OID: i32 = 705;
pub const BPCHAR_OID: i32 = 1042;
pub const VARCHAR_OID: i32 = 1043;
pub const DATE_OID: i32 = 1082;
pub const TIMESTAMP_OID: i32 = 1114;
pub const TIMESTAMPTZ_OID: i32 = 1184;
pub const NUMERIC_OID: i32 = 1700;
pub const UUID_OID: i32 = 2950;
pub const JSONB_OID: i32 = 3802;

/// Version byte of the jsonb binary format.
const JSONB_VERSION: u8 = 1;

fn unsupported(type_oid: i32) -> Error {
    Error::PluginError(format!(
        "binary format of type {} is not supported by pgcat",
        type_oid
    ))
}

fn invalid(type_oid: i32) -> Error {
    Error::PluginError(format!("invalid value for type {}", type_oid))
}

/// The binary form of a value given in text form.
pub fn text_to_binary(type_oid: i32, text: &[u8]) -> Result<Vec<u8>, Error> {
    let as_str = || std::str::from_utf8(text).map_err(|_| invalid(type_oid));

    Ok(match type_oid {
        TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | UNKNOWN_OID | JSON_OID => text.to_vec(),

        JSONB_OID => {
            let mut binary = Vec::with_capacity(text.len() + 1);
            binary.push(JSONB_VERSION);
            binary.extend_from_slice(text);
            binary
        }

        BOOL_OID => match as_str()? {
            "t" | "true" | "on" | "yes" | "1" => vec![1],
            "f" | "false" | "off" | "no" | "0" => vec![0],
            _ => return Err(invalid(type_oid)),
        },

        INT2_OID => as_str()?
            .trim()
            .parse::<i16>()
            .map_err(|_| invalid(type_oid))?
            .to_be_bytes()
            .to_vec(),

        INT4_OID => as_str()?
            .trim()
            .parse::<i32>()
            .map_err(|_| invalid(type_oid))?
            .to_be_bytes()
            .to_vec(),

        INT8_OID => as_str()?
            .trim()
            .parse::<i64>()
            .map_err(|_| invalid(type_oid))?
            .to_be_bytes()
            .to_vec(),

        OID_OID => as_str()?
            .trim()
            .parse::<u32>()
            .map_err(|_| invalid(type_oid))?
            .to_be_bytes()
            .to_vec(),

        FLOAT4_OID => as_str()?
            .trim()
            .parse::<f32>()
            .map_err(|_| invalid(type_oid))?
            .to_be_bytes()
            .to_vec(),

        FLOAT8_OID => as_str()?
            .trim()
            .parse::<f64>()
            .map_err(|_| invalid(type_oid))?
            .to_be_bytes()
            .to_vec(),

        NUMERIC_OID => numeric_binary(as_str()?).ok_or_else(|| invalid(type_oid))?,

        BYTEA_OID => {
            let hex = as_str()?
                .strip_prefix("\\x")
                .ok_or_else(|| invalid(type_oid))?;
            decode_hex(hex).ok_or_else(|| invalid(type_oid))?
        }

        UUID_OID => {
            // Postgres also accepts braces, upper case and hyphens between any
            // groups of four digits.
            let text = as_str()?.trim();
            let text = match (text.strip_prefix('{'), text.ends_with('}')) {
                (Some(inner), true) => &inner[..inner.len() - 1],
                (None, false) => text,
                _ => return Err(invalid(type_oid)),
            };
            let hex: String = text.chars().filter(|c| *c != '-').collect();
            let bytes = decode_hex(&hex).ok_or_else(|| invalid(type_oid))?;
            if bytes.len() != 16 {
                return Err(invalid(type_oid));
            }
            bytes
        }

        _ => return Err(unsupported(type_oid)),
    })
}

/// The text form of a value given in binary form.
pub fn binary_to_text(type_oid: i32, binary: &[u8]) -> Result<Vec<u8>, Error> {
    let fixed = |len: usize| {
        if binary.len() == len {
            Ok(binary)
        } else {
            Err(invalid(type_oid))
        }
    };

    Ok(match type_oid {
        TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | UNKNOWN_OID | JSON_OID => binary.to_vec(),

        JSONB_OID => match binary.split_first() {
            Some((&JSONB_VERSION, text)) => text.to_vec(),
            _ => return Err(invalid(type_oid)),
        },

        BOOL_OID => match fixed(1)?[0] {
            0 => b"f".to_vec(),
            _ => b"t".to_vec(),
        },

        INT2_OID => i16::from_be_bytes(fixed(2)?.try_into().unwrap())
            .to_string()
            .into_bytes(),

        INT4_OID => i32::from_be_bytes(fixed(4)?.try_into().unwrap())
            .to_string()
            .into_bytes(),

        INT8_OID => i64::from_be_bytes(fixed(8)?.try_into().unwrap())
            .to_string()
            .into_bytes(),

        OID_OID => u32::from_be_bytes(fixed(4)?.try_into().unwrap())
            .to_string()
            .into_bytes(),

        FLOAT4_OID => float_text(f32::from_be_bytes(fixed(4)?.try_into().unwrap())).into_bytes(),

        FLOAT8_OID => float_text(f64::from_be_bytes(fixed(8)?.try_into().unwrap())).into_bytes(),

        NUMERIC_OID => numeric_text(binary)
            .ok_or_else(|| invalid(type_oid))?
            .into_bytes(),

        BYTEA_OID => format!("\\x{}", encode_hex(binary)).into_bytes(),

        UUID_OID => {
            let hex = encode_hex(fixed(16)?);
            format!(
                "{}-{}-{}-{}-{}",
                &hex[0..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..32]
            )
            .into_bytes()
        }

        _ => return Err(unsupported(type_oid)),
    })
}

/// The text of a float as Postgres writes it: its shortest digits, with an
/// exponent below 1e-4, and from 1e15 on (1e6 for a real): `1e+20`.
pub fn float_text<Float: ToString + std::fmt::LowerExp>(float: Float) -> String {
    let most = if size_of::<Float>() == 4 { 6 } else { 15 };
    let exponential = format!("{float:e}");
    match exponential.split_once('e') {
        Some((digits, exponent)) => match exponent.parse::<i32>() {
            Ok(exponent) if !(-4..most).contains(&exponent) => {
                let sign = if exponent < 0 { '-' } else { '+' };
                format!("{digits}e{sign}{:02}", exponent.abs())
            }
            _ => float.to_string(),
        },
        // NaN, or an infinity.
        None => float.to_string().replace("inf", "Infinity"),
    }
}

/// The signs of a numeric in binary form. A positive one's is 0.
const NUMERIC_NEGATIVE: u16 = 0x4000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_INFINITY: u16 = 0xD000;
const NUMERIC_NEGATIVE_INFINITY: u16 = 0xF000;

/// The text of a numeric in binary form: 16-bit words, which are a count of
/// digits, the weight of the first digit, a sign, a count of decimals, and
/// the digits. A digit is four decimal digits, and counts 10000 to the power
/// of its weight: one less than the weight of the digit before it.
fn numeric_text(binary: &[u8]) -> Option<String> {
    let words: Vec<u16> = binary
        .chunks(2)
        .map(|word| Some(u16::from_be_bytes(word.try_into().ok()?)))
        .collect::<Option<_>>()?;
    let [count, weight, sign, decimals, digits @ ..] = &words[..] else {
        return None;
    };
    if digits.len() != usize::from(*count) || digits.iter().any(|digit| *digit >= 10000) {
        return None;
    }
    let (weight, decimals) = (i32::from(*weight as i16), usize::from(*decimals));

    let sign = match *sign {
        0 => "",
        NUMERIC_NEGATIVE => "-",
        NUMERIC_NAN => return Some("NaN".into()),
        NUMERIC_INFINITY => return Some("Infinity".into()),
        NUMERIC_NEGATIVE_INFINITY => return Some("-Infinity".into()),
        _ => return None,
    };
    // The digit of a weight, in decimal: zeros if the numeric has none.
    let digit = |of: i32| {
        let at = usize::try_from(weight - of).ok();
        format!("{:04}", at.and_then(|at| digits.get(at)).unwrap_or(&0))
    };
    let whole: String = (0..=weight.max(0)).rev().map(digit).collect();
    let fraction: String = (1..=decimals.div_ceil(4) as i32)
        .map(|below| digit(-below))
        .collect();

    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    Some(match decimals {
        0 => format!("{sign}{whole}"),
        _ => format!("{sign}{whole}.{}", &fraction[..decimals]),
    })
}

/// The binary form of a numeric in text, as Postgres writes it: `-12.50`,
/// without an exponent.
fn numeric_binary(text: &str) -> Option<Vec<u8>> {
    let words = |sign: u16, weight: i16, decimals: i16, digits: &[u16]| {
        let header = [digits.len() as u16, weight as u16, sign, decimals as u16];
        let words = header.iter().chain(digits);
        words.flat_map(|word| word.to_be_bytes()).collect()
    };
    let (sign, text) = match text {
        "NaN" => return Some(words(NUMERIC_NAN, 0, 0, &[])),
        "Infinity" => return Some(words(NUMERIC_INFINITY, 0, 0, &[])),
        "-Infinity" => return Some(words(NUMERIC_NEGATIVE_INFINITY, 0, 0, &[])),
        _ => match text.strip_prefix('-') {
            Some(text) => (NUMERIC_NEGATIVE, text),
            None => (0, text),
        },
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mut decimal_digits = whole.bytes().chain(fraction.bytes());
    if whole.len() + fraction.len() == 0 || !decimal_digits.all(|digit| digit.is_ascii_digit()) {
        return None;
    }

    // Four decimal digits to a digit, and the point between two digits.
    let zeros = |digits: &str| "0".repeat(digits.len().next_multiple_of(4) - digits.len());
    let decimal_digits = format!("{}{whole}{fraction}{}", zeros(whole), zeros(fraction));
    let mut digits: Vec<u16> = decimal_digits
        .as_bytes()
        .chunks(4)
        .map(|digit| std::str::from_utf8(digit).ok()?.parse().ok())
        .collect::<Option<_>>()?;

    // Postgres writes no zero digit at either end.
    let leading = digits.iter().take_while(|digit| **digit == 0).count();
    digits.drain(..leading);
    while digits.last() == Some(&0) {
        digits.pop();
    }
    let weight = i16::try_from(whole.len().div_ceil(4) as isize - 1 - leading as isize).ok()?;
    let decimals = i16::try_from(fraction.len()).ok()?;
    Some(match digits.is_empty() {
        true => words(0, 0, decimals, &[]),
        false => words(sign, weight, decimals, &digits),
    })
}

/// Convert a value between formats (0 text, 1 binary).
pub fn convert(type_oid: i32, value: &[u8], from: i16, to: i16) -> Result<Vec<u8>, Error> {
    match (from, to) {
        (0, 1) => text_to_binary(type_oid, value),
        (1, 0) => binary_to_text(type_oid, value),
        _ => Ok(value.to_vec()),
    }
}

pub fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut hex, byte| {
            let _ = write!(hex, "{:02x}", byte);
            hex
        })
}

pub fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }

    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

/// A bytea value from its text form: hex (`\\x0a1b`, whitespace between the
/// pairs allowed) or the escape format (`\\\\` and `\\ooo` octal escapes).
pub fn decode_bytea_text(text: &str) -> Option<Vec<u8>> {
    if let Some(hex) = text.strip_prefix("\\x") {
        let digits: String = hex.chars().filter(|c| !c.is_ascii_whitespace()).collect();
        return decode_hex(&digits);
    }

    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if bytes.get(i + 1) == Some(&b'\\') => {
                out.push(b'\\');
                i += 2;
            }
            b'\\' => {
                let octal = std::str::from_utf8(bytes.get(i + 1..i + 4)?).ok()?;
                if !octal.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
                    return None;
                }
                out.push(u8::from_str_radix(octal, 8).ok()?);
                i += 4;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_bytea_text() {
        assert_eq!(decode_bytea_text("\\x0a1B"), Some(vec![0x0a, 0x1b]));
        assert_eq!(decode_bytea_text("\\x0a 1b"), Some(vec![0x0a, 0x1b]));
        assert_eq!(decode_bytea_text("\\x"), Some(vec![]));
        assert_eq!(decode_bytea_text("\\x0"), None);
        assert_eq!(
            decode_bytea_text("ab\\\\c\\001"),
            Some(b"ab\\c\x01".to_vec())
        );
        assert_eq!(decode_bytea_text("a\\9"), None);
    }

    fn round_trip(type_oid: i32, text: &str, binary: &[u8]) {
        assert_eq!(text_to_binary(type_oid, text.as_bytes()).unwrap(), binary);
        assert_eq!(binary_to_text(type_oid, binary).unwrap(), text.as_bytes());
    }

    #[test]
    fn test_round_trips() {
        round_trip(TEXT_OID, "héllo", "héllo".as_bytes());
        round_trip(JSONB_OID, r#"{"a": 1}"#, b"\x01{\"a\": 1}");
        round_trip(BOOL_OID, "t", &[1]);
        round_trip(BOOL_OID, "f", &[0]);
        round_trip(INT2_OID, "-2", &[0xff, 0xfe]);
        round_trip(INT4_OID, "258", &[0, 0, 1, 2]);
        round_trip(INT8_OID, "-1", &[0xff; 8]);
        round_trip(OID_OID, "4294967295", &[0xff; 4]);
        round_trip(BYTEA_OID, "\\x00ff10", &[0, 0xff, 0x10]);
        round_trip(
            UUID_OID,
            "00000000-0000-0000-0000-0000000000ff",
            &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff],
        );
    }

    #[test]
    fn floats_round_trip() {
        round_trip(FLOAT4_OID, "0.1", &0.1_f32.to_be_bytes());
        round_trip(FLOAT8_OID, "-1.5", &(-1.5_f64).to_be_bytes());
        round_trip(FLOAT8_OID, "3", &3_f64.to_be_bytes());
        round_trip(FLOAT8_OID, "Infinity", &f64::INFINITY.to_be_bytes());
        round_trip(FLOAT8_OID, "-Infinity", &f64::NEG_INFINITY.to_be_bytes());
        round_trip(FLOAT8_OID, "NaN", &f64::NAN.to_be_bytes());

        // Postgres writes it `1e+20`.
        assert_eq!(
            binary_to_text(FLOAT8_OID, &1e20_f64.to_be_bytes()).unwrap(),
            b"1e+20"
        );
        assert_eq!(
            text_to_binary(FLOAT8_OID, b"1e+20").unwrap(),
            1e20_f64.to_be_bytes()
        );
    }

    /// A numeric in binary form.
    fn numeric(words: &[u16]) -> Vec<u8> {
        words.iter().flat_map(|word| word.to_be_bytes()).collect()
    }

    #[test]
    fn numerics_round_trip() {
        for (text, words) in [
            // Words: digits, weight, sign, decimals, then the digits.
            ("0", &[0, 0, 0, 0][..]),
            ("0.00", &[0, 0, 0, 2]),
            ("1", &[1, 0, 0, 0, 1]),
            ("-1", &[1, 0, 0x4000, 0, 1]),
            ("9999", &[1, 0, 0, 0, 9999]),
            ("10000", &[1, 1, 0, 0, 1]),
            ("100000000", &[1, 2, 0, 0, 1]),
            ("12345.678", &[3, 1, 0, 3, 1, 2345, 6780]),
            ("-12.50", &[2, 0, 0x4000, 2, 12, 5000]),
            ("1.0000", &[1, 0, 0, 4, 1]),
            ("0.5", &[1, 0xffff, 0, 1, 5000]),
            ("0.00000001", &[1, 0xfffe, 0, 8, 1]),
            ("100020003.00040005", &[5, 2, 0, 8, 1, 2, 3, 4, 5]),
            ("NaN", &[0, 0, 0xC000, 0]),
            ("Infinity", &[0, 0, 0xD000, 0]),
            ("-Infinity", &[0, 0, 0xF000, 0]),
        ] {
            round_trip(NUMERIC_OID, text, &numeric(words));
        }

        // Postgres 14 writes an infinity with decimals.
        assert_eq!(
            binary_to_text(NUMERIC_OID, &numeric(&[0, 0, 0xD000, 0x20])).unwrap(),
            b"Infinity"
        );

        // As long as a numeric gets.
        let long = format!("{}.{}", "9".repeat(131072), "9".repeat(16383));
        let binary = text_to_binary(NUMERIC_OID, long.as_bytes()).unwrap();
        assert_eq!(
            binary_to_text(NUMERIC_OID, &binary).unwrap(),
            long.as_bytes()
        );
    }

    #[test]
    fn numerics_that_are_not_are_invalid() {
        for text in ["", ".", "-", "1e5", "1.2.3", "+1", " 1", "1,5", "abc"] {
            assert!(
                text_to_binary(NUMERIC_OID, text.as_bytes()).is_err(),
                "{text}"
            );
        }
        for words in [
            &[][..],
            &[0, 0, 0],
            // Fewer digits than it says, and more.
            &[2, 0, 0, 0, 1],
            &[0, 0, 0, 0, 1],
            // A digit over 9999, and a sign that isn't one.
            &[1, 0, 0, 0, 10000],
            &[1, 0, 0x1234, 0, 1],
        ] {
            assert!(
                binary_to_text(NUMERIC_OID, &numeric(words)).is_err(),
                "{words:?}"
            );
        }
        assert!(binary_to_text(NUMERIC_OID, &[0; 9]).is_err());
    }

    #[test]
    fn test_uuid_spellings() {
        let canonical = b"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_vec();
        for spelling in [
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
            "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}",
        ] {
            let binary = text_to_binary(UUID_OID, spelling.as_bytes()).unwrap();
            assert_eq!(
                binary_to_text(UUID_OID, &binary).unwrap(),
                canonical,
                "{}",
                spelling
            );
        }
        assert!(text_to_binary(UUID_OID, b"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11").is_err());
    }

    #[test]
    fn test_invalid_values() {
        assert!(text_to_binary(INT4_OID, b"abc").is_err());
        assert!(text_to_binary(BYTEA_OID, b"00ff").is_err());
        assert!(text_to_binary(UUID_OID, b"1234").is_err());
        assert!(binary_to_text(INT4_OID, &[1, 2]).is_err());
        assert!(binary_to_text(JSONB_OID, b"{}").is_err());

        // Unknown types are never guessed.
        assert!(text_to_binary(1114, b"2026-01-01").is_err());
        assert!(binary_to_text(1114, &[0]).is_err());

        // Same format: nothing to convert, even for unknown types.
        assert_eq!(convert(1114, b"2026-01-01", 0, 0).unwrap(), b"2026-01-01");
    }

    #[test]
    fn a_float_is_written_as_postgres_writes_it() {
        // As Postgres writes them.
        for (float, text) in [
            (1e15, "1e+15"),
            (1e14, "100000000000000"),
            (123456789012345.6, "123456789012345.6"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1e20, "1e+20"),
            (1.5e-300, "1.5e-300"),
            (1.25e300, "1.25e+300"),
            (1.9073486328125e-06, "1.9073486328125e-06"),
            (-0.0, "-0"),
            (f64::NAN, "NaN"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(float_text(float), text);
        }
        for (float, text) in [
            (1e6_f32, "1e+06"),
            (123456_f32, "123456"),
            (0.0001_f32, "0.0001"),
            (1e-5_f32, "1e-05"),
            (f32::INFINITY, "Infinity"),
        ] {
            assert_eq!(float_text(float), text);
        }
    }
}
