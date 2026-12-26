/// Raw JSON number boundary for values that feed contract evaluation.
///
/// Integers must fit in `[-2^63, 2^64-1]`; decimals and exponents must be
/// finite `f64`. Raw tokens are checked before parsing to `Value` so an
/// oversized integer cannot round to `f64` first. Strings (including
/// numeric-looking keys and string values) are skipped via string-aware
/// scanning.
const JSON_NUMBER_RANGE_MSG: &str = "numbers must be integers in [-2^63, 2^64-1] or finite floats";

/// Deserializes JSON after the number-token guard accepted every number in it.
///
/// Out-of-range integers and non-finite floats fail before conversion to the
/// target type, so a typed reader cannot round a token the product refuses.
pub fn parse_json_guarded<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    let raw: &serde_json::value::RawValue = serde_json::from_slice(bytes)?;
    validate_json_number_tokens(raw.get()).map_err(serde::de::Error::custom)?;
    serde_json::from_str(raw.get())
}

/// Validates the number tokens in already-validated raw JSON before conversion to `Value`.
///
/// Callers must first ensure the text is syntactically valid JSON (for example, by
/// deserializing it as `RawValue`). Strings are skipped so numeric-looking text is preserved.
pub fn validate_json_number_tokens(raw: &str) -> Result<(), String> {
    let bytes = raw.as_bytes();
    let mut index = 0;
    let mut in_string = false;
    let mut escaped = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        if byte == b'"' {
            in_string = true;
            index += 1;
            continue;
        }
        if byte == b'-' || byte.is_ascii_digit() {
            let start = index;
            index += 1;
            while index < bytes.len()
                && matches!(bytes[index], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
            {
                index += 1;
            }
            validate_number_lexeme(&raw[start..index])?;
            continue;
        }
        index += 1;
    }
    Ok(())
}

fn validate_number_lexeme(lexeme: &str) -> Result<(), String> {
    // `RawValue` has already validated JSON syntax, so this token is a valid
    // JSON number; only its exact integer range or finite-float conversion is
    // left to check.
    let supported = if lexeme.contains(['.', 'e', 'E']) {
        lexeme.parse::<f64>().is_ok_and(f64::is_finite)
    } else {
        lexeme.parse::<i64>().is_ok() || lexeme.parse::<u64>().is_ok()
    };
    if supported {
        Ok(())
    } else {
        Err(JSON_NUMBER_RANGE_MSG.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn json_number_tokens_preserve_supported_values_and_reject_rounding() {
        let raw = br#"{"values":[-9223372036854775808,18446744073709551615,18446744073709551616.0,1.8446744073709552e19,-0.0],"18446744073709551616":"\\\"18446744073709551617"}"#;
        let value: Value = parse_json_guarded(raw).unwrap();
        assert_eq!(value, serde_json::from_slice::<Value>(raw).unwrap());
        assert_eq!(value["values"][0].as_i64(), Some(i64::MIN));
        assert_eq!(value["values"][1].as_u64(), Some(u64::MAX));
        for token in [
            "18446744073709551616",
            "18446744073709551617",
            "-9223372036854775809",
            "1e400",
        ] {
            for raw in [token.to_owned(), format!(r#"{{"nested":[{token}]}}"#)] {
                assert!(
                    parse_json_guarded::<Value>(raw.as_bytes())
                        .unwrap_err()
                        .to_string()
                        .contains("[-2^63, 2^64-1]")
                );
            }
        }
        for invalid in [
            b"[18446744073709551616,]".as_slice(),
            b"null null",
            b"01",
            b"\xff",
        ] {
            assert!(
                parse_json_guarded::<Value>(invalid)
                    .unwrap_err()
                    .is_syntax()
            );
        }
    }
}
