//! Durations as people write them: `30d`, `12h`.

use std::time::Duration;

const UNITS: [(char, u64); 4] = [('d', 86_400), ('h', 3_600), ('m', 60), ('s', 1)];

/// Reads a whole number followed by a unit.
pub fn parse(text: &str) -> Result<Duration, String> {
    let invalid = || "expected a whole number and a unit (s, m, h or d), such as 30d or 12h".to_owned();
    let unit = text.chars().next_back().ok_or_else(invalid)?;
    let (_, seconds) = UNITS
        .into_iter()
        .find(|(name, _)| *name == unit)
        .ok_or_else(invalid)?;
    let digits = &text[..text.len() - unit.len_utf8()];
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    let seconds = digits
        .parse()
        .ok()
        .and_then(|number: u64| number.checked_mul(seconds));
    seconds
        .map(Duration::from_secs)
        .ok_or_else(|| "too long".to_owned())
}

/// Writes the two largest units, which is all that matters for a wait: `3d 4h`, `10m 5s`.
pub fn format(duration: Duration) -> String {
    let mut rest = duration.as_secs();
    let mut parts = Vec::new();
    for (unit, seconds) in UNITS {
        // After the first unit that is not zero comes the next one down, or nothing.
        if parts.len() == 2 {
            break;
        }
        let count = rest / seconds;
        rest %= seconds;
        if count > 0 {
            parts.push(format!("{count}{unit}"));
        } else if !parts.is_empty() {
            break;
        }
    }
    if parts.is_empty() {
        "0s".to_owned()
    } else {
        parts.join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_number_and_a_unit() {
        for (text, seconds) in [
            ("45s", 45),
            ("90m", 5_400),
            ("12h", 43_200),
            ("30d", 2_592_000),
            ("0s", 0),
        ] {
            assert_eq!(parse(text), Ok(Duration::from_secs(seconds)), "{text}");
        }
    }

    #[test]
    fn rejects_anything_ambiguous() {
        for text in [
            "",
            "d",
            "30",
            "30 d",
            "-1d",
            "+1d",
            "1.5h",
            "1M",
            "30días",
            "99999999999999999999d",
            "9999999999999999d",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn writes_the_two_largest_units() {
        for (seconds, text) in [
            (0, "0s"),
            (59, "59s"),
            (605, "10m 5s"),
            (3_600, "1h"),
            (3_605, "1h"),
            (3_725, "1h 2m"),
            (273_600, "3d 4h"),
        ] {
            assert_eq!(format(Duration::from_secs(seconds)), text);
        }
    }
}
