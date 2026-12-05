//! Sizes, rates and durations for people: decimal (SI) units throughout.

/// `1.23 GB`, `512 B`.
pub fn bytes(n: u64) -> String {
    const UNITS: [&str; 6] = ["kB", "MB", "GB", "TB", "PB", "EB"];
    if n < 1000 {
        return format!("{n} B");
    }
    let mut v = n as f64;
    let mut unit = "B";
    for u in UNITS {
        if v < 1000.0 {
            break;
        }
        v /= 1000.0;
        unit = u;
    }
    let digits = if v >= 100.0 {
        0
    } else if v >= 10.0 {
        1
    } else {
        2
    };
    format!("{v:.digits$} {unit}")
}

/// `12.3 MB/s`.
pub fn rate(bytes_per_sec: u64) -> String {
    format!("{}/s", bytes(bytes_per_sec))
}

/// `0.4s` and `9.5s` below ten seconds, then as [`duration`].
pub fn seconds(secs: f64) -> String {
    if secs < 10.0 {
        format!("{secs:.1}s")
    } else {
        duration(secs as u64)
    }
}

/// `45s`, `3m05s`, `2h07m`.
pub fn duration(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m{:02}s", secs / 60, secs % 60),
        _ => format!("{}h{:02}m", secs / 3600, secs % 3600 / 60),
    }
}

/// A rate in bytes a second from `2M`, `500k`, `1.5GB`, `2MBps` (bytes,
/// decimal) or `20mbit`, `20Mb`, `800kbps` (bits). As in network speeds, a
/// capital `B` is bytes and a small `b` bits; a bare number is bytes.
pub fn parse_rate(s: &str) -> Result<u64, String> {
    let t = s.trim();
    let t = t.strip_suffix("/s").unwrap_or(t);
    let lower = t.to_ascii_lowercase();
    let (num, bits) = if lower.ends_with("bit") || lower.ends_with("bits") {
        (&t[..lower.rfind("bit").unwrap_or(0)], true)
    } else if let Some(n) = t.strip_suffix("Bps").or_else(|| t.strip_suffix('B')) {
        (n, false)
    } else if let Some(n) = t.strip_suffix("bps").or_else(|| t.strip_suffix('b')) {
        (n, true)
    } else {
        (t, false)
    };
    let num = num.to_ascii_lowercase();
    let num = num.as_str();
    let split = num
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(num.len());
    let (digits, unit) = num.split_at(split);
    let scale = match unit {
        "" => 1.0,
        "k" => 1e3,
        "m" => 1e6,
        "g" => 1e9,
        _ => return Err(format!("{s:?}: not a rate (try 2M, 500k or 20mbit)")),
    };
    let n: f64 = digits
        .parse()
        .map_err(|_| format!("{s:?}: not a rate (try 2M, 500k or 20mbit)"))?;
    let bytes = n * scale / if bits { 8.0 } else { 1.0 };
    if bytes < 1.0 {
        return Err(format!("{s:?}: too slow to be useful"));
    }
    Ok(bytes as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rates() {
        assert_eq!(parse_rate("2M"), Ok(2_000_000));
        assert_eq!(parse_rate("500k"), Ok(500_000));
        assert_eq!(parse_rate("1.5GB"), Ok(1_500_000_000));
        assert_eq!(parse_rate("20mbit"), Ok(2_500_000));
        assert_eq!(parse_rate("800Kbps"), Ok(100_000));
        assert_eq!(parse_rate("1000"), Ok(1000));
        assert_eq!(parse_rate("2MB/s"), Ok(2_000_000));
        assert_eq!(parse_rate("2MBps"), Ok(2_000_000));
        assert_eq!(parse_rate("10Mb"), Ok(1_250_000));
        assert_eq!(parse_rate("10mbps"), Ok(1_250_000));
        assert_eq!(parse_rate("10Mbit/s"), Ok(1_250_000));
        assert_eq!(parse_rate("100kbits"), Ok(12_500));
        assert!(parse_rate("fast").is_err());
        assert!(parse_rate("2x").is_err());
    }

    #[test]
    fn formats() {
        assert_eq!(bytes(0), "0 B");
        assert_eq!(bytes(999), "999 B");
        assert_eq!(bytes(1000), "1.00 kB");
        assert_eq!(bytes(12_345_678), "12.3 MB");
        assert_eq!(bytes(999_999_999), "1000 MB");
        assert_eq!(bytes(2_100_000_000), "2.10 GB");
        assert_eq!(rate(85_300_000), "85.3 MB/s");
        assert_eq!(duration(5), "5s");
        assert_eq!(seconds(0.44), "0.4s");
        assert_eq!(seconds(75.2), "1m15s");
        assert_eq!(duration(185), "3m05s");
        assert_eq!(duration(7620), "2h07m");
    }
}
