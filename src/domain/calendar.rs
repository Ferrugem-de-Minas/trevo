//! Dates without a library: only the proleptic Gregorian calendar is needed.

/// Days since 1970 -> year, month and day, for years that every database accepts.
pub fn civil(days: i64) -> Option<(i64, i64, i64)> {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (1000..=9999).contains(&year).then_some((year, month, doy - (153 * mp + 2) / 5 + 1))
}

/// Year, month and day -> days since 1970.
pub fn days(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

/// "2026-02-28"
pub fn date_text(day: i64) -> Option<String> {
    civil(day).map(|(y, m, d)| format!("{y:04}-{m:02}-{d:02}"))
}

/// "13:14:15.123456"
pub fn time_text(micros: i64) -> String {
    let (sec, micro) = (micros / 1_000_000, micros % 1_000_000);
    format!("{:02}:{:02}:{:02}.{micro:06}", sec / 3600, sec / 60 % 60, sec % 60)
}

/// "2026-02-28 13:14:15.123456"
pub fn timestamp_text(micros: i64) -> Option<String> {
    let date = date_text(micros.div_euclid(86_400_000_000))?;
    Some(format!("{date} {}", time_text(micros.rem_euclid(86_400_000_000))))
}

/// Reads "2026-02-28", "2026-02-28 13:14:15[.123456]" or the same with T and Z, as microseconds.
pub fn parse_timestamp(text: &str) -> Option<i64> {
    let text = text.trim().trim_end_matches('Z');
    let number = |s: &str| s.bytes().all(|b| b.is_ascii_digit()).then(|| s.parse::<i64>().ok()).flatten();
    let (date, time) = text.split_once(['T', ' ']).unwrap_or((text, "00:00:00"));
    let mut parts = date.split('-');
    let (y, m, d) = (number(parts.next()?)?, number(parts.next()?)?, number(parts.next()?)?);
    if parts.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let (clock, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut parts = clock.split(':');
    let (h, min, s) = (number(parts.next()?)?, number(parts.next()?)?, number(parts.next().unwrap_or("0"))?);
    let micros = number(&format!("{:0<6}", &fraction[..fraction.len().min(6)]))?;
    let day = days(y, m, d);
    // 30 of February.
    (civil(day) == Some((y, m, d)) && h < 24 && min < 60 && s < 60)
        .then(|| ((day * 24 + h) * 60 + min) * 60_000_000 + s * 1_000_000 + micros)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_ways() {
        assert_eq!(civil(0), Some((1970, 1, 1)));
        assert_eq!(civil(-1), Some((1969, 12, 31)));
        assert_eq!(civil(11_016), Some((2000, 2, 29)));
        assert_eq!(civil(10_000_000), None);
        for day in (-300_000..300_000).step_by(37) {
            let (y, m, d) = civil(day).unwrap();
            assert_eq!(days(y, m, d), day);
        }
    }

    #[test]
    fn text() {
        assert_eq!(timestamp_text(-1).unwrap(), "1969-12-31 23:59:59.999999");
        for t in ["2026-02-28T13:14:15.123456Z", "2026-02-28 13:14:15.123456789"] {
            assert_eq!(timestamp_text(parse_timestamp(t).unwrap()).unwrap(), "2026-02-28 13:14:15.123456");
        }
        for t in ["2026-02-30", "x", "2026-13-01", "2026-01-01 25:00:00", ""] {
            assert_eq!(parse_timestamp(t), None, "{t}");
        }
    }
}
