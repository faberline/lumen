//! Strict canonical `YYYY-MM-DDTHH:MM:SSZ` timestamp check (RFC 3339, UTC `Z` only).

/// Why a string is not a canonical `YYYY-MM-DDTHH:MM:SSZ` timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampError {
    /// Not exactly 20 ASCII bytes shaped `DDDD-DD-DDTDD:DD:DDZ`.
    WrongShape,
    /// Month is not 01..=12, or the year is 0000.
    MonthOutOfRange,
    /// Day is 00 or past the last day of that month.
    DayOutOfRange,
    /// Hour is not 00..=23.
    HourOutOfRange,
    /// Minute is not 00..=59.
    MinuteOutOfRange,
    /// Second is not 00..=59 (a leap second `60` is refused).
    SecondOutOfRange,
}

/// Checks that `s` is a canonical `YYYY-MM-DDTHH:MM:SSZ` timestamp.
pub fn parse_timestamp(s: &str) -> Result<(), TimestampError> {
    use crate::types::date::{parse_date, DateError};
    let b = s.as_bytes();
    let shaped = b.len() == 20
        && b.iter().enumerate().all(|(i, &c)| match i {
            4 | 7 => c == b'-',
            10 => c == b'T',
            13 | 16 => c == b':',
            19 => c == b'Z',
            _ => c.is_ascii_digit(),
        });
    if !shaped {
        return Err(TimestampError::WrongShape);
    }
    // The shape check makes all 20 bytes ASCII, so the byte slices below are on char boundaries.
    parse_date(&s[..10]).map_err(|e| match e {
        DateError::WrongShape => TimestampError::WrongShape,
        DateError::MonthOutOfRange => TimestampError::MonthOutOfRange,
        DateError::DayOutOfRange => TimestampError::DayOutOfRange,
    })?;
    let digits = |from: usize, to: usize| {
        s[from..to]
            .bytes()
            .fold(0u32, |acc, c| acc * 10 + u32::from(c - b'0'))
    };
    if digits(11, 13) > 23 {
        return Err(TimestampError::HourOutOfRange);
    }
    if digits(14, 16) > 59 {
        return Err(TimestampError::MinuteOutOfRange);
    }
    if digits(17, 19) > 59 {
        return Err(TimestampError::SecondOutOfRange);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::date::{parse_date, DateError};

    #[test]
    fn accepts_the_epoch_second() {
        assert_eq!(parse_timestamp("2026-01-01T00:00:00Z"), Ok(()));
    }

    #[test]
    fn accepts_the_last_second_of_a_leap_day() {
        assert_eq!(parse_timestamp("2024-02-29T23:59:59Z"), Ok(()));
    }

    #[test]
    fn refuses_an_offset() {
        assert_eq!(
            parse_timestamp("2026-01-01T00:00:00+08:00"),
            Err(TimestampError::WrongShape)
        );
    }

    #[test]
    fn refuses_a_missing_z() {
        assert_eq!(
            parse_timestamp("2026-01-01T00:00:00"),
            Err(TimestampError::WrongShape)
        );
    }

    #[test]
    fn refuses_a_lowercase_z() {
        assert_eq!(
            parse_timestamp("2026-01-01T00:00:00z"),
            Err(TimestampError::WrongShape)
        );
    }

    #[test]
    fn refuses_a_space_instead_of_t() {
        assert_eq!(
            parse_timestamp("2026-01-01 00:00:00Z"),
            Err(TimestampError::WrongShape)
        );
    }

    #[test]
    fn refuses_the_empty_string() {
        assert_eq!(parse_timestamp(""), Err(TimestampError::WrongShape));
    }

    #[test]
    fn refuses_a_date_alone() {
        assert_eq!(
            parse_timestamp("2026-01-01"),
            Err(TimestampError::WrongShape)
        );
    }

    #[test]
    fn refuses_an_impossible_day() {
        assert_eq!(
            parse_timestamp("2026-02-30T00:00:00Z"),
            Err(TimestampError::DayOutOfRange)
        );
    }

    #[test]
    fn refuses_month_thirteen() {
        assert_eq!(
            parse_timestamp("2026-13-01T00:00:00Z"),
            Err(TimestampError::MonthOutOfRange)
        );
    }

    #[test]
    fn refuses_hour_twenty_four() {
        assert_eq!(
            parse_timestamp("2026-01-01T24:00:00Z"),
            Err(TimestampError::HourOutOfRange)
        );
    }

    #[test]
    fn refuses_minute_sixty() {
        assert_eq!(
            parse_timestamp("2026-01-01T00:60:00Z"),
            Err(TimestampError::MinuteOutOfRange)
        );
    }

    #[test]
    fn refuses_leap_second_sixty() {
        assert_eq!(
            parse_timestamp("2026-01-01T00:00:60Z"),
            Err(TimestampError::SecondOutOfRange)
        );
    }

    /// Negative control: a date value is not a timestamp (fails without the 20-byte shape check).
    #[test]
    fn negative_control_date_value_is_refused_as_timestamp() {
        assert_eq!(
            parse_timestamp("2026-01-01"),
            Err(TimestampError::WrongShape)
        );
    }

    /// Negative control: a timestamp value is not a date.
    #[test]
    fn negative_control_timestamp_value_is_refused_as_date() {
        assert_eq!(
            parse_date("2026-01-01T00:00:00Z"),
            Err(DateError::WrongShape)
        );
    }
}
