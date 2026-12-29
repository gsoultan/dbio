//! `time`, `timetz` and `interval`.

use super::{Format, FromSql, IsNull, Oid, ToSql, bad, fixed, oid, wrong};
use crate::error::Result;
use dbio_core::buf::BufMut;
use std::time::Duration;

const DAY_MICROS: i64 = 86_400_000_000;

/// A `time`: microseconds since midnight, up to 24:00:00.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time(pub i64);

impl Time {
    /// From hours, minutes, seconds and microseconds; `None` past 24:00:00.
    pub fn new(h: u32, m: u32, s: u32, us: u32) -> Option<Self> {
        if m > 59 || s > 59 || us > 999_999 {
            return None;
        }
        let v = ((i64::from(h) * 60 + i64::from(m)) * 60 + i64::from(s)) * 1_000_000 + i64::from(us);
        (v <= DAY_MICROS).then_some(Time(v))
    }
}

/// A `timetz`: a time of day and its offset from UTC, in seconds east.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TimeTz {
    /// The time of day.
    pub time: Time,
    /// Seconds east of UTC, as in `+05:30`.
    pub offset: i32,
}

/// An `interval`: months, days and microseconds, kept apart as PostgreSQL
/// keeps them, since a month's and a day's length vary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Interval {
    /// Months.
    pub months: i32,
    /// Days.
    pub days: i32,
    /// Microseconds.
    pub micros: i64,
}

pub(super) fn write_time(out: &mut String, us: i64) {
    use std::fmt::Write;
    let (h, rest) = (us / 3_600_000_000, us % 3_600_000_000);
    let (m, rest) = (rest / 60_000_000, rest % 60_000_000);
    let (s, frac) = (rest / 1_000_000, rest % 1_000_000);
    let _ = write!(out, "{h:02}:{m:02}:{s:02}");
    write_frac(out, frac);
}

/// `.ffffff` with trailing zeros dropped, nothing for zero.
pub(super) fn write_frac(out: &mut String, frac: i64) {
    use std::fmt::Write;
    if frac != 0 {
        let mut f = frac.unsigned_abs();
        let mut width = 6;
        while f.is_multiple_of(10) {
            f /= 10;
            width -= 1;
        }
        let _ = write!(out, ".{f:0width$}");
    }
}

pub(super) fn write_offset(out: &mut String, east: i32) {
    use std::fmt::Write;
    let sign = if east < 0 { '-' } else { '+' };
    let a = east.unsigned_abs();
    let _ = write!(out, "{sign}{:02}", a / 3600);
    if !a.is_multiple_of(3600) {
        let _ = write!(out, ":{:02}", a % 3600 / 60);
        if !a.is_multiple_of(60) {
            let _ = write!(out, ":{:02}", a % 60);
        }
    }
}

impl std::fmt::Display for Time {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = String::new();
        write_time(&mut s, self.0);
        f.write_str(&s)
    }
}

impl std::fmt::Display for TimeTz {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = String::new();
        write_time(&mut s, self.time.0);
        write_offset(&mut s, self.offset);
        f.write_str(&s)
    }
}

impl std::fmt::Display for Interval {
    /// PostgreSQL's default `IntervalStyle`, `postgres`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = String::new();
        write_interval(&mut s, *self);
        f.write_str(&s)
    }
}

pub(super) fn write_interval(out: &mut String, v: Interval) {
    use std::fmt::Write;
    let (years, months) = (v.months / 12, v.months % 12);
    let mut any = false;
    let mut part = |out: &mut String, n: i64, one: &str, many: &str| {
        if n != 0 {
            if any {
                out.push(' ');
            }
            let _ = write!(out, "{n} {}", if n == 1 { one } else { many });
            any = true;
        }
    };
    part(out, i64::from(years), "year", "years");
    part(out, i64::from(months), "mon", "mons");
    part(out, i64::from(v.days), "day", "days");
    if v.micros != 0 || !any {
        if any {
            out.push(' ');
        }
        // A sign before the time only where it is negative, or the parts
        // before it were.
        let neg = v.micros < 0;
        if neg {
            out.push('-');
        } else if any && (v.months < 0 || v.days < 0) {
            out.push('+');
        }
        let us = v.micros.unsigned_abs();
        let _ = write!(out, "{:02}:{:02}:{:02}", us / 3_600_000_000, us / 60_000_000 % 60, us / 1_000_000 % 60);
        write_frac(out, (us % 1_000_000) as i64);
    }
}

impl ToSql for Time {
    fn type_oid(&self) -> Oid {
        oid::TIME
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::TIME {
            return Err(wrong::<Time>(ty));
        }
        if !(0..=DAY_MICROS).contains(&self.0) {
            return Err(bad::<Time>(ty, "a time outside 00:00:00 to 24:00:00"));
        }
        out.put_i64(self.0);
        Ok(IsNull::No(Format::Binary))
    }
}

impl FromSql<'_> for Time {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::TIME) => Ok(Time(i64::from_be_bytes(fixed::<8, Time>(ty, raw)?))),
            _ => Err(wrong::<Time>(ty)),
        }
    }
}

impl ToSql for TimeTz {
    fn type_oid(&self) -> Oid {
        oid::TIMETZ
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::TIMETZ {
            return Err(wrong::<TimeTz>(ty));
        }
        if !(0..=DAY_MICROS).contains(&self.time.0) || !(-57_599..=57_599).contains(&self.offset) {
            return Err(bad::<TimeTz>(ty, "a time or offset out of range"));
        }
        out.put_i64(self.time.0);
        // PostgreSQL keeps seconds west.
        out.put_i32(-self.offset);
        Ok(IsNull::No(Format::Binary))
    }
}

impl FromSql<'_> for TimeTz {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::TIMETZ) => {
                let b = fixed::<12, TimeTz>(ty, raw)?;
                let (t, z) = b.split_at(8);
                let t = i64::from_be_bytes(t.try_into().map_err(|_| wrong::<TimeTz>(ty))?);
                let z = i32::from_be_bytes(z.try_into().map_err(|_| wrong::<TimeTz>(ty))?);
                Ok(TimeTz { time: Time(t), offset: z.checked_neg().ok_or_else(|| wrong::<TimeTz>(ty))? })
            }
            _ => Err(wrong::<TimeTz>(ty)),
        }
    }
}

impl ToSql for Interval {
    fn type_oid(&self) -> Oid {
        oid::INTERVAL
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        if ty != oid::INTERVAL {
            return Err(wrong::<Interval>(ty));
        }
        out.put_i64(self.micros);
        out.put_i32(self.days);
        out.put_i32(self.months);
        Ok(IsNull::No(Format::Binary))
    }
}

pub(super) fn decode_interval(ty: Oid, raw: &[u8]) -> Result<Interval> {
    let b = fixed::<16, Interval>(ty, raw)?;
    let mut r = dbio_core::buf::Reader::new(&b);
    let w = || wrong::<Interval>(ty);
    let micros = r.i64().ok_or_else(w)?;
    let days = r.i32().ok_or_else(w)?;
    let months = r.i32().ok_or_else(w)?;
    Ok(Interval { months, days, micros })
}

impl FromSql<'_> for Interval {
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        match (format, ty) {
            (Format::Binary, oid::INTERVAL) => decode_interval(ty, raw),
            _ => Err(wrong::<Interval>(ty)),
        }
    }
}

impl ToSql for Duration {
    fn type_oid(&self) -> Oid {
        oid::INTERVAL
    }
    fn to_sql(&self, ty: Oid, out: &mut Vec<u8>) -> Result<IsNull> {
        let micros = i64::try_from(self.as_micros()).map_err(|_| bad::<Duration>(ty, "too long for an interval"))?;
        Interval { months: 0, days: 0, micros }.to_sql(ty, out)
    }
}

impl FromSql<'_> for Duration {
    /// An interval of fixed length: no months or days, which vary, and not
    /// negative. A `time` as the time since midnight.
    fn from_sql(ty: Oid, format: Format, raw: &[u8]) -> Result<Self> {
        let us = match ty {
            oid::TIME => Time::from_sql(ty, format, raw)?.0,
            _ => {
                let v = Interval::from_sql(ty, format, raw)?;
                if v.months != 0 || v.days != 0 {
                    return Err(bad::<Duration>(ty, "an interval of months or days has no fixed length"));
                }
                v.micros
            }
        };
        u64::try_from(us).map(Duration::from_micros).map_err(|_| bad::<Duration>(ty, "a negative interval"))
    }
}
