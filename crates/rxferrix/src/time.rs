//! Lengths of time written as units: `5.minutes()`, `1.days()`, `1.5.hours()`.
//!
//! A [`TimeSpan`] goes where an app passes rxferrix a length of time (`ctx.scheduler.run_after(5.minutes(), ..)`,
//! `t.advance_time(1.days())`, `.session_ttl(30.days())`; elsewhere, `.into()` makes it a `Duration`) and does arithmetic
//! with timestamps, which stay `f64` milliseconds since the epoch:
//!
//! ```
//! use rxferrix::prelude::*;
//! # let now = 1_700_000_000_000.0_f64;   // ctx.now()
//! let cutoff = now - 1.days();             // a day ago, in ms
//! let expires_at = now + 30.seconds();
//! assert_eq!(expires_at - cutoff, 86_430_000.0);
//! const TTL: TimeSpan = TimeSpan::seconds(4);   // in a const: the constructors
//! assert_eq!(std::time::Duration::from(TTL), std::time::Duration::from_secs(4));
//! ```

use std::ops::{Add, Sub};
use std::time::Duration;

/// A length of time: `5.minutes()`, `TimeSpan::seconds(4)`. Converts to and from `std::time::Duration`; added to or
/// subtracted from an `f64` timestamp (ms since the epoch, as `ctx.now()` returns), it moves it by that many
/// milliseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimeSpan(Duration);

const fn times(n: u64, unit_secs: u64) -> TimeSpan {
    match n.checked_mul(unit_secs) {
        Some(secs) => TimeSpan(Duration::from_secs(secs)),
        None => panic!("time span too long"),
    }
}

impl TimeSpan {
    pub const ZERO: TimeSpan = TimeSpan(Duration::ZERO);

    pub const fn millis(n: u64) -> TimeSpan {
        TimeSpan(Duration::from_millis(n))
    }
    pub const fn seconds(n: u64) -> TimeSpan {
        TimeSpan(Duration::from_secs(n))
    }
    pub const fn minutes(n: u64) -> TimeSpan {
        times(n, 60)
    }
    pub const fn hours(n: u64) -> TimeSpan {
        times(n, 3_600)
    }
    pub const fn days(n: u64) -> TimeSpan {
        times(n, 86_400)
    }
    pub const fn weeks(n: u64) -> TimeSpan {
        times(n, 604_800)
    }
    pub const fn from_duration(duration: Duration) -> TimeSpan {
        TimeSpan(duration)
    }
    pub const fn duration(self) -> Duration {
        self.0
    }
    /// In milliseconds, the unit of timestamps.
    pub fn as_millis_f64(self) -> f64 {
        // Whole milliseconds exactly (`as_secs_f64() * 1000.0` makes 1001 ms 1000.9999999999999).
        self.0.as_millis() as f64 + f64::from(self.0.subsec_nanos() % 1_000_000) / 1e6
    }
}

impl From<TimeSpan> for Duration {
    fn from(span: TimeSpan) -> Duration {
        span.0
    }
}

impl From<Duration> for TimeSpan {
    fn from(duration: Duration) -> TimeSpan {
        TimeSpan(duration)
    }
}

impl Add for TimeSpan {
    type Output = TimeSpan;
    fn add(self, other: TimeSpan) -> TimeSpan {
        TimeSpan(self.0 + other.0)
    }
}

/// A timestamp (ms since the epoch) `span` later: `ctx.now() + 30.seconds()`.
impl Add<TimeSpan> for f64 {
    type Output = f64;
    fn add(self, span: TimeSpan) -> f64 {
        self + span.as_millis_f64()
    }
}

/// A timestamp (ms since the epoch) `span` earlier: `ctx.now() - 1.days()`.
impl Sub<TimeSpan> for f64 {
    type Output = f64;
    fn sub(self, span: TimeSpan) -> f64 {
        self - span.as_millis_f64()
    }
}

/// `5.minutes()`, `1.days()`, `1.5.hours()` (in the prelude). Panics on a negative number, a float that isn't finite,
/// or a span too long for a `Duration`.
pub trait TimeUnits {
    fn millis(self) -> TimeSpan;
    fn seconds(self) -> TimeSpan;
    fn minutes(self) -> TimeSpan;
    fn hours(self) -> TimeSpan;
    fn days(self) -> TimeSpan;
    fn weeks(self) -> TimeSpan;
}

macro_rules! integer_units {
    ($($t:ty),*) => {$(
        impl TimeUnits for $t {
            fn millis(self) -> TimeSpan {
                TimeSpan::millis(non_negative(self, "millis"))
            }
            fn seconds(self) -> TimeSpan {
                TimeSpan::seconds(non_negative(self, "seconds"))
            }
            fn minutes(self) -> TimeSpan {
                TimeSpan::minutes(non_negative(self, "minutes"))
            }
            fn hours(self) -> TimeSpan {
                TimeSpan::hours(non_negative(self, "hours"))
            }
            fn days(self) -> TimeSpan {
                TimeSpan::days(non_negative(self, "days"))
            }
            fn weeks(self) -> TimeSpan {
                TimeSpan::weeks(non_negative(self, "weeks"))
            }
        }
    )*};
}
integer_units!(i32, i64, u32, u64, usize);

fn non_negative<T: TryInto<u64> + Copy + std::fmt::Display>(n: T, unit: &str) -> u64 {
    n.try_into().unwrap_or_else(|_| panic!("a time span can't be negative: {n}.{unit}()"))
}

impl TimeUnits for f64 {
    fn millis(self) -> TimeSpan {
        float_span(self, 1.0, "millis")
    }
    fn seconds(self) -> TimeSpan {
        float_span(self, 1000.0, "seconds")
    }
    fn minutes(self) -> TimeSpan {
        float_span(self, 60_000.0, "minutes")
    }
    fn hours(self) -> TimeSpan {
        float_span(self, 3_600_000.0, "hours")
    }
    fn days(self) -> TimeSpan {
        float_span(self, 86_400_000.0, "days")
    }
    fn weeks(self) -> TimeSpan {
        float_span(self, 604_800_000.0, "weeks")
    }
}

fn float_span(n: f64, unit_ms: f64, unit: &str) -> TimeSpan {
    match Duration::try_from_secs_f64(n * unit_ms / 1000.0) {
        Ok(duration) => TimeSpan(duration),
        Err(_) => panic!("not a time span: {n}.{unit}() (it must be finite, not negative, and not too long)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units() {
        assert_eq!(Duration::from(5.minutes()), Duration::from_secs(300));
        assert_eq!(Duration::from(1.5.hours()), Duration::from_secs(5400));
        assert_eq!(2u32.days(), TimeSpan::hours(48));
        assert_eq!(1.weeks(), 7.days());
        assert_eq!(250.millis().as_millis_f64(), 250.0);
        assert!((0..100_000u64).all(|ms| ms.millis().as_millis_f64() == ms as f64));
        assert_eq!(TimeSpan::from(Duration::from_nanos(1_500_000)).as_millis_f64(), 1.5);
        assert_eq!(1000.0 - 1.seconds(), 0.0);
        assert_eq!(1000.0 + 1.seconds() + 1.seconds(), 3000.0);
        assert_eq!(TimeSpan::from(Duration::from_secs(1)), 1.seconds());
    }

    #[test]
    #[should_panic(expected = "a time span can't be negative: -1.days()")]
    fn negative() {
        let _ = (-1).days();
    }

    #[test]
    fn as_long_as_a_duration() {
        assert_eq!(Duration::from(TimeSpan::seconds(u64::MAX)), Duration::from_secs(u64::MAX));
        assert_eq!(Duration::from((u64::MAX / 604_800).weeks()), Duration::from_secs(u64::MAX / 604_800 * 604_800));
    }

    #[test]
    #[should_panic(expected = "time span too long")]
    fn too_long() {
        let _ = u64::MAX.weeks();
    }

    #[test]
    #[should_panic(expected = "not a time span: NaN.hours()")]
    fn not_finite() {
        let _ = f64::NAN.hours();
    }
}
