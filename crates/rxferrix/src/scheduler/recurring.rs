//! Crons written as code: `RxFerrix::new().schedule(|s| { s.mutation::<purge>().hourly(); })`.

use std::time::Duration;

use serde_json::Value;

use super::cron::{CronSpec, ScheduleKind};
use crate::{ActionFunction, MutationFunction, SchedulableFunction};

/// The app's recurring jobs, declared with [`crate::RxFerrix::schedule`] (or [`super::SchedulerOptions::schedule`]):
///
/// ```ignore
/// RxFerrix::new().schedule(|s| {
///     s.mutation::<todos::purge_completed>().hourly();
///     s.action::<reports::send_digest>().named("digest").timezone("Europe/Bucharest").daily_at("09:00");
///     s.mutation_with::<sync::pull>("eu".to_string()).every(5.minutes());
/// })
/// ```
///
/// Each entry is a cron like those of [`crate::RxFerrix::cron`]: `.hourly()` is the expression `0 0 * * * *`. Its
/// name (what `_crons` and the dashboard show, and what keeps a cron's state across restarts) is the function's path
/// (`todos:purge_completed`) unless set with [`Scheduled::named`]. A bad value (`daily_at("25:00")`) fails
/// `App::open`, as a bad expression does.
///
/// ```
/// use rxferrix::prelude::*;
///
/// #[internal_mutation]
/// pub async fn purge(_ctx: &MutationCtx) -> Result<()> { Ok(()) }
/// #[internal_mutation]
/// pub async fn tick(_ctx: &MutationCtx, label: String) -> Result<()> { Ok(()) }
///
/// let app = RxFerrix::new().schedule(|s| {
///     s.mutation::<purge>().named("purge").daily_at("03:00");
///     s.mutation_with::<tick>("eu".to_string()).every(5.minutes());
/// });
/// ```
///
/// A function that takes arguments needs `mutation_with` / `action_with`:
///
/// ```compile_fail,E0277
/// use rxferrix::prelude::*;
/// #[internal_mutation]
/// pub async fn tick(_ctx: &MutationCtx, label: String) -> Result<()> { Ok(()) }
/// let app = RxFerrix::new().schedule(|s| s.mutation::<tick>().hourly());   // error: `(): Into<tick args>`
/// ```
///
/// And an entry without a frequency is a warning (an error here), as it schedules nothing:
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use rxferrix::prelude::*;
/// #[internal_mutation]
/// pub async fn purge(_ctx: &MutationCtx) -> Result<()> { Ok(()) }
/// fn main() {
///     let app = RxFerrix::new().schedule(|s| {
///         s.mutation::<purge>().named("purge");
///     });
/// }
/// ```
#[derive(Debug, Default)]
pub struct Schedule {
    crons: Vec<CronSpec>,
}

impl Schedule {
    /// Run the mutation `F`, which takes no arguments.
    pub fn mutation<F: MutationFunction + SchedulableFunction>(&mut self) -> Scheduled<'_>
    where
        (): Into<F::Args>,
    {
        self.entry::<F>(())
    }

    /// Run the mutation `F` with `args`.
    pub fn mutation_with<F: MutationFunction + SchedulableFunction>(
        &mut self,
        args: impl Into<F::Args>,
    ) -> Scheduled<'_> {
        self.entry::<F>(args)
    }

    /// Run the action `F`, which takes no arguments.
    pub fn action<F: ActionFunction + SchedulableFunction>(&mut self) -> Scheduled<'_>
    where
        (): Into<F::Args>,
    {
        self.entry::<F>(())
    }

    /// Run the action `F` with `args`.
    pub fn action_with<F: ActionFunction + SchedulableFunction>(&mut self, args: impl Into<F::Args>) -> Scheduled<'_> {
        self.entry::<F>(args)
    }

    fn entry<F: SchedulableFunction>(&mut self, args: impl Into<F::Args>) -> Scheduled<'_> {
        let args = serde_json::to_value(args.into()).map_err(|e| e.to_string());
        Scheduled { schedule: self, name: None, path: F::path(), args, timezone: None }
    }

    pub(crate) fn into_crons(self) -> Vec<CronSpec> {
        self.crons
    }
}

/// A function to run on a schedule: name it ([`Scheduled::named`]) or give it a time zone, then say how often. The
/// frequency (`.hourly()`, `.daily_at("09:00")`, `.cron(..)`, `.every(..)`, ...) adds it to the schedule.
#[must_use = "a function is scheduled once its frequency is set: `.hourly()`, `.daily_at(\"09:00\")`, ..."]
pub struct Scheduled<'a> {
    schedule: &'a mut Schedule,
    name: Option<String>,
    path: String,
    args: Result<Value, String>,
    timezone: Option<String>,
}

impl Scheduled<'_> {
    /// The cron's name (default: the function's path, `todos:purge_completed`; a function whose path starts with `_`,
    /// reserved for rxferrix's own crons, needs one). Renaming a cron starts it over: `_crons` keys its state by name.
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Read the times of day in the IANA time zone `tz` (`"Europe/Bucharest"`) instead of UTC, daylight saving time
    /// included (see [`CronSpec::timezone`]). Not for [`Scheduled::every`].
    pub fn timezone(mut self, tz: impl Into<String>) -> Self {
        self.timezone = Some(tz.into());
        self
    }

    /// A cron expression with seconds: `sec min hour day-of-month month day-of-week` (see [`CronSpec::cron`]).
    pub fn cron(self, expr: impl Into<String>) {
        self.push(Ok(ScheduleKind::Expr(expr.into())))
    }

    /// Every `every` (`5.minutes()`): first `every` after the cron is declared (or changed), then on that schedule across
    /// restarts. Not aligned to the clock (for that, a cron: [`Scheduled::every_minutes`], [`Scheduled::hourly`], ...).
    pub fn every(self, every: impl Into<Duration>) {
        self.push(Ok(ScheduleKind::Interval(every.into())))
    }

    /// At the start of every minute.
    pub fn every_minute(self) {
        self.expr("0 * * * * *".to_string())
    }

    /// Every `n` minutes, on the clock: at minutes 0, n, 2n, ... of each hour. `n` divides the hour (1, 2, 3, 4, 5, 6,
    /// 10, 12, 15, 20 or 30), so the runs are evenly spaced; for another gap, [`Scheduled::every`].
    pub fn every_minutes(self, n: u32) {
        match n {
            1..=30 if 60 % n == 0 => self.expr(format!("0 */{n} * * * *")),
            _ => self.invalid(format!(
                "every_minutes({n}): use a number of minutes that divides the hour (1, 2, 3, 4, 5, 6, 10, 12, 15, 20 or 30), or every({n}.minutes())"
            )),
        }
    }

    /// At the start of every hour.
    pub fn hourly(self) {
        self.expr("0 0 * * * *".to_string())
    }

    /// Every hour at `minute` past (0 to 59).
    pub fn hourly_at(self, minute: u32) {
        match minute {
            0..=59 => self.expr(format!("0 {minute} * * * *")),
            _ => self.invalid(format!("hourly_at({minute}): the minute is 0 to 59")),
        }
    }

    /// Every day at midnight.
    pub fn daily(self) {
        self.expr("0 0 0 * * *".to_string())
    }

    /// Every day at `time`, `"HH:MM"` (24-hour clock).
    pub fn daily_at(self, time: &str) {
        match time_of_day(time) {
            Ok((hour, minute)) => self.expr(format!("0 {minute} {hour} * * *")),
            Err(why) => self.invalid(format!("daily_at({time:?}): {why}")),
        }
    }

    /// Monday to Friday at `time`, `"HH:MM"`.
    pub fn weekdays_at(self, time: &str) {
        match time_of_day(time) {
            Ok((hour, minute)) => self.expr(format!("0 {minute} {hour} * * Mon-Fri")),
            Err(why) => self.invalid(format!("weekdays_at({time:?}): {why}")),
        }
    }

    /// Every week on `day` (`"Mon"`, `"monday"`, ... `"Sun"`) at `time`, `"HH:MM"`.
    pub fn weekly_on(self, day: &str, time: &str) {
        match (weekday(day), time_of_day(time)) {
            (Some(day), Ok((hour, minute))) => self.expr(format!("0 {minute} {hour} * * {day}")),
            (None, _) => self.invalid(format!("weekly_on({day:?}, ..): not a day of the week (Mon to Sun)")),
            (_, Err(why)) => self.invalid(format!("weekly_on(.., {time:?}): {why}")),
        }
    }

    /// Every month on `day` (1 to 31; months without that day are skipped) at `time`, `"HH:MM"`.
    pub fn monthly_on(self, day: u32, time: &str) {
        match (day, time_of_day(time)) {
            (1..=31, Ok((hour, minute))) => self.expr(format!("0 {minute} {hour} {day} * *")),
            (1..=31, Err(why)) => self.invalid(format!("monthly_on(.., {time:?}): {why}")),
            _ => self.invalid(format!("monthly_on({day}, ..): the day of the month is 1 to 31")),
        }
    }

    fn expr(self, expr: String) {
        self.push(Ok(ScheduleKind::Expr(expr)))
    }

    fn invalid(self, why: String) {
        self.push(Err(why))
    }

    fn push(self, kind: Result<ScheduleKind, String>) {
        // A leading `_` is reserved for rxferrix's own crons, so a function whose path starts with one (a crate-root
        // `_cleanup`) needs a name. Dropping the `_` could give two functions (`cleanup`, `_cleanup`) the same one.
        let kind = match &self.name {
            None if self.path.starts_with('_') => {
                Err("names starting with `_` are reserved for rxferrix's own crons: name this one with `.named(..)`"
                    .to_string())
            }
            _ => kind,
        };
        let name = self.name.unwrap_or_else(|| self.path.clone());
        let spec = CronSpec::scheduled(name, kind, self.path, self.args, self.timezone);
        self.schedule.crons.push(spec);
    }
}

/// `"HH:MM"` (or `"H:MM"`) as (hour, minute).
fn time_of_day(time: &str) -> Result<(u32, u32), &'static str> {
    let bad = "expected a time of day as \"HH:MM\" (24-hour clock)";
    let (hour, minute) = time.trim().split_once(':').ok_or(bad)?;
    let digits = |s: &str, len: std::ops::RangeInclusive<usize>| {
        if len.contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit()) {
            s.parse::<u32>().map_err(|_| bad)
        } else {
            Err(bad)
        }
    };
    let (hour, minute) = (digits(hour, 1..=2)?, digits(minute, 2..=2)?);
    if hour > 23 || minute > 59 {
        return Err(bad);
    }
    Ok((hour, minute))
}

/// A day of the week as the cron expression writes it (`Mon`), from `"Mon"` or `"monday"` in any case.
fn weekday(day: &str) -> Option<&'static str> {
    const DAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    const NAMES: [&str; 7] = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"];
    let day = day.trim().to_ascii_lowercase();
    (0..7).find(|&i| day == DAYS[i].to_ascii_lowercase() || day == NAMES[i]).map(|i| DAYS[i])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_of_day() {
        assert_eq!(time_of_day("09:30"), Ok((9, 30)));
        assert_eq!(time_of_day("9:05"), Ok((9, 5)));
        assert_eq!(time_of_day("23:59"), Ok((23, 59)));
        assert_eq!(time_of_day(" 0:00 "), Ok((0, 0)));
        for bad in [
            "24:00", "12:60", "noon", "12", "12:3:4", "-1:00", "012:00", "09:5", "9:+5", "+9:05", "09:050", ":05",
            "9: 05",
        ] {
            assert!(time_of_day(bad).is_err(), "{bad}");
        }
        assert_eq!(weekday("monday"), Some("Mon"));
    }

    #[test]
    fn a_path_starting_with_an_underscore_needs_a_name() {
        let mut schedule = Schedule::default();
        let entry = |schedule: &mut Schedule, path: &str, name: Option<&str>| {
            let name = name.map(str::to_string);
            Scheduled { schedule, name, path: path.to_string(), args: Ok(Value::Null), timezone: None }.hourly();
        };
        entry(&mut schedule, "_cleanup", None);
        let err = super::super::cron::parse_all(&schedule.crons).err().unwrap().to_string();
        assert!(
            err.contains("cron `_cleanup`: names starting with `_` are reserved") && err.contains(".named"),
            "{err}"
        );
        // An explicit name starting with `_` is still refused.
        let mut schedule = Schedule::default();
        entry(&mut schedule, "_cleanup", Some("_x"));
        let err = super::super::cron::parse_all(&schedule.crons).err().unwrap().to_string();
        assert!(err.contains("cron `_x`: names starting with `_` are reserved for rxferrix's own crons"), "{err}");
        assert_eq!(weekday("SUN"), Some("Sun"));
        assert_eq!(weekday("Mo"), None);
    }
}
