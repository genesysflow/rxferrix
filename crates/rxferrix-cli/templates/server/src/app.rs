//! The app's configuration: what `main` serves and what each `#[rxferrix::test]` gets. Add auth, crons and the like
//! here, e.g. `.auth(rxferrix::auth::AuthConfig::password())` or
//! `.schedule(|s| s.mutation::<tasks::cleanup>().daily_at("03:00"))`.

use rxferrix::RxFerrix;

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    RxFerrix::new()
}
