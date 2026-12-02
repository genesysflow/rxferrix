//! The app's configuration: what `main` serves and what each `#[rxferrix::test]` gets. Add auth, crons and the like
//! here, e.g. `.auth(rxferrix::auth::AuthConfig::password())` or `.cron::<a_mutation>("name", "0 0 * * * *", ())`.

use rxferrix::RxFerrix;

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    RxFerrix::new()
}
