//! The app's configuration: what `main` serves and what each `#[rxferrix::test]` gets.

use rxferrix::RxFerrix;

use crate::todos;

/// The built web app (empty when `web/dist` doesn't exist).
#[derive(rxferrix::rust_embed::Embed)]
#[folder = "../web/dist/"]
#[crate_path = "rxferrix::rust_embed"]
#[allow_missing = true]
struct Web;

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    let mut app = RxFerrix::new().schedule(|s| {
        // Every hour, on the hour (UTC): delete todos completed more than a day ago.
        s.mutation::<todos::purge_completed>().named("purge-completed").hourly();
    });
    if Web::get("index.html").is_some() {
        app = app.embed_static::<Web>();
    }
    app
}
