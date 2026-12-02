//! Each `#[rxferrix::test]` gets a fresh `TestApp` configured by `app::configure`, the hourly purge included.

use std::time::Duration;

use rxferrix::testing::*;

use crate::todos;

#[rxferrix::test]
async fn adding_needs_text(t: TestApp) {
    let err = t.mutation::<todos::add>("   ".to_string()).await.assert_user_error("empty_text");
    assert_eq!(err.message, "A todo needs some text");
    t.mutation::<todos::add>("milk".to_string()).await.unwrap();
    assert_eq!(t.query::<todos::remaining>(()).await.unwrap(), 1);
}

#[rxferrix::test]
async fn completed_todos_are_purged_after_a_day(t: TestApp) -> rxferrix::Result<()> {
    let milk = t.mutation::<todos::add>("milk".to_string()).await?;
    t.mutation::<todos::add>("eggs".to_string()).await?;
    t.mutation::<todos::set_done>((milk, true)).await?;

    // The cron runs every hour; a day and an hour later, the completed todo is gone.
    t.advance_time(Duration::from_secs(25 * 3600)).await?;
    let left = t.query::<todos::list>(None).await?;
    assert_eq!(left.iter().map(|todo| todo.text.as_str()).collect::<Vec<_>>(), ["eggs"]);
    Ok(())
}
