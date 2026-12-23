
## Web app rules

- **Never edit `web/src/rxferrix/`.** It is generated from the Rust code. After changing a function or a table, run `cargo run -- codegen` (or let `rxferrix dev` restart the server), then type-check the web app.
- **Don't refetch, poll or invalidate.** {{binding_query}} updates by itself when a mutation changes what the query read.
- **Results are read-only.** Copy before sorting or changing them.
- **Function names stay as in Rust, arguments and fields become camelCase**: `api.tasks.set_done`, with `{ dueDate }` for `due_date`. A document's ID is `_id`.
- **Handle the loading and error states of a query, and catch a mutation's rejection**: a user error arrives with its `code`, `message` and `data`.
