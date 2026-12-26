#!/usr/bin/env bash
# The checks CI runs, one entry point each, so that a check failing in CI can be run the same way locally. The
# workflows (`.github/workflows/*.yml`) call these and nothing else for the checks themselves.
#
#   scripts/ci.sh ci         # what the `gates` job runs except the browser suites: everything below up to `new`
#   scripts/ci.sh ci-olap    # what the `olap` job runs: clippy and tests with `olap,chrono,uuid` (compiles DuckDB)
#   scripts/ci.sh e2e        # the browser suites (dashboard, todo, chat): needs Chromium (CHROMIUM=/path/to/chrome)
#   scripts/ci.sh all        # ci, ci-olap and e2e
#   scripts/ci.sh lib-tests new-plain   # what the `macos` job runs
#
# Or one step at a time:
#
#   consistency  one Rust and one Bun version everywhere, the SQLite flags from .cargo/config.toml only, one version
#                for the crates and packages
#   fmt          cargo fmt --check
#   js           bun install and build the client packages (the TS steps and `new` need them)
#   test         the Rust tests: cargo-nextest when installed (as in CI: a hanging test is killed after 5 minutes,
#                `.config/nextest.toml`), else `cargo test`; then the doctests, which nextest doesn't run
#   clippy       clippy, no warnings, with the test profile (it shares build scripts with `test`); and the library
#                without its default features
#   macros       the macro tests (trybuild), in their own target directory
#   ts           the generated TypeScript type-checks with tsc; the TS packages' type check and tests; the committed
#                dashboard build is current
#   new          apps created by `rxferrix new` build, pass their tests and type-check
#   examples     build the example servers (the browser suites run them)
#   e2e-dashboard, e2e-todo, e2e-chat
#                one browser suite each (`e2e` runs `examples` and the three)
#   lib-tests    the library's unit tests, and that SQLite uses the global allocator (set up differently per platform)
#   build-memory the compiler's peak memory for a generated app of 60 modules, against a limit
#                (`scripts/build-memory.ts`)
#   new-plain    a backend-only app from `rxferrix new` builds and passes its tests (no bun needed)
#   semver       cargo-semver-checks: the `rxferrix` crate's public API (default features, chrono and uuid) against
#                the newest version on crates.io. Fails on a break the version in Cargo.toml doesn't allow: between
#                releases the version is the published one, so any break fails (CI warns on pull requests instead of
#                failing them); a minor bump (0.x.0) allows breaks, a patch (0.x.y) doesn't. `#[doc(hidden)]` items
#                aren't checked.
#                Needs cargo-semver-checks (`cargo install cargo-semver-checks --locked`) and the network.
#
# Environment: NEXTEST_PROFILE (default `ci` in CI, else `default`); CHROMIUM for the browser suites, SCREENSHOTS for
# the chat suite's screenshots. Run from anywhere: the script works from the repository root.
set -euo pipefail
cd "$(dirname "$0")/.."

have_nextest() { cargo nextest --version > /dev/null 2>&1; }
profile="${NEXTEST_PROFILE:-$([[ -n "${CI:-}" ]] && echo ci || echo default)}"

# A test run: nextest when installed, `cargo test` otherwise (CI always has nextest). Arguments are cargo's package and
# target selection; `--ignored NAME` runs only that ignored test.
run_tests() {
  local args=() ignored=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --ignored) ignored="$2"; shift 2 ;;
      *) args+=("$1"); shift ;;
    esac
  done
  if have_nextest; then
    if [[ -n "$ignored" ]]; then
      cargo nextest run --profile "$profile" "${args[@]}" --run-ignored only -E "test(=$ignored)"
    else
      cargo nextest run --profile "$profile" "${args[@]}"
    fi
  else
    [[ -n "${CI:-}" ]] && { echo "error: CI runs the tests with cargo-nextest; it isn't installed" >&2; exit 1; }
    echo "note: cargo-nextest isn't installed (cargo install cargo-nextest); using cargo test, without its timeouts" >&2
    if [[ -n "$ignored" ]]; then
      cargo test "${args[@]}" -- --ignored --exact "$ignored"
    else
      cargo test "${args[@]}"
    fi
  fi
}

step_consistency() {
  # Nothing may set LIBSQLITE3_FLAGS in the environment: it would replace the flags of .cargo/config.toml.
  test -z "${LIBSQLITE3_FLAGS:-}" || { echo "LIBSQLITE3_FLAGS must come from .cargo/config.toml"; exit 1; }
  grep -q 'LIBSQLITE3_FLAGS' .cargo/config.toml
  # mise.toml and .bun-version, and the Dockerfile's defaults.
  local rust
  rust="$(sed -n 's/^rust = { version = "\([0-9.]*\)".*/\1/p' mise.toml)"
  test -n "$rust" || { echo "no rust version in mise.toml"; exit 1; }
  grep -qx "ARG RUST_VERSION=$rust" Dockerfile || { echo "Dockerfile's RUST_VERSION is not mise.toml's $rust"; exit 1; }
  grep -qx "ARG BUN_VERSION=$(cat .bun-version)" Dockerfile || { echo "Dockerfile's BUN_VERSION is not .bun-version's"; exit 1; }
  # The crates and packages share one version (prints it).
  bun scripts/version.ts
}

step_fmt() { cargo fmt --all --check; }

step_js() {
  bun install --frozen-lockfile
  bun run build
}

step_test() {
  run_tests --workspace
  cargo test --workspace --doc
}

step_clippy() {
  cargo clippy --profile test --workspace --all-targets -- -D warnings
  # The library alone, every optional feature off (s3, dashboard, acme, thumbnails, mimalloc): it must still build.
  cargo clippy -p rxferrix --no-default-features --lib -- -D warnings
}

step_macros() { CARGO_TARGET_DIR=target/macros cargo test -p rxferrix-macros; }

step_ts() {
  run_tests -p rxferrix --test it --ignored codegen::codegen_typechecks_with_tsc
  bun run typecheck
  bun run test
  bun run build:dashboard
  bun run check:dashboard
  git diff --exit-code -- crates/rxferrix/dashboard-dist
}

step_new() { run_tests -p rxferrix-cli --test new --ignored new_apps_build_and_typecheck; }

step_examples() {
  cargo build -p todo-server -p chat-server
  df -h . || true
}

step_ci() {
  step_consistency
  step_fmt
  step_js
  step_test
  step_clippy
  step_macros
  step_ts
  step_new
}

step_ci_olap() {
  cargo clippy --profile test -p rxferrix -p todo-server \
    --features rxferrix/olap,rxferrix/chrono,rxferrix/uuid,todo-server/olap --all-targets -- -D warnings
  run_tests -p rxferrix --features olap,chrono,uuid --lib --test it
  df -h . || true
}

step_lib_tests() { run_tests -p rxferrix --lib --test sqlite_allocator; }

step_build_memory() { bun scripts/build-memory.ts --test --max-mb "${BUILD_MEMORY_MAX_MB:-2650}"; }

step_semver() {
  cargo semver-checks --version > /dev/null 2>&1 \
    || { echo "error: cargo-semver-checks isn't installed (cargo install cargo-semver-checks --locked)" >&2; exit 1; }
  # The default features plus chrono and uuid, not olap: it would build DuckDB twice (for both versions).
  cargo semver-checks -p rxferrix --default-features --features chrono,uuid
}

step_new_plain() {
  local tmp root="$PWD"
  tmp="$(mktemp -d)"
  cargo run -q -p rxferrix-cli -- new --web none --rxferrix-path . "$tmp/plain-app"
  # Built into this repository's target directory, so the app reuses what the steps before compiled (its own
  # .cargo/config.toml sets the same SQLite flags).
  (
    cd "$tmp/plain-app"
    export CARGO_TARGET_DIR="$root/target"
    cargo run -q -- migrate status --dir fx_test
    cargo test -q
  )
  rm -rf "$tmp"
}

# The browser suites. Each starts what it needs on its own ports and stops it again.
need_chromium() {
  : "${CHROMIUM:?set CHROMIUM to a Chrome or Chromium binary}"
  export CHROMIUM
}

step_e2e_dashboard() {
  need_chromium
  (cd packages/dashboard && bun e2e/dashboard.ts ../../target/debug/todo-server)
}

step_e2e_todo() {
  need_chromium
  (
    cd examples/todo/web
    export RXFERRIX_URL=http://127.0.0.1:8092 VITE_PORT=5175
    data="$(mktemp -d)"
    ../../../target/debug/todo-server serve --dev --dir "$data/a" --http 127.0.0.1:8092 > "$data/server.log" 2>&1 &
    server=$!
    bunx vite --strictPort > "$data/vite.log" 2>&1 &
    vite=$!
    trap 'kill "$server" "$vite" 2> /dev/null || true' EXIT
    for _ in $(seq 1 100); do
      curl -fsS http://127.0.0.1:8092/api/health > /dev/null && curl -fsS http://localhost:5175/ > /dev/null && break
      sleep 0.3
    done
    bun e2e/two-tabs.ts http://localhost:5175
    kill "$server"; wait "$server" || true
    APP_URL=http://localhost:5175 bun e2e/reconnect.ts ../../../target/debug/todo-server "$data/b"
  )
}

step_e2e_chat() {
  need_chromium
  (
    cd examples/chat-react/web
    export BACKEND_PORT=8099 VITE_PORT=5182 SCREENSHOTS="${SCREENSHOTS:-$(mktemp -d)}"
    mkdir -p "$SCREENSHOTS"
    bun e2e/chat.ts
  )
}

step_e2e() {
  need_chromium
  step_examples
  step_e2e_dashboard
  step_e2e_todo
  step_e2e_chat
}

step_all() {
  step_ci
  step_ci_olap
  step_e2e
}

if [[ $# -eq 0 ]]; then
  sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
  exit 2
fi
for step in "$@"; do
  fn="step_${step//-/_}"
  if ! declare -F "$fn" > /dev/null; then
    echo "unknown step: $step (scripts/ci.sh without arguments lists them)" >&2
    exit 2
  fi
  echo "==> scripts/ci.sh $step"
  "$fn"
done
