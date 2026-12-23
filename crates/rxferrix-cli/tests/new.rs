//! `rxferrix new`, end to end: creates an app of each kind from this checkout, builds it with cargo, checks that its
//! SQLite is built for parallel readers (no startup warning) and that its tests pass, and for web apps lets
//! `serve --dev` write the generated API, then installs, typechecks and builds the web app with bun.
//!
//! Ignored by default (it builds whole apps, and bun downloads packages):
//!
//! ```sh
//! cargo test -p rxferrix-cli --test new -- --ignored
//! ```
//!
//! The apps build into `target/tests/rxferrix-new`, so only the first run compiles RxFerrix's dependencies.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

/// A command with none of the environment that this repository's `.cargo/config.toml` gives the test process: an app
/// must get it from its own config. Cargo's output is plain text (CI asks for color), so the checks can read it.
fn command(program: &str, dir: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(dir)
        .env_remove("LIBSQLITE3_FLAGS")
        .env_remove("RXFERRIX_CODEGEN_OUT")
        .env("CARGO_TERM_COLOR", "never")
        .env("CARGO_TARGET_DIR", repo_root().join("target/tests/rxferrix-new"));
    cmd
}

fn cargo(dir: &Path) -> Command {
    command(&std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()), dir)
}

#[track_caller]
fn ok(what: &str, output: Output) -> String {
    let log = format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    assert!(output.status.success(), "{what} failed:\n{log}");
    log
}

fn create(parent: &Path, name: &str, web: &str) -> PathBuf {
    let dir = parent.join(name);
    let output = Command::new(env!("CARGO_BIN_EXE_rxferrix"))
        .args(["new", "--web", web, "--rxferrix-path"])
        .arg(repo_root())
        .arg(&dir)
        .output()
        .unwrap();
    ok("rxferrix new", output);
    dir
}

/// Builds and runs the app once (a command that opens the database), and checks SQLite didn't warn.
fn build_and_check_sqlite(app: &Path) {
    let output = cargo(app).args(["run", "-q", "--", "migrate", "status", "--dir"]).arg(app.join("fx_test")).output();
    let log = ok("cargo run -- migrate status", output.unwrap());
    assert!(!log.contains("ENABLE_MEMORY_MANAGEMENT"), "SQLite built without the app's flags:\n{log}");
    // `cargo fmt` has nothing to change in a new app (it has no rustfmt.toml: the default style, not this repository's).
    ok("cargo fmt", cargo(app).args(["fmt", "--check"]).output().unwrap());
    // The template's tests (`#[rxferrix::test]` with the app's configuration) pass.
    ok("cargo test", cargo(app).args(["test", "-q"]).output().unwrap());
}

/// Runs `cargo run -- serve --dev` until it has written `web/src/rxferrix` (through `RXFERRIX_CODEGEN_OUT` in the app's
/// `.cargo/config.toml`).
fn codegen_through_serve_dev(app: &Path) {
    let api = app.join("web/src/rxferrix/api.ts");
    let mut server = cargo(app)
        .args(["run", "-q", "--", "serve", "--dev", "--http", "127.0.0.1:0", "--dir"])
        .arg(app.join("fx_test"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !api.exists() && start.elapsed() < Duration::from_secs(120) {
        if let Some(status) = server.try_wait().unwrap() {
            panic!("serve --dev exited ({status}) before writing {}", api.display());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = server.kill();
    let _ = server.wait();
    let api = std::fs::read_to_string(&api).expect("serve --dev wrote web/src/rxferrix/api.ts");
    assert!(api.contains("tasks"), "the generated API has the template's functions:\n{api}");
}

/// The app's `build.rs` makes cargo rebuild the binary once `web/dist` changed (it embeds it), and only then.
fn rebuilt_for_the_web_app(app: &Path, name: &str) {
    let build = || ok("cargo build", cargo(app).args(["build", "-v"]).output().unwrap());
    let (compiling, fresh) = (format!("Compiling {name}"), format!("Fresh {name}"));
    let log = build();
    assert!(log.contains(&compiling), "a new web/dist didn't rebuild {name}:\n{log}");
    let log = build();
    assert!(log.contains(&fresh), "{name} was rebuilt with nothing changed:\n{log}");
    // A later change to the web app's build is picked up again, and only that one.
    std::thread::sleep(Duration::from_millis(1100)); // past the filesystem's timestamp resolution
    std::fs::write(app.join("web/dist/changed.txt"), "a new build").unwrap();
    let log = build();
    assert!(log.contains(&compiling), "a change in web/dist didn't rebuild {name}:\n{log}");
    let log = build();
    assert!(log.contains(&fresh), "{name} was rebuilt with nothing changed:\n{log}");
}

/// `rxferrix docs` prints a directory that has the documentation, also from a directory inside the app, and so does the
/// command in `AGENTS.md` for agents without `rxferrix`.
fn documentation_is_found(app: &Path) {
    let output =
        Command::new(env!("CARGO_BIN_EXE_rxferrix")).arg("docs").current_dir(app.join("src")).output().unwrap();
    assert!(output.status.success(), "rxferrix docs: {}", String::from_utf8_lossy(&output.stderr));
    let docs = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
    for page in ["README.md", "CHANGELOG.md", "guide/functions.md"] {
        assert!(docs.join(page).is_file(), "no {page} in {}", docs.display());
    }

    let agents = std::fs::read_to_string(app.join("AGENTS.md")).unwrap();
    let without_cli = agents.lines().find(|l| l.starts_with("cargo metadata")).expect("the command in AGENTS.md");
    let manifest = ok("the command in AGENTS.md", command("sh", app).args(["-c", without_cli]).output().unwrap());
    let manifest = manifest.lines().find(|l| l.ends_with("/Cargo.toml")).expect("it prints a manifest");
    assert_eq!(Path::new(manifest).parent().unwrap().join("docs"), docs);
}

fn bun(web: &Path, args: &[&str]) {
    let output = command("bun", web).args(args).output().expect("failed to run bun (is it installed?)");
    ok(&format!("bun {}", args.join(" ")), output);
}

#[test]
#[ignore = "builds generated apps with cargo and bun; run with --ignored"]
fn new_apps_build_and_typecheck() {
    let tmp = tempfile::tempdir().unwrap();
    // The web apps depend on @rxferrix packages packed from the checkout: they need a built dist/.
    bun(&repo_root(), &["run", "build"]);

    let plain = create(tmp.path(), "plain-app", "none");
    assert!(!plain.join("web").exists());
    documentation_is_found(&plain);
    build_and_check_sqlite(&plain);

    for web in ["react", "svelte"] {
        let app = create(tmp.path(), &format!("{web}-app"), web);
        build_and_check_sqlite(&app);
        codegen_through_serve_dev(&app);
        let web_dir = app.join("web");
        bun(&web_dir, &["install"]);
        bun(&web_dir, &["run", "typecheck"]);
        bun(&web_dir, &["run", "build"]);
        assert!(web_dir.join("dist/index.html").is_file(), "{web}: vite build wrote dist/index.html");
        rebuilt_for_the_web_app(&app, &format!("{web}-app"));
    }
}
