//! `rxferrix docs`: prints the directory with the documentation of the RxFerrix version the app in the current
//! directory builds with. The `rxferrix` crate contains it (`crates/rxferrix/docs`), so what a person or a coding agent
//! reads there matches the app's `Cargo.lock`, not the newest release.

use std::path::{Path, PathBuf};

use serde_json::Value;

const SITE: &str = "https://genesysflow.github.io/rxferrix/";

pub fn run() -> Result<(), String> {
    println!("{}", docs_dir(&crate::dev::metadata()?)?.display());
    Ok(())
}

/// The documentation of the `rxferrix` package in `cargo metadata`'s output.
fn docs_dir(metadata: &Value) -> Result<PathBuf, String> {
    let package = metadata["packages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| p["name"] == "rxferrix")
        .ok_or("this app doesn't depend on rxferrix: run the command in the directory of an app that does")?;
    let docs = package["manifest_path"]
        .as_str()
        .and_then(|manifest| Path::new(manifest).parent())
        .ok_or("cargo metadata: no manifest path for rxferrix")?
        .join("docs");
    if !docs.join("README.md").is_file() {
        let version = package["version"].as_str().unwrap_or("(unknown version)");
        return Err(format!("rxferrix {version} doesn't contain its documentation; the newest version's is at {SITE}"));
    }
    Ok(docs)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn metadata(name: &str, dir: &Path) -> Value {
        serde_json::json!({"packages": [
            {"name": "serde", "version": "1.0.0", "manifest_path": "/registry/serde-1.0.0/Cargo.toml"},
            {"name": name, "version": "0.1.2", "manifest_path": dir.join("Cargo.toml")},
        ]})
    }

    #[test]
    fn finds_the_documentation_in_the_resolved_crate() {
        let tmp = tempfile::tempdir().unwrap();
        let err = docs_dir(&metadata("rxferrix", tmp.path())).unwrap_err();
        assert!(err.contains("rxferrix 0.1.2 doesn't contain"), "{err}");

        std::fs::create_dir(tmp.path().join("docs")).unwrap();
        std::fs::write(tmp.path().join("docs/README.md"), "").unwrap();
        assert_eq!(docs_dir(&metadata("rxferrix", tmp.path())).unwrap(), tmp.path().join("docs"));

        let err = docs_dir(&metadata("other", tmp.path())).unwrap_err();
        assert!(err.contains("doesn't depend on rxferrix"), "{err}");
    }

    fn markdown_files(dir: &Path, prefix: &str, found: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = format!("{prefix}{}", path.file_name().unwrap().to_str().unwrap());
            if path.is_dir() {
                markdown_files(&path, &format!("{name}/"), found);
            } else if name.ends_with(".md") {
                found.insert(name);
            }
        }
    }

    /// The crate's `docs/` holds links to the repository's `docs/` and changelog (Cargo packages the files they point
    /// to), next to a README of its own that is the index: it lists every page.
    #[cfg(unix)]
    #[test]
    fn the_crate_contains_every_page_and_its_index_lists_them() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let bundled_dir = root.join("crates/rxferrix/docs");
        let mut bundled = BTreeSet::new();
        markdown_files(&bundled_dir, "", &mut bundled);
        assert!(bundled.remove("README.md") && bundled.contains("CHANGELOG.md"));

        let mut site = BTreeSet::new();
        for entry in std::fs::read_dir(root.join("docs")).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap().to_string();
            if path.is_file() && name.ends_with(".md") {
                site.insert(name);
            } else if path.is_dir() && !name.starts_with('.') && name != "node_modules" {
                markdown_files(&path, &format!("{name}/"), &mut site);
            }
        }
        site.remove("index.md"); // the site's home page
        for page in &site {
            assert!(bundled.contains(page), "docs/{page} isn't in crates/rxferrix/docs: add a link to it there");
        }

        let index = std::fs::read_to_string(bundled_dir.join("README.md")).unwrap();
        for page in &bundled {
            assert!(index.contains(&format!("]({page})")), "crates/rxferrix/docs/README.md doesn't list {page}");
        }
        for link in index.split("](").skip(1).map(|rest| rest.split(')').next().unwrap()) {
            assert!(bundled.contains(link), "crates/rxferrix/docs/README.md links to {link}, which doesn't exist");
        }
    }
}
