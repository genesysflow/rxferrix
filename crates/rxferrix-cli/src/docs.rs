//! `rxferrix docs`: prints the directory with the documentation of the RxFerrix version the app in the current
//! directory builds with. The `rxferrix` crate contains it (`crates/rxferrix/docs`), so what a person or a coding agent
//! reads there matches the app's `Cargo.lock`, not the newest release.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::dev::array;

const SITE: &str = "https://genesysflow.github.io/rxferrix/";

pub fn run() -> Result<(), String> {
    println!("{}", docs_dir(&crate::dev::metadata()?)?.display());
    Ok(())
}

/// The documentation of the `rxferrix` package in `cargo metadata`'s output.
fn docs_dir(metadata: &Value) -> Result<PathBuf, String> {
    let package = rxferrix(metadata)?;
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

/// The `rxferrix` package that the app in the current directory builds with. Members of a workspace can use different
/// versions, so this follows the app's own dependencies; at the root of a workspace without a package there, it takes
/// the version all members agree on.
fn rxferrix(metadata: &Value) -> Result<&Value, String> {
    let packages: HashMap<&str, &Value> =
        array(&metadata["packages"]).filter_map(|p| Some((p["id"].as_str()?, p))).collect();
    let deps: HashMap<&str, &Value> =
        array(&metadata["resolve"]["nodes"]).filter_map(|n| Some((n["id"].as_str()?, &n["dependencies"]))).collect();
    let root = metadata["resolve"]["root"].as_str();
    let mut queue: VecDeque<&str> = match root {
        Some(id) => [id].into(),
        None => array(&metadata["workspace_members"]).filter_map(Value::as_str).collect(),
    };
    // Breadth first: an app's own dependency comes before one of a crate it uses.
    let mut seen = HashSet::new();
    let mut found = Vec::new();
    while let Some(id) = queue.pop_front() {
        if !seen.insert(id) {
            continue;
        }
        if let Some(package) = packages.get(id).filter(|p| p["name"] == "rxferrix") {
            found.push(*package);
        }
        queue.extend(deps.get(id).into_iter().flat_map(|d| array(d)).filter_map(Value::as_str));
    }
    match found[..] {
        [] => Err("this app doesn't depend on rxferrix: run the command in the directory of an app that does".into()),
        [_, _, ..] if root.is_none() => Err(
            "the members of this workspace use different versions of rxferrix: run the command in the directory of one"
                .into(),
        ),
        [package, ..] => Ok(package),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn metadata(name: &str, dir: &Path) -> Value {
        serde_json::json!({
            "packages": [
                {"id": "app", "name": "app", "version": "0.1.0", "manifest_path": "/app/Cargo.toml"},
                {"id": "dep", "name": name, "version": "0.1.2", "manifest_path": dir.join("Cargo.toml")},
            ],
            "workspace_members": ["app"],
            "resolve": {"root": "app", "nodes": [{"id": "app", "dependencies": ["dep"]}, {"id": "dep", "dependencies": []}]},
        })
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

    #[test]
    fn a_workspace_with_several_versions() {
        let package = |id: &str, name: &str| serde_json::json!({"id": id, "name": name});
        let node = |id: &str, deps: &[&str]| serde_json::json!({"id": id, "dependencies": deps});
        let mut metadata = serde_json::json!({
            "packages": [
                package("rx1", "rxferrix"), package("rx2", "rxferrix"),
                package("old", "old"), package("new", "new"), package("lib", "lib"),
            ],
            "workspace_members": ["old", "new"],
            "resolve": {"root": "new", "nodes": [
                // `new` also uses a crate that is still on the old version.
                node("new", &["lib", "rx2"]), node("lib", &["rx1"]), node("old", &["rx1"]),
                node("rx1", &[]), node("rx2", &[]),
            ]},
        });
        assert_eq!(rxferrix(&metadata).unwrap()["id"], "rx2");
        metadata["resolve"]["root"] = "old".into();
        assert_eq!(rxferrix(&metadata).unwrap()["id"], "rx1");
        // The root of the workspace: no app to go by, unless all agree.
        metadata["resolve"]["root"] = Value::Null;
        assert!(rxferrix(&metadata).unwrap_err().contains("different versions"));
        metadata["workspace_members"] = serde_json::json!(["old"]);
        assert_eq!(rxferrix(&metadata).unwrap()["id"], "rx1");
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
