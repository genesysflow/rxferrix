//! Typed patches: `patch!(Table { field: value })` for `ctx.db.patch`.

use rxferrix::testing::TestApp;
use serde_json::{Value, json};

pub mod items {
    use rxferrix::prelude::*;
    use serde_json::Value;

    /// Stores a count as a decimal string, to check that a patch serializes a field the way the struct does.
    pub mod as_string {
        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(value: &u32, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_str(&value.to_string())
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
            String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
        }
    }

    /// A type with no `Serialize` / `Deserialize` of its own: only its codec module stores it.
    #[derive(Debug, Clone, Copy, PartialEq)]
    pub struct Celsius(pub i32);

    pub mod celsius {
        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(value: &super::Celsius, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_str(&format!("{}C", value.0))
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<super::Celsius, D::Error> {
            let text = String::deserialize(d)?;
            let degrees = text.strip_suffix('C').and_then(|n| n.parse().ok());
            degrees.map(super::Celsius).ok_or_else(|| serde::de::Error::custom("not a temperature"))
        }
    }

    /// A codec reached through a qualified path, which serde accepts in `serialize_with`.
    pub trait Codec {
        fn serialize<S: serde::Serializer>(value: &u32, s: S) -> Result<S::Ok, S::Error>;
    }

    pub struct Hex;

    impl Codec for Hex {
        fn serialize<S: serde::Serializer>(value: &u32, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_str(&format!("{value:x}"))
        }
    }

    pub fn from_hex<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(d)?;
        u32::from_str_radix(&text, 16).map_err(serde::de::Error::custom)
    }

    #[table(name = "patch_items")]
    #[index(by_count = [count, title])]
    pub struct Item {
        pub title: String,
        pub done: bool,
        pub completed_at: Option<f64>,
        #[serde(rename = "label")]
        pub tag: Option<String>,
        #[serde(with = "as_string")]
        #[ts(type = "string")]
        pub count: u32,
        pub limit: Option<u32>,
        #[serde(serialize_with = "as_string::serialize", deserialize_with = "as_string::deserialize")]
        // ts-rs doesn't parse `serialize_with` (it warns): leave the field out of the TS type.
        #[ts(skip)]
        pub rank: u32,
        #[serde(with = "celsius")]
        #[ts(type = "string")]
        pub temperature: Celsius,
        #[serde(serialize_with = "<Hex as Codec>::serialize", deserialize_with = "from_hex")]
        #[ts(skip)]
        pub code: u32,
    }

    /// Extra keys live in a flattened map: the shape is open, so a patch's keys aren't checked against the fields.
    #[table(name = "patch_open_items")]
    #[index(by_outside = [outside])]
    #[index(by_nested = [nested])]
    pub struct OpenItem {
        pub title: String,
        #[serde(flatten)]
        #[ts(skip)]
        pub extra: std::collections::BTreeMap<String, Value>,
        #[cfg_attr(all(), serde(with = "celsius"))]
        #[ts(type = "string")]
        pub outside: Celsius,
        #[cfg_attr(all(), cfg_attr(all(), serde(with = "celsius")))]
        #[ts(type = "string")]
        pub nested: Celsius,
    }

    #[mutation]
    pub async fn add_open(ctx: &MutationCtx) -> Result<Id<OpenItem>> {
        ctx.db
            .insert(OpenItem { title: "x".into(), extra: Default::default(), outside: Celsius(1), nested: Celsius(2) })
            .await
    }

    /// An index over a field whose serde attributes sit in a `cfg_attr` keeps no key type either.
    const _: Index<OpenItem> = OpenItem::by_outside;
    const _: Index<OpenItem> = OpenItem::by_nested;

    /// A field whose serde attribute sits in a `cfg_attr`: the macro can't tell how it is stored.
    #[mutation]
    pub async fn patch_outside(ctx: &MutationCtx, id: Id<OpenItem>) -> Result<()> {
        ctx.db.patch(id, patch!(OpenItem { outside: Celsius(5) })).await
    }

    /// Patching the flattened map itself is refused (it would add one key named `extra`).
    #[mutation]
    pub async fn patch_extra(ctx: &MutationCtx, id: Id<OpenItem>) -> Result<()> {
        let extra = std::collections::BTreeMap::from([("color".to_string(), Value::from("red"))]);
        ctx.db.patch(id, patch!(OpenItem { extra, title: "y" })).await
    }

    #[mutation]
    pub async fn add(ctx: &MutationCtx, title: String) -> Result<Id<Item>> {
        let item = Item {
            title,
            done: false,
            completed_at: None,
            tag: None,
            count: 0,
            limit: None,
            rank: 0,
            temperature: Celsius(20),
            code: 0,
        };
        ctx.db.insert(item).await
    }

    /// Shorthand (`done`), an `Option` set from a plain value and from an `Option`, a renamed field.
    #[mutation]
    pub async fn complete(ctx: &MutationCtx, id: Id<Item>, done: bool) -> Result<()> {
        let completed_at = done.then_some(1234.5);
        ctx.db.patch(id, patch!(Item { done, completed_at, tag: "finished".to_string() })).await
    }

    /// `None` clears an `Option` field; a path names the table.
    #[mutation]
    pub async fn reopen(ctx: &MutationCtx, id: Id<Item>) -> Result<()> {
        ctx.db.patch(id, patch!(self::Item { done: false, completed_at: None, tag: None })).await
    }

    /// A field with `#[serde(with)]`, and a `&str` converted with `Into` into a `String` field.
    #[mutation]
    pub async fn bump(ctx: &MutationCtx, id: Id<Item>, count: u32) -> Result<()> {
        ctx.db.patch(id, patch!(crate::patches::items::Item { count, title: "bumped" })).await
    }

    /// Integer literals infer the field's type.
    #[mutation]
    pub async fn reset(ctx: &MutationCtx, id: Id<Item>) -> Result<()> {
        ctx.db.patch(id, patch!(Item { count: 7, limit: 3, rank: 2, temperature: Celsius(-4), code: 255 })).await
    }

    /// The builder form, and an empty patch.
    #[mutation]
    pub async fn rename(ctx: &MutationCtx, id: Id<Item>, title: Option<String>) -> Result<()> {
        let mut patch = Patch::new();
        if let Some(title) = title {
            patch = patch.set(Item::title, title);
        }
        ctx.db.patch(id, patch).await
    }

    #[query]
    pub async fn raw(ctx: &QueryCtx, id: Id<Item>) -> Result<Option<Value>> {
        Ok(ctx.db.get(id).await?.map(|doc| {
            let mut value = serde_json::to_value(&doc).unwrap();
            let object = value.as_object_mut().unwrap();
            object.remove("_id");
            object.remove("_creationTime");
            value
        }))
    }

    /// An index over a field stored through a codec (`count` is a `u32` stored as a string): `with_index` serializes
    /// the bound with the codec. (The handle has no key type, so `.by` doesn't compile on it.)
    #[query]
    pub async fn with_count(ctx: &QueryCtx, count: u32) -> Result<Vec<Id<Item>>> {
        let index: Index<Item> = Item::by_count;
        let items = ctx.db.query::<Item>().with_index(index, |q| q.eq(Item::count, count));
        Ok(items.collect().await?.into_iter().map(|doc| doc.id).collect())
    }

    #[query]
    pub async fn get(ctx: &QueryCtx, id: Id<Item>) -> Result<Option<Doc<Item>>> {
        ctx.db.get(id).await
    }
}

#[tokio::test]
async fn typed_patches_write_json_names_and_typed_values() {
    let t = TestApp::new().await.unwrap();
    let id = t.mutation::<items::add>("milk".to_string()).await.unwrap();
    let raw = async || t.query::<items::raw>(id).await.unwrap().unwrap();

    t.mutation::<items::complete>((id, true)).await.unwrap();
    assert_eq!(
        raw().await,
        json!({
            "title": "milk", "done": true, "completedAt": 1234.5, "label": "finished", "count": "0", "limit": null,
            "rank": "0", "temperature": "20C", "code": "0"
        })
    );

    t.mutation::<items::reopen>(id).await.unwrap();
    assert_eq!(
        raw().await,
        json!({
            "title": "milk", "done": false, "completedAt": null, "label": null, "count": "0", "limit": null,
            "rank": "0", "temperature": "20C", "code": "0"
        })
    );

    // Serialized with the field's `#[serde(with)]` module: stored as a string, read back as a number.
    t.mutation::<items::bump>((id, 7)).await.unwrap();
    assert_eq!(raw().await["count"], Value::from("7"));
    let item = t.query::<items::get>(id).await.unwrap().unwrap();
    assert_eq!((item.title.as_str(), item.count), ("bumped", 7));

    // Integer literals take the field's type, `Option` included; `serialize_with` is used like `with`.
    t.mutation::<items::reset>(id).await.unwrap();
    let raw_now = raw().await;
    assert_eq!((&raw_now["count"], &raw_now["limit"], &raw_now["rank"]), (&json!("7"), &json!(3), &json!("2")));
    // A type that is only serializable through its codec, and a codec named by a qualified path.
    assert_eq!((&raw_now["temperature"], &raw_now["code"]), (&json!("-4C"), &json!("ff")));
    let item = t.query::<items::get>(id).await.unwrap().unwrap();
    assert_eq!((item.temperature, item.code), (items::Celsius(-4), 255));

    t.mutation::<items::rename>((id, Some("eggs".to_string()))).await.unwrap();
    t.mutation::<items::rename>((id, None)).await.unwrap();
    assert_eq!(raw().await["title"], Value::from("eggs"));
}

#[tokio::test]
async fn an_index_bound_on_a_codec_field_uses_the_codec() {
    let t = TestApp::new().await.unwrap();
    let id = t.mutation::<items::add>("milk".to_string()).await.unwrap();
    t.mutation::<items::reset>(id).await.unwrap();
    t.mutation::<items::add>("eggs".to_string()).await.unwrap();
    assert_eq!(t.query::<items::with_count>(7).await.unwrap(), vec![id]);
    assert_eq!(t.query::<items::with_count>(0).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_flattened_field_cannot_be_patched() {
    let t = TestApp::new().await.unwrap();
    let id = t.mutation::<items::add_open>(()).await.unwrap();
    let err = t.mutation::<items::patch_extra>(id).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(message.contains("field `extra` has #[serde(flatten)]"), "{message}");
    assert!(message.contains("nothing was written"), "{message}");

    let err = t.mutation::<items::patch_outside>(id).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(message.contains("field `outside` has a serde attribute inside #[cfg_attr]"), "{message}");
}

#[test]
fn a_patch_with_a_failed_field_is_not_empty() {
    use rxferrix::Patch;
    let patch = Patch::<items::OpenItem>::new();
    assert!(patch.is_empty());
    let patch = patch.set(items::OpenItem::extra, std::collections::BTreeMap::new());
    assert!(!patch.is_empty(), "the failed `set` must still reach ctx.db.patch");
    assert!(format!("{patch:?}").contains("isn't stored under its own key"));

    let twice = Patch::<items::Item>::new().set(items::Item::done, true).set(items::Item::done, false);
    let err = rxferrix::IntoPatch::<items::Item>::into_patch(twice).unwrap_err();
    assert!(format!("{err:#}").contains("field `done` is set twice"), "{err:#}");
}
