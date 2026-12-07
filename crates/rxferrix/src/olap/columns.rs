//! The analytics copy's tables: columns from a table's shape (`crate::shape`), and the SQL that fills them from the
//! stored JSON documents. Documents are staged as text and converted by DuckDB itself, each parsed once:
//! `json_transform` turns a document into a struct of every typed column, and a value that doesn't fit its column
//! becomes `NULL` instead of failing the copy.

use std::collections::{BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::shape::{Shape, StructShape};

/// Bumped when the column mapping changes: every table's fingerprint changes with it, so each is rebuilt.
const MAPPING_VERSION: u32 = 2;

/// The system tables the copy includes (user tables are always included). The others hold secrets (password and
/// token hashes, settings) or admin-only history (`_audit_log`), which SQL in actions must not read.
pub const SYSTEM_TABLES: &[&str] =
    &["_users", "_accounts", "_storage", "_scheduled_jobs", "_crons", "_workflows", "_workflow_steps", "_migrations"];

/// The document's JSON next to the columns made from it ([`TablePlan::select_sql`]): fields starting with `_` have no
/// column, so no field takes the name.
pub const RAW: &str = "_rxferrix_doc";

/// The column holding a row's values that didn't fit their columns, as they were stored: a JSON object (field → the
/// document's value), NULL when every value fits.
pub const MISMATCHES: &str = "_mismatches";

/// The document's values for the typed fields, as JSON (inside [`TablePlan::select_sql`]).
const PRESENT: &str = "_rxferrix_present";

/// Whether the copy includes the table `name`.
pub fn copied(name: &str) -> bool {
    !name.starts_with('_') || SYSTEM_TABLES.contains(&name)
}

/// One column: its name, DuckDB type, and the expression computing it from a staged row: `doc` (the document's JSON
/// text), `ts` (its commit ts), `extra` (unknown keys, for open shapes) and `j` (the document through the plan's
/// `json_transform`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub sql_type: String,
    pub expr: String,
    /// The column holds a document field: `NULL` there while the document has a value means the value didn't fit.
    #[serde(default)]
    pub field: bool,
}

/// A copied table: how its documents become rows. Kept next to the copy (`_rxferrix_plans`), so a table whose type
/// changed in code can still be followed while its new copy is built.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TablePlan {
    pub name: String,
    pub columns: Vec<Column>,
    /// Keys beyond the known fields may appear: they go to the `_extra` JSON column.
    pub open: bool,
    /// The document keys that have columns (for computing `_extra`).
    pub known: BTreeSet<String>,
    /// `json_transform`'s structure for the whole document (JSON text): every typed key.
    pub transform: String,
    /// The same keys, each as `"JSON"`: whether a document has a value there (to tell a value that didn't fit from
    /// none).
    pub presence: String,
    /// Changes whenever the columns do: a different fingerprint rebuilds the table.
    pub fingerprint: String,
}

impl TablePlan {
    pub fn new(name: &str, shape: &Shape) -> TablePlan {
        let mut columns = vec![
            Column { name: "_id".into(), sql_type: "VARCHAR".into(), expr: get("_id"), field: false },
            Column {
                name: "_creationTime".into(),
                sql_type: "DOUBLE".into(),
                expr: get("_creationTime"),
                field: false,
            },
            Column {
                name: "_created".into(),
                sql_type: "TIMESTAMP".into(),
                expr: format!("TRY(make_timestamp(TRY_CAST({} * 1000 AS BIGINT)))", get("_creationTime")),
                field: false,
            },
            Column { name: "_ts".into(), sql_type: "BIGINT".into(), expr: "ts".into(), field: false },
        ];
        let mut transform =
            vec![(String::from("_id"), json_type("VARCHAR")), ("_creationTime".into(), json_type("DOUBLE"))];
        let mut presence = Vec::new();
        let mut known: BTreeSet<String> = ["_id", "_creationTime"].into_iter().map(String::from).collect();
        // DuckDB's column and struct key names are case-insensitive: a second name differing only in case can't have a
        // column of its own, and goes to `_extra` instead.
        let mut taken: HashSet<String> = columns.iter().map(|c| c.name.to_lowercase()).collect();
        taken.insert("_extra".into());
        let (fields, mut open) = match shape {
            Shape::Struct(s) => (s.fields.as_slice(), s.open),
            _ => (&[][..], true),
        };
        for (name, shape) in fields {
            if name.starts_with('_') || known.contains(name) {
                continue; // a system field, or a duplicate (a flatten repeating a name)
            }
            if !taken.insert(name.to_lowercase()) {
                open = true;
                continue;
            }
            known.insert(name.clone());
            let typed = column_type(shape);
            let value = get(name);
            let expr = match required(shape) {
                Shape::Bytes => format!("TRY(from_base64(struct_extract({value}, '$bytes')))"),
                _ if has_timestamp(shape) => format!("CAST({value} AS {typed})"),
                _ => value,
            };
            transform.push((name.clone(), structure(shape, true)));
            presence.push((name.clone(), json_type("JSON")));
            let checked = typed != "JSON";
            columns.push(Column { name: name.clone(), sql_type: typed, expr, field: checked });
        }
        if open {
            columns.push(Column {
                name: "_extra".into(),
                sql_type: "JSON".into(),
                expr: "extra::JSON".into(),
                field: false,
            });
        }
        {
            // Computed after the others (`select_sql`); always NULL in a table without a typed field.
            columns.push(Column {
                name: MISMATCHES.into(),
                sql_type: "JSON".into(),
                expr: String::new(),
                field: false,
            });
        }
        let transform = object(&transform);
        let presence = object(&presence);
        let fingerprint = format!(
            "v{MAPPING_VERSION}:{name}:{}:{transform}",
            columns.iter().map(|c| format!("{}={}={}", c.name, c.sql_type, c.expr)).collect::<Vec<_>>().join(";")
        );
        TablePlan { name: name.to_string(), columns, open, known, transform, presence, fingerprint }
    }

    /// `CREATE TABLE <table> (...)`.
    pub fn create_sql(&self, table: &str) -> String {
        let cols: Vec<String> = self.columns.iter().map(|c| format!("{} {}", ident(&c.name), c.sql_type)).collect();
        format!("CREATE TABLE {} ({})", ident(table), cols.join(", "))
    }

    /// Whether the table has the [`MISMATCHES`] column (a plan stored by an earlier version may not).
    pub fn has_mismatches(&self) -> bool {
        self.columns.iter().any(|c| c.name == MISMATCHES)
    }

    /// Whether a value can fail to fit a column: the table has a typed field column (not JSON).
    pub fn checks(&self) -> bool {
        self.columns.iter().any(|c| c.field)
    }

    /// The rows for the staged documents of `stage` matching `filter`: every column (named), then the document's JSON
    /// as [`RAW`].
    pub fn select_sql(&self, stage: &str, filter: &str) -> String {
        let exprs: Vec<String> = self
            .columns
            .iter()
            .filter(|c| c.name != MISMATCHES)
            .map(|c| format!("CAST({} AS {}) AS {}", c.expr, c.sql_type, ident(&c.name)))
            .collect();
        let rows = format!(
            "SELECT {}, doc AS {RAW} FROM (SELECT doc, ts, extra, json_transform(doc, {}) AS j FROM {stage} WHERE {filter})",
            exprs.join(", "),
            literal(&self.transform)
        );
        if !self.has_mismatches() {
            return rows;
        }
        if !self.checks() {
            return format!("SELECT *, NULL::JSON AS {} FROM ({rows})", ident(MISMATCHES));
        }
        // A NULL is a value that didn't fit only where the document has one (not `null`): only rows with a NULL in a
        // typed field column read their document once more, for those values.
        let checked: Vec<&str> = self.columns.iter().filter(|c| c.field).map(|c| c.name.as_str()).collect();
        let any_null: Vec<String> = checked.iter().map(|c| format!("{} IS NULL", ident(c))).collect();
        let entries: Vec<String> = checked
            .iter()
            .map(|c| {
                format!(
                    "{{'k': {}, 'v': CASE WHEN {} IS NULL THEN struct_extract({PRESENT}, {}) END}}",
                    literal(c),
                    ident(c),
                    literal(c)
                )
            })
            .collect();
        format!(
            "SELECT * EXCLUDE ({PRESENT}), CASE WHEN {PRESENT} IS NOT NULL THEN nullif(to_json(map_from_entries(\
             list_filter([{}], lambda e: e.v IS NOT NULL))), '{{}}') END::JSON AS {}
             FROM (SELECT *, CASE WHEN {} THEN json_transform({RAW}, {}) END AS {PRESENT} FROM ({rows}))",
            entries.join(", "),
            ident(MISMATCHES),
            any_null.join(" OR "),
            literal(&self.presence)
        )
    }

    /// The column names, quoted and in order.
    pub fn column_list(&self) -> String {
        self.columns.iter().map(|c| ident(&c.name)).collect::<Vec<_>>().join(", ")
    }

    /// The unknown keys of a document, as JSON text (`None` when there are none or the shape is closed).
    pub fn extra(&self, doc: &str) -> Option<String> {
        if !self.open {
            return None;
        }
        let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(doc) else { return None };
        map.retain(|k, _| !self.known.contains(k));
        (!map.is_empty()).then(|| Value::Object(map).to_string())
    }
}

/// The shape inside optionals.
fn required(shape: &Shape) -> &Shape {
    match shape {
        Shape::Optional(inner) => required(inner),
        other => other,
    }
}

/// `struct_extract(j, '<key>')`: a top-level key of the transformed document.
fn get(key: &str) -> String {
    format!("struct_extract(j, {})", literal(key))
}

/// A quoted DuckDB identifier.
pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A SQL string literal.
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn json_type(t: &str) -> String {
    Value::String(t.to_string()).to_string()
}

/// A JSON object from `(key, JSON text)` pairs, keys in order.
fn object(pairs: &[(String, String)]) -> String {
    let fields: Vec<String> = pairs.iter().map(|(k, v)| format!("{}:{v}", Value::String(k.clone()))).collect();
    format!("{{{}}}", fields.join(","))
}

/// A struct with fields that can be a DuckDB STRUCT: some, a closed set, and no two names differing only in case.
fn closed(s: &StructShape) -> bool {
    let mut names = HashSet::new();
    !s.open && !s.fields.is_empty() && s.fields.iter().all(|(n, _)| names.insert(n.to_lowercase()))
}

fn has_timestamp(shape: &Shape) -> bool {
    match shape {
        Shape::Timestamp => true,
        Shape::Optional(inner) | Shape::List(inner) => has_timestamp(inner),
        Shape::Struct(s) if closed(s) => s.fields.iter().any(|(_, f)| has_timestamp(f)),
        _ => false,
    }
}

/// The DuckDB type of a column holding `shape` (bytes are a BLOB at the top, JSON when nested).
fn column_type(shape: &Shape) -> String {
    match required(shape) {
        Shape::Bytes => "BLOB".into(),
        other => sql_type(other),
    }
}

/// The DuckDB type of a value of `shape` inside a column.
fn sql_type(shape: &Shape) -> String {
    match shape {
        Shape::Bool => "BOOLEAN".into(),
        Shape::Int => "BIGINT".into(),
        Shape::UInt => "UBIGINT".into(),
        Shape::Float => "DOUBLE".into(),
        Shape::Text => "VARCHAR".into(),
        // UTC: DuckDB's `TIMESTAMP WITH TIME ZONE` needs the ICU extension for most of its functions.
        Shape::Timestamp => "TIMESTAMP".into(),
        Shape::Date => "DATE".into(),
        Shape::Bytes | Shape::Json => "JSON".into(),
        Shape::Optional(inner) => sql_type(inner),
        Shape::List(inner) => format!("{}[]", sql_type(inner)),
        Shape::Struct(s) if closed(s) => {
            let fields: Vec<String> = s.fields.iter().map(|(n, f)| format!("{} {}", ident(n), sql_type(f))).collect();
            format!("STRUCT({})", fields.join(", "))
        }
        Shape::Struct(_) => "JSON".into(),
    }
}

/// `json_transform`'s structure for a value of `shape` (JSON text). It produces `column_type` / `sql_type`, except
/// that timestamps are read as `TIMESTAMPTZ` (honouring the offset) and cast to UTC `TIMESTAMP`, and top-level bytes
/// are read as `{"$bytes": VARCHAR}` and decoded. Written by hand so struct fields keep their order.
fn structure(shape: &Shape, top: bool) -> String {
    match shape {
        Shape::Bool => json_type("BOOLEAN"),
        Shape::Int => json_type("BIGINT"),
        Shape::UInt => json_type("UBIGINT"),
        Shape::Float => json_type("DOUBLE"),
        Shape::Text => json_type("VARCHAR"),
        Shape::Timestamp => json_type("TIMESTAMPTZ"),
        Shape::Date => json_type("DATE"),
        Shape::Bytes if top => object(&[("$bytes".into(), json_type("VARCHAR"))]),
        Shape::Bytes | Shape::Json => json_type("JSON"),
        Shape::Optional(inner) => structure(inner, top),
        Shape::List(inner) => format!("[{}]", structure(inner, false)),
        Shape::Struct(s) if closed(s) => {
            object(&s.fields.iter().map(|(n, f)| (n.clone(), structure(f, false))).collect::<Vec<_>>())
        }
        Shape::Struct(_) => json_type("JSON"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape() -> Shape {
        let mut inner = StructShape::default();
        inner.field("lat", Shape::Float);
        inner.field("label", Shape::Text.optional());
        let mut s = StructShape::default();
        s.field("text", Shape::Text);
        s.field("n", Shape::Int);
        s.field("done", Shape::Bool.optional());
        s.field("tags", Shape::List(Box::new(Shape::Text)));
        s.field("place", Shape::Struct(inner));
        s.field("raw", Shape::Bytes.optional());
        s.field("any", Shape::Json);
        s.field("o'k/~x", Shape::Text);
        s.field("at", Shape::Timestamp);
        s.field("day", Shape::Date.optional());
        Shape::Struct(s)
    }

    #[test]
    fn columns_from_a_shape() {
        let plan = TablePlan::new("t", &shape());
        let cols: Vec<(&str, &str)> = plan.columns.iter().map(|c| (c.name.as_str(), c.sql_type.as_str())).collect();
        assert_eq!(
            cols,
            [
                ("_id", "VARCHAR"),
                ("_creationTime", "DOUBLE"),
                ("_created", "TIMESTAMP"),
                ("_ts", "BIGINT"),
                ("text", "VARCHAR"),
                ("n", "BIGINT"),
                ("done", "BOOLEAN"),
                ("tags", "VARCHAR[]"),
                ("place", "STRUCT(\"lat\" DOUBLE, \"label\" VARCHAR)"),
                ("raw", "BLOB"),
                ("any", "JSON"),
                ("o'k/~x", "VARCHAR"),
                ("at", "TIMESTAMP"),
                ("day", "DATE"),
                ("_mismatches", "JSON"),
            ]
        );
        assert!(!plan.open);
        let get = |n: &str| plan.columns.iter().find(|c| c.name == n).unwrap().clone();
        assert_eq!(get("place").expr, "struct_extract(j, 'place')");
        assert_eq!(get("raw").expr, "TRY(from_base64(struct_extract(struct_extract(j, 'raw'), '$bytes')))");
        assert_eq!(get("o'k/~x").expr, "struct_extract(j, 'o''k/~x')");
        assert_eq!(get("at").expr, "CAST(struct_extract(j, 'at') AS TIMESTAMP)");
        assert!(get("text").field && get("raw").field && !get("any").field && !get("_id").field);
        assert_eq!(
            plan.transform,
            r#"{"_id":"VARCHAR","_creationTime":"DOUBLE","text":"VARCHAR","n":"BIGINT","done":"BOOLEAN","tags":["VARCHAR"],"place":{"lat":"DOUBLE","label":"VARCHAR"},"raw":{"$bytes":"VARCHAR"},"any":"JSON","o'k/~x":"VARCHAR","at":"TIMESTAMPTZ","day":"DATE"}"#
        );
        assert!(plan.create_sql("t").ends_with(", \"day\" DATE, \"_mismatches\" JSON)"), "{}", plan.create_sql("t"));
        let back: TablePlan = serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(back, plan, "plans are kept as JSON");
    }

    #[test]
    fn names_differing_only_in_case() {
        let mut nested = StructShape::default();
        nested.field("a", Shape::Int);
        nested.field("A", Shape::Int);
        let mut s = StructShape::default();
        s.field("name", Shape::Text);
        s.field("Name", Shape::Text);
        s.field("pair", Shape::Struct(nested));
        let plan = TablePlan::new("t", &Shape::Struct(s));
        let cols: Vec<(&str, &str)> = plan.columns.iter().map(|c| (c.name.as_str(), c.sql_type.as_str())).collect();
        assert_eq!(&cols[4..], [("name", "VARCHAR"), ("pair", "JSON"), ("_extra", "JSON"), ("_mismatches", "JSON")]);
        assert!(plan.open && !plan.known.contains("Name"));
        assert_eq!(plan.extra(r#"{"name":"x","Name":"y"}"#).as_deref(), Some(r#"{"Name":"y"}"#));
    }

    #[test]
    fn open_shapes_keep_unknown_keys() {
        let plan = TablePlan::new("t", &Shape::unknown());
        assert!(plan.open);
        let last: Vec<&str> = plan.columns.iter().rev().take(2).map(|c| c.name.as_str()).collect();
        assert_eq!(last, [MISMATCHES, "_extra"], "every table has `_mismatches`, NULL without a typed column");
        assert!(!plan.checks());
        assert_eq!(plan.extra(r#"{"_id":"x","_creationTime":1,"a":1}"#).as_deref(), Some(r#"{"a":1}"#));
        assert_eq!(plan.extra(r#"{"_id":"x"}"#), None);
        assert_eq!(TablePlan::new("t", &shape()).extra(r#"{"zzz":1}"#), None, "closed: no _extra");
    }

    #[test]
    fn fingerprints_follow_the_columns() {
        let a = TablePlan::new("t", &shape());
        assert_eq!(a.fingerprint, TablePlan::new("t", &shape()).fingerprint);
        let mut s = StructShape::default();
        s.field("text", Shape::Int);
        assert_ne!(a.fingerprint, TablePlan::new("t", &Shape::Struct(s)).fingerprint);
    }

    #[test]
    fn which_tables_are_copied() {
        assert!(copied("messages"));
        assert!(copied("_users") && copied("_storage"));
        assert!(!copied("_credentials") && !copied("_sessions") && !copied("_settings") && !copied("_audit_log"));
    }
}
