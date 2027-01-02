//! Integration tests. A single test binary so that every hand-written expansion in `common` is linked once.

#[cfg(all(feature = "chrono", feature = "uuid"))]
mod chrono_uuid;
mod common;

mod access;
mod aggregates;
mod audit;
mod auth;
mod authkit;
mod backup_settings;
mod bench;
mod bench_apps;
mod bench_features;
mod bench_indexes;
mod bench_live;
mod bench_network;
mod bench_orgs;
mod bench_readers;
mod bench_replay;
mod bench_transfer;
mod bytes;
mod catalog;
mod codegen;
mod contract;
mod dashboard;
#[cfg(feature = "chrono")]
mod datetime_index;
mod determinism;
mod diff_fixtures;
mod dx;
mod env;
mod float_fields;
mod follow;
mod follow_http;
mod fuzz;
mod group_commit;
mod hardening;
mod index_keys;
mod index_order;
mod jwt;
mod key;
mod key_reads;
mod limits;
mod macros;
mod mfa;
mod migrations;
mod model;
mod oauth_presets;
mod olap;
mod ops;
mod orgs;
mod orgs_failover;
mod orgs_keep;
mod orgs_servers;
#[cfg(unix)] // like `takeover`
mod orgs_takeover;
mod pagination;
mod patches;
mod query_cache;
mod query_engine;
mod read_lanes;
mod readsets;
mod replication;
mod revocation;
mod scheduler;
mod search;
mod search_pages;
mod servers;
mod settings;
mod shared;
mod shared_auth;
mod signed_in;
mod stemming;
mod storage;
// `serve --takeover` passes sockets over a Unix socket: Unix only.
#[cfg(unix)]
mod takeover;
mod test_attr;
mod traces;
mod unchanged;
mod validate;
mod vector_queries;
mod websocket;
mod workflow;
mod workpool;
