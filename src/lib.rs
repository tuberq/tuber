// Lets `ee/` name this crate `tuber::`, as a crate depending on it would.
extern crate self as tuber;

pub mod body_store;
pub mod cli;
pub mod cli_output;
pub mod client;
pub mod cmd_check;
pub mod cmd_promote;
pub mod cmd_put;
pub mod cmd_schedules;
pub mod cmd_stats;
pub mod cmd_status;
pub mod cmd_tubes;
pub mod cmd_wal;
pub mod cmd_work;
pub mod con;
#[cfg(test)]
mod crash_sim;
pub mod conn;
pub mod container;
// BUSL-1.1, not MIT: see ee/LICENSE.
#[path = "../ee/mod.rs"]
pub mod ee;
// Here and not a target of its own, for the crash simulator, which is this
// crate's. BUSL-1.1 too.
#[cfg(test)]
#[path = "../ee/tests/crash.rs"]
mod ee_crash_tests;
pub mod heap;
pub mod histogram;
pub mod http;
pub mod id_hash;
pub mod job;
pub mod memory;
pub mod metrics;
pub mod mirror;
pub mod net;
pub mod page_cache;
pub mod progress;
pub mod protocol;
pub mod rate;
pub mod schedule;
pub mod server;
pub mod session;
pub mod shrink;
pub mod standby;
pub mod state_times;
pub mod telemetry;
pub mod tube;
pub mod wal;
