//! Planning and running federated queries, over whatever implements the ports.

mod cache;
pub mod catalog;
pub mod engine;
pub mod estimates;
pub mod external;
mod federation;
mod filters;
mod functions;
mod memory;
pub mod native;
pub mod ports;
mod readings;
pub mod scan;
mod writes;
