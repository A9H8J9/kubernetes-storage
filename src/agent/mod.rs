//! Node agent: discovery reporting, pool management and replica execution.

pub mod api;
pub mod auth;
pub mod service;

pub use api::{AgentApi, GrpcAgentClient, InProcessAgent, TOKEN_HEADER};
pub use auth::{Authorizer, Operation};
pub use service::{AgentService, serve_agent};
