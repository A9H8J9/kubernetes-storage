//! Generated protobuf and gRPC bindings.
//!
//! `ksp` is the internal platform protocol. `csi` is the upstream
//! Container Storage Interface v1.9 specification.

pub mod ksp {
    tonic::include_proto!("ksp.v1");
}

pub mod csi {
    tonic::include_proto!("csi.v1");
}
