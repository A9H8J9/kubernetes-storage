use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?);

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path(out_dir.join("ksp_descriptor.bin"))
        .compile_protos(&["proto/ksp.proto", "proto/csi.proto"], &["proto"])?;

    println!("cargo:rerun-if-changed=proto/ksp.proto");
    println!("cargo:rerun-if-changed=proto/csi.proto");
    Ok(())
}
