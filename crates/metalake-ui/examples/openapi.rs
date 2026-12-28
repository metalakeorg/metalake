fn main() -> std::io::Result<()> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("web/openapi.json");
    std::fs::write(&path, metalake_ui::api::openapi())?;
    eprintln!("written: {}", path.display());
    Ok(())
}
