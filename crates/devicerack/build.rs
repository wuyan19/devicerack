fn main() {
    let index = "../../ui-rack/dist/index.html";
    println!("cargo:rerun-if-changed={index}");
    assert!(std::path::Path::new(index).is_file(), "build the console first: npm --prefix ui-rack ci && npm --prefix ui-rack run build");
}
