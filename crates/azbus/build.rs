//! Embeds a Windows version resource in `azbus.exe`, so code signing and
//! Windows security tools can read the product name, publisher and version.
//! Other targets build unchanged.

use std::io;

const PRODUCT_NAME: &str = "Azbus";
const BINARY: &str = "azbus";
const LICENSE: &str = include_str!("LICENSE-MIT");

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=LICENSE-MIT");
    let target_os = std::env::var_os("CARGO_CFG_TARGET_OS");
    if target_os.is_none_or(|os| os != "windows") {
        return Ok(());
    }
    let copyright = LICENSE
        .lines()
        .find(|line| line.starts_with("Copyright (c) "))
        .ok_or_else(|| io::Error::other("LICENSE-MIT has no copyright line"))?;
    let holder = copyright
        .trim_start_matches("Copyright (c) ")
        .split_once(' ')
        .map(|(_year, holder)| holder)
        .ok_or_else(|| io::Error::other("the LICENSE-MIT copyright line has no holder"))?;
    // The numeric FILEVERSION and PRODUCTVERSION also come from CARGO_PKG_VERSION.
    winresource::WindowsResource::new()
        .set("ProductName", PRODUCT_NAME)
        .set("ProductVersion", env!("CARGO_PKG_VERSION"))
        .set("FileVersion", env!("CARGO_PKG_VERSION"))
        .set("FileDescription", env!("CARGO_PKG_DESCRIPTION"))
        .set("CompanyName", holder)
        .set("LegalCopyright", copyright)
        .set("InternalName", BINARY)
        .set("OriginalFilename", &format!("{BINARY}.exe"))
        .compile_for(BINARY)
}
