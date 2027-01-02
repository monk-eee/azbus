//! `azbus.exe` carries the Windows version resource that code signing and
//! Windows security tools read. Its versions come from the crate version and its
//! publisher from the license.

use std::error::Error;
use std::fs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const LICENSE: &str = include_str!("../../LICENSE-MIT");
/// `VS_FIXEDFILEINFO.dwSignature`.
const FIXED_SIGNATURE: [u8; 4] = 0xFEEF_04BD_u32.to_le_bytes();

fn utf16z(text: &str) -> Vec<u8> {
    text.encode_utf16()
        .chain([0])
        .flat_map(u16::to_le_bytes)
        .collect()
}

fn u16_at(bytes: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        bytes.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn u32_at(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    haystack
        .get(from..)?
        .windows(needle.len())
        .position(|window| window == needle)
        .map(|position| from + position)
}

/// The `VS_VERSIONINFO` block: `wLength`, `wValueLength` and `wType`, then its
/// key. Every block inside starts on a 32-bit boundary.
fn version_resource(image: &[u8]) -> Option<&[u8]> {
    let key = find(image, &utf16z("VS_VERSION_INFO"), 0)?;
    let start = key.checked_sub(6)?;
    let length = usize::from(u16_at(image, start)?);
    image.get(start..start + length)
}

/// The value of a text `String` entry in the `StringFileInfo` table.
fn string_value(resource: &[u8], key: &str) -> Option<String> {
    let key = utf16z(key);
    let mut from = 0;
    while let Some(at) = find(resource, &key, from) {
        from = at + 1;
        let value_units = usize::from(u16_at(resource, at.checked_sub(4)?)?);
        let is_text = u16_at(resource, at - 2)? == 1;
        if !is_text || value_units == 0 {
            continue;
        }
        let value_start = (at + key.len()).next_multiple_of(4);
        let units: Vec<u16> = resource
            .get(value_start..value_start + 2 * value_units)?
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u16::from_le_bytes(*pair))
            .collect();
        return String::from_utf16(units.strip_suffix(&[0])?).ok();
    }
    None
}

/// `dwFileVersionMS`, `dwFileVersionLS`, `dwProductVersionMS` and
/// `dwProductVersionLS` from `VS_FIXEDFILEINFO`.
fn fixed_versions(resource: &[u8]) -> Option<[u32; 4]> {
    let at = find(resource, &FIXED_SIGNATURE, 0)?;
    Some([
        u32_at(resource, at + 8)?,
        u32_at(resource, at + 12)?,
        u32_at(resource, at + 16)?,
        u32_at(resource, at + 20)?,
    ])
}

#[test]
fn executable_carries_the_version_resource() -> TestResult {
    let image = fs::read(env!("CARGO_BIN_EXE_azbus"))?;
    let resource = version_resource(&image).ok_or("azbus.exe has no version resource")?;
    let version = env!("CARGO_PKG_VERSION");
    let copyright = LICENSE
        .lines()
        .find(|line| line.starts_with("Copyright (c) "))
        .ok_or("LICENSE-MIT has no copyright line")?;
    let (_year, holder) = copyright
        .trim_start_matches("Copyright (c) ")
        .split_once(' ')
        .ok_or("the LICENSE-MIT copyright line has no holder")?;
    for (key, expected) in [
        ("ProductName", "Azbus"),
        ("ProductVersion", version),
        ("FileVersion", version),
        ("FileDescription", env!("CARGO_PKG_DESCRIPTION")),
        ("CompanyName", holder),
        ("LegalCopyright", copyright),
        ("InternalName", "azbus"),
        ("OriginalFilename", "azbus.exe"),
    ] {
        assert_eq!(
            string_value(resource, key).as_deref(),
            Some(expected),
            "{key}"
        );
    }

    let major: u32 = env!("CARGO_PKG_VERSION_MAJOR").parse()?;
    let minor: u32 = env!("CARGO_PKG_VERSION_MINOR").parse()?;
    let patch: u32 = env!("CARGO_PKG_VERSION_PATCH").parse()?;
    let most = (major << 16) | minor;
    let least = patch << 16;
    assert_eq!(fixed_versions(resource), Some([most, least, most, least]));
    Ok(())
}
