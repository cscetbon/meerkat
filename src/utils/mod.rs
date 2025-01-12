use encoding_rs::UTF_8;

pub fn remove_bom_with_encoding_rs(s: &str) -> String {
    // Decode s which will handle BOM detection and removal.
    UTF_8.decode(s.as_bytes()).0.into_owned()
}
