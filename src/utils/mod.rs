use encoding_rs::UTF_8;

pub fn remove_bom_with_encoding_rs(s: &str) -> String {
    // Attempt to decode the string, which will handle BOM detection and removal.
    let (result, _, _) = UTF_8.decode(s.as_bytes());

    // Return the result as a String
    result.into_owned()
}
