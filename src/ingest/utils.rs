use regex::Regex;
use std::sync::LazyLock;

pub static RE_VERTEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*\+\s*@([^<->]*)$").unwrap());

pub static RE_EDGES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*\+\s*(.*[<->].*)$").unwrap());
