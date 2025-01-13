use regex::Regex;

lazy_static::lazy_static! {
    pub static ref re_vertex: Regex = Regex::new(r"^\s*\+\s*@([^<->]*)$").unwrap();
    pub static ref re_edges: Regex = Regex::new(r"^\s*\+\s*(.*[<->].*)$").unwrap();
    pub static ref re_filter_attribute: Regex = Regex::new(r"\.(\w+)").unwrap();
}
