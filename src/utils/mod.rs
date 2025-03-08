use regex::Regex;
use std::sync::LazyLock;

static RE_SPLIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"->|<-").unwrap());

pub fn get_relations(input: String) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut last_end = 0;

    for mat in RE_SPLIT.find_iter(&input) {
        if last_end != mat.start() {
            parts.push(&input[last_end..mat.start()]);
        }
        parts.push(mat.as_str());
        last_end = mat.end();
    }

    if last_end < input.len() {
        parts.push(&input[last_end..]);
    }

    if parts.len() % 4 != 1 {
        return Err(format!(
            "Invalid number of elements in the input string {input}"
        ));
    }
    for i in (1..parts.len()).step_by(4) {
        if parts[i] != parts[i + 2] {
            return Err(format!(
                "Mixed direction of edges in the input string {input}"
            ));
        }
    }
    let mut relations = Vec::new();
    let mut i = 0;

    while i + 4 < parts.len() {
        relations.push(format!(
            "{}{}{}{}{}",
            parts[i],
            parts[i + 1],
            parts[i + 2],
            parts[i + 3],
            parts[i + 4]
        ));
        i += 4;
    }

    Ok(relations)
}
