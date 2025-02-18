use regex::Regex;

pub fn get_relations(input: String, regex: Regex) -> Result<Vec<String>, String> {
    let parts: Vec<String> = regex
        .captures_iter(&input)
        .map(|c| c.get(0).unwrap().as_str().to_string())
        .collect();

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
