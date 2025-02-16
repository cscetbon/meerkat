use pest::iterators::Pair;
use pest::Parser;

#[derive(Parser)]
#[grammar = "pattern_matcher/grammar.pest"]
struct MyParser;

pub fn parse(input: &str) -> (Vec<String>, Vec<String>, Vec<String>) {
    let parse_result = MyParser::parse(Rule::input, input);
    match parse_result {
        Ok(pairs) => pairs
            .into_iter()
            .filter_map(|pair| match pair.as_rule() {
                Rule::input => Some(handle_input(pair)),
                _ => None,
            })
            .fold(
                (Vec::new(), Vec::new(), Vec::new()),
                |(mut patterns, mut actions, mut outputs), (p, a, o)| {
                    patterns.extend(p);
                    actions.extend(a);
                    outputs.extend(o);
                    (patterns, actions, outputs)
                },
            ),
        Err(e) => panic!("Error: {}", e),
    }
}

fn handle_input(pair: Pair<Rule>) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut patterns = Vec::new();
    let mut actions = Vec::new();
    let mut outputs = Vec::new();

    for inner_pair in pair.into_inner() {
        match inner_pair.as_rule() {
            Rule::pattern_lines => patterns.extend(handle_lines(inner_pair, Rule::pattern_line)),
            Rule::action_lines => actions.extend(handle_lines(inner_pair, Rule::action_line)),
            Rule::output_line => outputs.push(inner_pair.as_str().to_string()),
            _ => unreachable!(),
        }
    }

    (patterns, actions, outputs)
}

fn handle_lines(pair: Pair<Rule>, line_rule: Rule) -> Vec<String> {
    pair.into_inner()
        .filter(|inner_pair| inner_pair.as_rule() == line_rule)
        .map(|inner_pair| inner_pair.as_str().to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parser() {
        let input = r#"
        /
            u:user->has_rated->m:movie<-was_awarded<-award
            u:user->has_rated->m:movie
            + p->acted_and_directed->m
            + p->acted_and_directed->m
        / -> m as movieId, m.title as movie, p as personId, p.name as actor
        "#;

        let (patterns, actions, outputs) = parse(input);

        assert_eq!(
            patterns,
            vec![
                "u:user->has_rated->m:movie<-was_awarded<-award",
                "u:user->has_rated->m:movie",
            ]
        );
        assert_eq!(
            actions,
            ["+ p->acted_and_directed->m", "+ p->acted_and_directed->m"]
        );
        assert_eq!(
            outputs,
            vec!["m as movieId, m.title as movie, p as personId, p.name as actor"]
        );
    }
}
