use super::compiler::PatternCompiler;
use std::collections::HashMap;

impl PatternCompiler {
    pub(crate) fn compile_action_query(&self) -> String {
        let alias_map: HashMap<_, _> = self
            .edge_patterns
            .iter()
            .flat_map(|ep| [&ep.v1_alias_info.alias, &ep.v2_alias_info.alias])
            .flatten()
            .map(|a| (a.clone(), format!("$alias_{a}")))
            .collect();
        self.compile_action(&alias_map)
    }

    pub fn action_tables(&self) -> Vec<String> {
        self.actions.iter().map(|a| a.edge.clone()).collect()
    }

    pub(crate) fn output_select_clause(&self) -> String {
        let exprs = self.output_select_expr();
        if exprs.is_empty() {
            "*".to_string()
        } else {
            exprs.join(", ")
        }
    }

    pub fn output_select_expr(&self) -> Vec<String> {
        self.outputs
            .iter()
            .flat_map(|o| {
                o.fields.iter().map(|(field, rename)| {
                    if field == "id" {
                        format!("<string>{rename} as {rename}")
                    } else {
                        rename.clone()
                    }
                })
            })
            .collect()
    }

    pub(crate) fn compile_content(
        &self,
        alias_map: &HashMap<String, String>,
    ) -> (Vec<String>, String) {
        if self.outputs.is_empty() {
            return (vec![], String::new());
        }

        let mut let_lines = Vec::new();
        let mut content_fields = Vec::new();

        for output in &self.outputs {
            let alias_var = alias_map
                .get(&output.alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in output", output.alias));

            let fetch_fields: Vec<&str> = output
                .fields
                .iter()
                .filter(|(f, _)| f != "id")
                .map(|(f, _)| f.as_str())
                .collect();

            if !fetch_fields.is_empty() {
                let data_var = format!("$data_{}", output.alias);
                let_lines.push(format!(
                    "LET {data_var} = (SELECT {} FROM ONLY {alias_var})",
                    fetch_fields.join(", ")
                ));
                for (field, rename) in &output.fields {
                    content_fields.push(if field == "id" {
                        format!("{rename}: {alias_var}")
                    } else {
                        format!("{rename}: {data_var}.{field}")
                    });
                }
            } else {
                for (_, rename) in &output.fields {
                    content_fields.push(format!("{rename}: {alias_var}"));
                }
            }
        }

        (
            let_lines,
            format!(" CONTENT {{ {} }}", content_fields.join(", ")),
        )
    }

    fn compile_action(&self, alias_map: &HashMap<String, String>) -> String {
        let (content_lets, content) = self.compile_content(alias_map);
        let mut lines = content_lets;
        for action in &self.actions {
            let from_val = alias_map
                .get(&action.from_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.from_alias));
            let to_val = alias_map
                .get(&action.to_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.to_alias));
            lines.push(format!(
                "RELATE {from_val}->{edge}:[{from_val}, {to_val}]->{to_val}{content}",
                edge = action.edge,
            ));
        }
        lines.join(";\n        ")
    }
}
