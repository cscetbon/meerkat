use super::action::ActionPattern;
use super::matching::pattern_matcher::PatternMatcher;
use super::matching::types::{EdgePattern, Pattern, VertexPattern};
use super::output::OutputMapping;
use super::parser;
use crate::utils::get_relations;
use std::collections::HashSet;
use std::error::Error;
use std::hash::{Hash, Hasher};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tracing::debug;

/// Describes what triggered a `check_edge` call.
#[derive(Debug, Clone)]
pub enum TriggerContext {
    /// An edge was created or updated.
    /// before_state = None → new edge (RETURN BEFORE was null)
    /// before_state = Some → edge update (RETURN BEFORE captured old record)
    EdgeTrigger {
        before_state: Option<serde_json::Value>,
    },

    /// A vertex change caused re-evaluation of its connected edges.
    /// The edge-level staleness check is skipped entirely.
    VertexTrigger {
        #[allow(dead_code)]
        vertex_id: String,
        #[allow(dead_code)]
        before_state: Option<serde_json::Value>,
    },
}

pub struct PatternCompiler {
    pub(crate) edge_patterns: Vec<EdgePattern>,
    /// Standalone vertex-only patterns (alias not referenced by any edge pattern).
    pub(crate) vertex_patterns: Vec<VertexPattern>,
    pub(crate) actions: Vec<ActionPattern>,
    pub(crate) outputs: Vec<OutputMapping>,
    /// Deterministic hash of the pattern input string, used as the checkpoint key.
    pub(crate) pattern_hash: u64,
}

impl PatternCompiler {
    pub fn new(input: &str) -> Result<Self, Box<dyn Error>> {
        let (pattern_strs, action_strs, output_strs) = parser::parse(input)?;

        // Separate vertex-only lines (no arrows) from edge lines
        let mut vertex_only_strs = Vec::new();
        let mut edge_strs = Vec::new();
        for s in &pattern_strs {
            if s.contains("->") || s.contains("<-") {
                edge_strs.push(s.clone());
            } else {
                vertex_only_strs.push(s.clone());
            }
        }

        // Parse vertex-only lines into VertexPattern definitions
        let vertex_defs = PatternMatcher::parse_vertex_patterns(&vertex_only_strs)?;

        // Parse edge lines through get_relations → parse_patterns as before
        let mut relations = Vec::new();
        for s in &edge_strs {
            relations.extend(get_relations(s.clone())?);
        }
        let patterns = PatternMatcher::parse_patterns(&relations)?;
        let actions = PatternMatcher::parse_actions(&action_strs)?;
        let outputs = PatternMatcher::parse_outputs(&output_strs)?;
        let mut edge_patterns: Vec<EdgePattern> = patterns
            .into_iter()
            .filter_map(|p| match p {
                Pattern::Edge(ep) => Some(ep),
                _ => None,
            })
            .collect();

        // Normalization: merge vertex-only definitions into edge patterns
        let mut used_aliases = HashSet::new();
        for ep in &mut edge_patterns {
            // Check v1: if no alias (bare reference like `m` parsed as table), look up in vertex defs
            if ep.v1_alias_info.alias.is_none() {
                if let Some(vp) = vertex_defs.iter().find(|v| v.alias == ep.v1_table) {
                    ep.v1_alias_info.alias = Some(vp.alias.clone());
                    ep.v1_table = vp.table.clone();
                    if ep.v1_filter.is_none() {
                        ep.v1_filter = vp.filter.clone();
                    }
                    used_aliases.insert(vp.alias.clone());
                }
            } else if let Some(alias) = &ep.v1_alias_info.alias
                && let Some(vp) = vertex_defs.iter().find(|v| &v.alias == alias)
            {
                // v1 has explicit alias — merge filter from vertex def if available
                if ep.v1_filter.is_none() {
                    ep.v1_filter = vp.filter.clone();
                }
                used_aliases.insert(alias.clone());
            }
            // Check v2: same logic
            if ep.v2_alias_info.alias.is_none() {
                if let Some(vp) = vertex_defs.iter().find(|v| v.alias == ep.v2_table) {
                    ep.v2_alias_info.alias = Some(vp.alias.clone());
                    ep.v2_table = vp.table.clone();
                    if ep.v2_filter.is_none() {
                        ep.v2_filter = vp.filter.clone();
                    }
                    used_aliases.insert(vp.alias.clone());
                }
            } else if let Some(alias) = &ep.v2_alias_info.alias
                && let Some(vp) = vertex_defs.iter().find(|v| &v.alias == alias)
            {
                if ep.v2_filter.is_none() {
                    ep.v2_filter = vp.filter.clone();
                }
                used_aliases.insert(alias.clone());
            }
        }

        // Remaining unmerged vertex-only lines → standalone vertex patterns
        let vertex_patterns: Vec<VertexPattern> = vertex_defs
            .into_iter()
            .filter(|vp| !used_aliases.contains(&vp.alias))
            .collect();

        // Compute a deterministic hash of the trimmed input for checkpoint keying
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        input.trim().hash(&mut hasher);
        let pattern_hash = hasher.finish();

        Ok(Self {
            edge_patterns,
            vertex_patterns,
            actions,
            outputs,
            pattern_hash,
        })
    }

    pub fn compile(&self) -> Vec<String> {
        let mut stmts = Vec::new();
        for table in self.all_participating_tables() {
            stmts.push(format!(
                "DEFINE FIELD OVERWRITE created_at ON TABLE {table} VALUE $before.created_at ?? time::nano() READONLY"
            ));
            stmts.push(format!(
                "DEFINE FIELD OVERWRITE updated_at ON TABLE {table} VALUE time::nano()"
            ));
        }
        stmts
    }

    /// Returns the unique input edge table names from the pattern.
    pub fn input_edge_tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self
            .edge_patterns
            .iter()
            .filter(|ep| !ep.is_wildcard)
            .map(|ep| ep.edge.clone())
            .collect();
        tables.sort();
        tables.dedup();
        tables
    }

    /// Returns the unique vertex table names that have WHERE filters in the pattern,
    /// including standalone vertex-only patterns.
    pub fn vertex_filter_tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self
            .edge_patterns
            .iter()
            .flat_map(|ep| {
                let mut v = Vec::new();
                if ep.v1_filter.is_some() {
                    v.push(ep.v1_table.clone());
                }
                if ep.v2_filter.is_some() {
                    v.push(ep.v2_table.clone());
                }
                v
            })
            .collect();
        // Include tables from standalone vertex-only patterns
        for vp in &self.vertex_patterns {
            tables.push(vp.table.clone());
        }
        tables.sort();
        tables.dedup();
        tables
    }

    /// Returns all unique table names that participate in pattern matching.
    /// Includes input edge tables, action edge tables, and vertex tables with filters.
    pub fn all_participating_tables(&self) -> Vec<String> {
        let mut tables = self.input_edge_tables();
        tables.extend(self.action_tables());
        tables.extend(self.vertex_filter_tables());
        tables.sort();
        tables.dedup();
        tables
    }

    pub async fn execute(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        for stmt in self.compile() {
            debug!("Executing: {stmt}");
            db.query(stmt.as_str()).await?;
        }
        Ok(())
    }
}
