use super::action::ActionPattern;
use super::matching::pattern_parser::{parse_actions, parse_outputs, parse_patterns, parse_vertex_patterns};
use super::matching::types::{AliasInfo, EdgePattern, VertexPattern};
use super::output::OutputMapping;
use super::parser;
use crate::utils::get_relations;
use std::collections::HashSet;
use crate::utils::BoxError;
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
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
    VertexTrigger,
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

/// Merges a vertex-only definition into one endpoint (v1 or v2) of an edge pattern.
///
/// If the endpoint has no alias (a bare table reference like `m`), looks up the
/// vertex def by table name and adopts its alias, table, and (if unset) filter.
/// If the endpoint already has an explicit alias, looks up the vertex def by
/// alias and adopts only its filter (if the endpoint's filter is unset).
/// Either way, records the adopted alias into `used_aliases`.
fn merge_vertex_def(
    alias_info: &mut AliasInfo,
    table: &mut String,
    filter: &mut Option<String>,
    vertex_defs: &[VertexPattern],
    used_aliases: &mut HashSet<String>,
) {
    if alias_info.alias.is_none()
        && let Some(vp) = vertex_defs.iter().find(|v| v.alias == *table)
    {
        alias_info.alias = Some(vp.alias.clone());
        *table = vp.table.clone();
        if filter.is_none() {
            *filter = vp.filter.clone();
        }
        used_aliases.insert(vp.alias.clone());
    } else if let Some(alias) = &alias_info.alias
        && let Some(vp) = vertex_defs.iter().find(|v| &v.alias == alias)
    {
        if filter.is_none() {
            *filter = vp.filter.clone();
        }
        used_aliases.insert(alias.clone());
    }
}

impl PatternCompiler {
    pub fn new(input: &str) -> Result<Self, BoxError> {
        let (pattern_strs, action_strs, output_strs) = parser::parse(input)?;

        // Separate vertex-only lines (no arrows) from edge lines
        let (edge_strs, vertex_only_strs): (Vec<_>, Vec<_>) = pattern_strs
            .into_iter()
            .partition(|s| s.contains("->") || s.contains("<-"));

        // Parse vertex-only lines into VertexPattern definitions
        let vertex_defs = parse_vertex_patterns(&vertex_only_strs)?;

        // Parse edge lines through get_relations → parse_patterns as before
        let mut relations = Vec::new();
        for s in &edge_strs {
            relations.extend(get_relations(s)?);
        }
        let mut edge_patterns: Vec<EdgePattern> = parse_patterns(&relations)?;
        let actions = parse_actions(&action_strs)?;
        let outputs = parse_outputs(&output_strs)?;

        // Normalization: merge vertex-only definitions into edge patterns
        let mut used_aliases = HashSet::new();
        for ep in &mut edge_patterns {
            merge_vertex_def(
                &mut ep.v1_alias_info,
                &mut ep.v1_table,
                &mut ep.v1_filter,
                &vertex_defs,
                &mut used_aliases,
            );
            merge_vertex_def(
                &mut ep.v2_alias_info,
                &mut ep.v2_table,
                &mut ep.v2_filter,
                &vertex_defs,
                &mut used_aliases,
            );
        }

        // Remaining unmerged vertex-only lines → standalone vertex patterns
        let vertex_patterns: Vec<VertexPattern> = vertex_defs
            .into_iter()
            .filter(|vp| !used_aliases.contains(&vp.alias))
            .collect();

        // Compute a deterministic hash of the trimmed input for checkpoint keying.
        // `DefaultHasher` (unlike `RandomState`) is unkeyed, so this is stable
        // across runs — required, since checkpoints persist in the DB.
        let pattern_hash = BuildHasherDefault::<DefaultHasher>::default().hash_one(input.trim());

        Ok(Self {
            edge_patterns,
            vertex_patterns,
            actions,
            outputs,
            pattern_hash,
        })
    }

    pub fn compile(&self) -> Vec<String> {
        self.all_participating_tables()
            .into_iter()
            .flat_map(|table| {
                [
                    format!(
                        "DEFINE FIELD OVERWRITE created_at ON TABLE {table} VALUE $before.created_at ?? time::nano() READONLY"
                    ),
                    format!("DEFINE FIELD OVERWRITE updated_at ON TABLE {table} VALUE time::nano()"),
                ]
            })
            .collect()
    }

    /// Returns the unique input edge table names from the pattern, including
    /// every alternative for a `(a, b, ...)` multi-type edge pattern.
    pub fn input_edge_tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self
            .edge_patterns
            .iter()
            .filter(|ep| !ep.is_wildcard)
            .flat_map(|ep| ep.edge_alternatives.clone())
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
                [(&ep.v1_filter, &ep.v1_table), (&ep.v2_filter, &ep.v2_table)]
                    .into_iter()
                    .filter_map(|(filter, table)| filter.as_ref().map(|_| table.clone()))
            })
            // Include tables from standalone vertex-only patterns
            .chain(self.vertex_patterns.iter().map(|vp| vp.table.clone()))
            .collect();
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

    pub async fn execute(&self, db: &Surreal<Any>) -> Result<(), BoxError> {
        let stmts = self.compile();
        if stmts.is_empty() {
            return Ok(());
        }
        let batch = stmts.join(";\n");
        debug!("Executing: {batch}");
        crate::metrics::record_query();
        db.query(batch).await?;
        Ok(())
    }
}
