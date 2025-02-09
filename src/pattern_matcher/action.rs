use super::pattern::Direction;

#[derive(Debug, Clone)]
pub struct ActionPattern {
    pub from_alias: String,
    pub edge: String,
    pub direction: Direction,
    pub to_alias: String,
}
