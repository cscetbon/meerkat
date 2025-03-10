use super::matching::Direction;

#[derive(Debug, Clone, PartialEq)]
pub struct ActionPattern {
    pub from_alias: String,
    pub edge: String,
    pub direction: Direction,
    pub to_alias: String,
}
