use super::matching::Direction;

#[derive(Debug, Clone, PartialEq)]
pub struct ActionPattern {
    pub from_alias: String,
    pub edge: String,
    pub direction: Direction,
    pub to_alias: String,
}

impl ActionPattern {
    /// Maps this action's (from, to) values to the RELATE's own (in, out)
    /// order: unchanged when written `from->edge->to` (`Direction::Right`),
    /// swapped when written `from<-edge<-to` (`Direction::Left`) so the
    /// created edge points the way the arrow visually indicates.
    ///
    /// Self-inverse: applying it to a stored edge's (in, out) recovers the
    /// original (from, to) pair, which is what the final report's read-back
    /// dedup (`sweep.rs`) relies on to reconstruct the same key the write
    /// path used.
    pub fn relate_endpoints<T>(&self, from: T, to: T) -> (T, T) {
        match self.direction {
            Direction::Right => (from, to),
            Direction::Left => (to, from),
        }
    }
}
