//! The story of a group: why it rebalanced, one generation at a time, and whether it is flapping. Pure: it reads what the
//! broker's ring of notes says (`ConsoleView::group_events`) and what the group page already knows, and makes the plain
//! values (`model::story`) the Story pages are written from. The words, the flapping rule and the arithmetic are here so
//! that each has a table of cases.

mod build;
mod flap;
mod words;

pub(crate) use build::{calm_of, facts_of, generations_of, view_of};
pub(crate) use words::last_clause;

#[cfg(test)]
mod tests;
