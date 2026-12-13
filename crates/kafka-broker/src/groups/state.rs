//! A group's state, of every kind of group, and Kafka's word for it. DescribeGroups, ListGroups, the new protocols'
//! Describe answers and the console all say a state through [`GroupState::word`], and a word read back from an answer
//! is turned into a state by [`GroupState::parse`]: the one table of the words.

use std::fmt;

use super::State;

/// Where a group is in its life, whatever its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupState {
    /// No members.
    Empty,
    /// A classic group waiting for its members to join again.
    PreparingRebalance,
    /// A classic group whose members joined, waiting for the leader's assignment.
    CompletingRebalance,
    /// Running.
    Stable,
    /// A consumer or streams group whose targets are yet to be computed for its newest epoch.
    Assigning,
    /// A consumer or streams group with a member not yet where its target is.
    Reconciling,
    /// A streams group whose topology cannot run yet.
    NotReady,
    /// A group the API answering does not describe (DescribeGroups v6 for a group of another kind, or none).
    Dead,
}

impl GroupState {
    /// Every state, in the order above.
    pub const ALL: [Self; 8] = [
        Self::Empty,
        Self::PreparingRebalance,
        Self::CompletingRebalance,
        Self::Stable,
        Self::Assigning,
        Self::Reconciling,
        Self::NotReady,
        Self::Dead,
    ];

    /// Kafka's word for it, as the answers carry it.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
            Self::Assigning => "Assigning",
            Self::Reconciling => "Reconciling",
            Self::NotReady => "NotReady",
            Self::Dead => "Dead",
        }
    }

    /// The state a word names; `None` for a word Kafka does not use.
    #[must_use]
    pub fn parse(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|s| s.word() == word)
    }
}

impl From<State> for GroupState {
    fn from(s: State) -> Self {
        match s {
            State::Empty => Self::Empty,
            State::PreparingRebalance => Self::PreparingRebalance,
            State::CompletingRebalance => Self::CompletingRebalance,
            State::Stable => Self::Stable,
        }
    }
}

impl fmt::Display for GroupState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.word())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_word_reads_back_as_its_state() {
        for s in GroupState::ALL {
            assert_eq!(GroupState::parse(s.word()), Some(s));
        }
        assert_eq!(GroupState::parse("stable"), None);
        assert_eq!(
            GroupState::from(State::CompletingRebalance).word(),
            "CompletingRebalance"
        );
    }
}
