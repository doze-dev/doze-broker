//! The isolation level of a read (Fetch and ListOffsets): what a consumer of that level is given.

/// The isolation level of a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    /// Everything up to the high watermark (0).
    ReadUncommitted,
    /// Up to the last stable offset, skipping what was aborted (1).
    ReadCommitted,
}

impl Isolation {
    /// The protocol's number.
    #[must_use]
    pub const fn level(self) -> i8 {
        match self {
            Self::ReadUncommitted => 0,
            Self::ReadCommitted => 1,
        }
    }

    /// The level a request's number names; `None` for a number the protocol does not have.
    #[must_use]
    pub const fn from_level(level: i8) -> Option<Self> {
        match level {
            0 => Some(Self::ReadUncommitted),
            1 => Some(Self::ReadCommitted),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_levels_are_the_protocols_numbers_and_read_back() {
        for i in [Isolation::ReadUncommitted, Isolation::ReadCommitted] {
            assert_eq!(Isolation::from_level(i.level()), Some(i));
        }
        assert_eq!(Isolation::ReadCommitted.level(), 1);
        assert_eq!(Isolation::from_level(2), None);
        assert_eq!(Isolation::from_level(-1), None);
    }
}
