//! What the console knows of topic configs that is not a page: when a change counts at the broker ([`effects`]), and how a
//! refused value is read to try the values that might pass (`pass`).

pub mod effects;
pub(crate) mod pass;
