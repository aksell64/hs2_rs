use crate::types::View;
use codec::{Decode, Encode};
use crate::types::crypto::{Hashable, WISH_TAG};

#[derive(Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub struct Wish {
    pub view: View,
}

impl Hashable for Wish {
    const TAG: u8 = WISH_TAG;
}
