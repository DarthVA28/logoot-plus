// use crate::identifier::Range;
    use crate::idarena::{Identifier};

/// A compact optional node index (4 bytes instead of 16 for `Option<usize>`).
/// `u32::MAX` means no link.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Link(u32);

impl Link {
    pub const NONE: Link = Link(u32::MAX);

    #[inline(always)]
    pub fn get(self) -> Option<usize> {
        if self.0 == u32::MAX { None } else { Some(self.0 as usize) }
    }
}

impl From<Option<usize>> for Link {
    #[inline(always)]
    fn from(idx: Option<usize>) -> Self {
        match idx {
            Some(i) => {
                debug_assert!(i < u32::MAX as usize, "node index overflows Link");
                Link(i as u32)
            }
            None => Link::NONE,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Node {
    pub left: Link, 
    pub right: Link,
    pub parent: Link,
    pub list_next: Link,
    pub list_prev: Link,
    pub height: i32,
    pub size: usize,
    pub subtree_count: usize, // subtree count is the number of chars in the subtree rooted at this node
    pub block_idx: u32,
    pub creator: u32, // replica id of the creator
    pub base_id: Identifier,
    pub offset: u32, // starting offset 
    pub content: String,
}

impl Node {
    pub fn new(content: String, base_id: Identifier, offset: u32, creator: u32, block_idx: u32) -> Self {
        let size = content.len();
        Node { 
            left: Link::NONE, 
            right: Link::NONE, 
            list_next: Link::NONE,
            list_prev: Link::NONE,
            content: content, 
            height: 1, 
            size: size, 
            subtree_count: size, 
            base_id: base_id,
            offset: offset,
            creator: creator,
            block_idx: block_idx,
            parent: Link::NONE
        }
    }
}

#[cfg(test)]
mod size_tests {
    #[test]
    fn node_size() {
        println!("size_of::<Node>() = {}", std::mem::size_of::<super::Node>());
        assert!(std::mem::size_of::<super::Node>() <= 88);
    }
}
