use crate::dotstore::{Dot};

use crate::idarena::{IdArena, Identifier};
// use crate::identifier::Identifier;

#[derive(Copy, Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum OperationType {
    Insert,
    Delete
}   

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delta { 
    pub op_type: OperationType,
    pub ids: smallvec::SmallVec<[(Dot, Identifier, u32, u32); 2]>,
    pub origin_left: Option<Dot>,
    pub payload: Option<String>,
    pub site: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[repr(C)]
pub struct WireDelta {
    pub op_type: OperationType,
    pub ids: Vec<(Dot, Vec<u32>, u32, u32)>,
    pub origin_left: Option<Dot>,
    pub payload: Option<String>,
    pub site: u32,
}

impl Delta {
    pub fn into_wire(self, arena: &IdArena) -> WireDelta {
        // Deletes are resolved by dot through the DotIndex; the receiver never reads their
        // identifier, so don't copy it.
        let is_delete = self.op_type == OperationType::Delete;
        WireDelta {
            op_type: self.op_type,
            ids: self.ids.iter()
                .map(|(dot, id, lo, hi)| (*dot, if is_delete { Vec::new() } else { arena.get_slice_unchecked(*id).to_vec() }, *lo, *hi))
                .collect(),
            origin_left: self.origin_left,
            payload: self.payload,
            site: self.site,
        }
    }

    pub fn to_wire(&self, arena: &IdArena) -> WireDelta {
        WireDelta {
            op_type: self.op_type,
            ids: self.ids.iter()
                .map(|(dot, id, lo, hi)| (dot.clone(), arena.get_slice_unchecked(*id).to_vec(), *lo, *hi))
                .collect(),
            origin_left: self.origin_left,
            payload: self.payload.clone(),
            site: self.site,
        }
    }
}