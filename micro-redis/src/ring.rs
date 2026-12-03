//! Deterministic consistent-hash ring shared by cluster components.

use std::collections::{BTreeSet, HashSet};
use std::error::Error;
use std::fmt;

use xxhash_rust::xxh3::xxh3_64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingError {
    NoNodes,
    ZeroVirtualNodes,
    EmptyNode,
    DuplicateNode(String),
}

impl fmt::Display for RingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoNodes => write!(f, "the ring must contain at least one node"),
            Self::ZeroVirtualNodes => write!(f, "the virtual-node count must be greater than zero"),
            Self::EmptyNode => write!(f, "node addresses must not be empty"),
            Self::DuplicateNode(node) => write!(f, "duplicate node address: {node}"),
        }
    }
}

impl Error for RingError {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct VirtualNode {
    position: u64,
    node: String,
    index: u64,
}

/// An immutable ring. Rebuild it with the same node addresses and virtual-node
/// count on each component to obtain the same placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashRing {
    virtual_nodes: Vec<VirtualNode>,
}

impl HashRing {
    /// Builds a ring from unique, nonempty node addresses.
    pub fn new(nodes: &[String], virtual_nodes_per_node: usize) -> Result<Self, RingError> {
        if nodes.is_empty() {
            return Err(RingError::NoNodes);
        }
        if virtual_nodes_per_node == 0 {
            return Err(RingError::ZeroVirtualNodes);
        }

        let mut seen = HashSet::new();
        let mut virtual_nodes = Vec::new();
        for node in nodes {
            if node.is_empty() {
                return Err(RingError::EmptyNode);
            }
            if !seen.insert(node) {
                return Err(RingError::DuplicateNode(node.clone()));
            }
            for index in 0..virtual_nodes_per_node {
                let index = index as u64;
                let mut input = node.as_bytes().to_vec();
                input.extend_from_slice(&index.to_be_bytes());
                virtual_nodes.push(VirtualNode {
                    position: xxh3_64(&input),
                    node: node.clone(),
                    index,
                });
            }
        }
        virtual_nodes.sort_unstable();
        Ok(Self { virtual_nodes })
    }

    /// Returns the owner of the raw key bytes using xxh3-64 with seed zero.
    pub fn owner(&self, key: &[u8]) -> &str {
        self.owner_at(xxh3_64(key))
    }

    /// Returns whether an address is a member of this ring.
    pub fn contains_node(&self, address: &str) -> bool {
        self.virtual_nodes.iter().any(|vnode| vnode.node == address)
    }

    pub(crate) fn positions(&self) -> impl Iterator<Item = u64> + '_ {
        self.virtual_nodes.iter().map(|vnode| vnode.position)
    }

    pub(crate) fn configuration(&self) -> (Vec<String>, usize) {
        let nodes: BTreeSet<_> = self.virtual_nodes.iter().map(|vnode| &vnode.node).collect();
        let first = &self.virtual_nodes[0].node;
        let count = self
            .virtual_nodes
            .iter()
            .filter(|vnode| &vnode.node == first)
            .count();
        (nodes.into_iter().cloned().collect(), count)
    }

    pub(crate) fn owner_at(&self, position: u64) -> &str {
        let index = self
            .virtual_nodes
            .partition_point(|vnode| vnode.position < position);
        &self.virtual_nodes[index % self.virtual_nodes.len()].node
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(addresses: &[&str]) -> Vec<String> {
        addresses
            .iter()
            .map(|address| (*address).to_owned())
            .collect()
    }

    #[test]
    fn rejects_invalid_rings() {
        assert!(matches!(HashRing::new(&[], 1), Err(RingError::NoNodes)));
        assert!(matches!(
            HashRing::new(&nodes(&["a"]), 0),
            Err(RingError::ZeroVirtualNodes)
        ));
        assert!(matches!(
            HashRing::new(&nodes(&[""]), 1),
            Err(RingError::EmptyNode)
        ));
        assert!(matches!(
            HashRing::new(&nodes(&["a", "a"]), 1),
            Err(RingError::DuplicateNode(node)) if node == "a"
        ));
    }

    #[test]
    fn chooses_clockwise_owner_and_wraps() {
        let ring = HashRing {
            virtual_nodes: vec![
                VirtualNode {
                    position: 10,
                    node: "a".into(),
                    index: 0,
                },
                VirtualNode {
                    position: 20,
                    node: "b".into(),
                    index: 0,
                },
            ],
        };
        assert_eq!(ring.owner_at(0), "a");
        assert_eq!(ring.owner_at(10), "a");
        assert_eq!(ring.owner_at(11), "b");
        assert_eq!(ring.owner_at(20), "b");
        assert_eq!(ring.owner_at(21), "a");
    }

    #[test]
    fn same_members_in_any_order_have_the_same_owners() {
        let first = HashRing::new(&nodes(&["a", "b", "c"]), 100).unwrap();
        let second = HashRing::new(&nodes(&["c", "a", "b"]), 100).unwrap();
        for key in [b"hello".as_slice(), b"\0\xff", b""] {
            assert_eq!(first.owner(key), second.owner(key));
        }
        assert_eq!(xxh3_64(b"hello"), 0x9555_e855_5c62_dcfd);
        assert_eq!(first.owner(b"hello"), first.owner_at(0x9555_e855_5c62_dcfd));
    }

    #[test]
    fn adding_or_removing_a_node_only_moves_its_keys() {
        let before = HashRing::new(&nodes(&["a", "b", "c"]), 100).unwrap();
        let after = HashRing::new(&nodes(&["a", "b", "c", "d"]), 100).unwrap();
        let mut moved = 0;
        for i in 0..10_000 {
            let key = i.to_string();
            let old = before.owner(key.as_bytes());
            let new = after.owner(key.as_bytes());
            if old != new {
                assert_eq!(new, "d");
                moved += 1;
            }
        }
        assert!(moved > 0);
    }

    #[test]
    fn routing_intervals_respect_vnode_collisions_and_wraparound() {
        use crate::routing::EffectiveRouting;

        let vnode = |position, node: &str| VirtualNode {
            position,
            node: node.to_owned(),
            index: 0,
        };
        let old = HashRing {
            virtual_nodes: vec![vnode(10, "b"), vnode(20, "z")],
        };
        let desired = HashRing {
            virtual_nodes: vec![vnode(10, "a"), vnode(10, "b"), vnode(20, "z")],
        };
        let mut view = EffectiveRouting::new(0, old, &desired).unwrap();
        assert_eq!(view.intervals().len(), 1);
        assert_eq!(view.intervals()[0].start_exclusive, 20);
        assert_eq!(view.intervals()[0].end_inclusive, 10);
        view.mark_transferred(0).unwrap();
        for position in [0, 10, 21, u64::MAX] {
            assert_eq!(view.owner_at(position), "a");
            assert_eq!(desired.owner_at(position), "a");
        }
        assert_eq!(view.owner_at(11), "z");
        assert_eq!(view.owner_at(20), "z");
        assert_eq!(desired.owner_at(11), "z");
        assert_eq!(desired.owner_at(20), "z");
        for position in [0, 10, 11, 20, 21, u64::MAX] {
            assert_eq!(
                view.owner(&position.to_be_bytes()),
                desired.owner(&position.to_be_bytes())
            );
        }
    }

    #[test]
    fn routing_single_boundary_can_transfer_the_whole_ring() {
        use crate::routing::EffectiveRouting;

        let node = |name: &str| HashRing {
            virtual_nodes: vec![VirtualNode {
                position: 10,
                node: name.to_owned(),
                index: 0,
            }],
        };
        let mut view = EffectiveRouting::new(0, node("a"), &node("b")).unwrap();
        assert_eq!(view.intervals().len(), 1);
        for position in [0, 10, 11, u64::MAX] {
            assert!(view.intervals()[0].contains(position));
        }
        assert_eq!(view.owner(b"key"), "a");
        view.mark_transferred(0).unwrap();
        assert_eq!(view.owner(b"key"), "b");
    }
}
