//! Window layouts shared by the native mux and Nekox.

use std::borrow::Borrow;

use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// Maximum number of splits from the root to any leaf. A lone pane has depth zero.
pub const MAX_SPLIT_DEPTH: usize = 16;
pub const MAX_SPLIT_LEAVES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum LayoutError {
    #[error("duplicate pane ID in split tree")]
    DuplicatePaneId,
    #[error("focused pane is missing from split tree")]
    MissingFocusedPane,
    #[error("split tree exceeds depth {MAX_SPLIT_DEPTH}")]
    TooDeep,
    #[error("split tree exceeds {MAX_SPLIT_LEAVES} leaves")]
    TooManyLeaves,
    #[error("layout would give a pane zero width or height")]
    EmptyPane,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SplitAxis {
    /// First child on the left, second on the right.
    Horizontal,
    /// First child above, second below.
    Vertical,
}

/// Position and size in terminal cells, relative to the window's top left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneRect {
    pub pane_id: String,
    pub x: u16,
    pub y: u16,
    pub width: u16,
    pub height: u16,
}

// Apply the same bounds to local edits, persisted layouts and outgoing snapshots.
mod ratio {
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn clamp(value: f64) -> f64 {
        if value.is_nan() {
            0.5
        } else {
            value.clamp(0.15, 0.85)
        }
    }

    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f64(clamp(*value))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        f64::deserialize(deserializer).map(clamp)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SplitNode<T = String> {
    Leaf {
        pane_id: T,
    },
    Split {
        axis: SplitAxis,
        #[serde(with = "ratio")]
        ratio: f64,
        first: Box<Self>,
        second: Box<Self>,
    },
}

impl<T: Eq> SplitNode<T> {
    fn validate<'a>(&'a self, depth: usize, ids: &mut Vec<&'a T>) -> Result<(), LayoutError> {
        if depth > MAX_SPLIT_DEPTH {
            return Err(LayoutError::TooDeep);
        }
        match self {
            Self::Leaf { pane_id } => {
                if ids.len() == MAX_SPLIT_LEAVES {
                    return Err(LayoutError::TooManyLeaves);
                }
                if ids.contains(&pane_id) {
                    return Err(LayoutError::DuplicatePaneId);
                }
                ids.push(pane_id);
                Ok(())
            }
            Self::Split { first, second, .. } => {
                first.validate(depth + 1, ids)?;
                second.validate(depth + 1, ids)
            }
        }
    }
}

impl<T: Clone + Eq> SplitNode<T> {
    fn collect_ids(&self, ids: &mut Vec<T>) {
        match self {
            Self::Leaf { pane_id } => ids.push(pane_id.clone()),
            Self::Split { first, second, .. } => {
                first.collect_ids(ids);
                second.collect_ids(ids);
            }
        }
    }

    fn find<Q: Eq + ?Sized>(&self, id: &Q) -> Option<&T>
    where
        T: Borrow<Q>,
    {
        match self {
            Self::Leaf { pane_id } => (pane_id.borrow() == id).then_some(pane_id),
            Self::Split { first, second, .. } => first.find(id).or_else(|| second.find(id)),
        }
    }

    fn split<Q: Eq + ?Sized>(
        &mut self,
        target: &Q,
        new_id: &T,
        axis: SplitAxis,
        ratio: f64,
        depth: usize,
    ) -> bool
    where
        T: Borrow<Q>,
    {
        if depth == MAX_SPLIT_DEPTH {
            return false;
        }
        match self {
            Self::Leaf { pane_id } if T::borrow(pane_id) == target => {
                *self = Self::Split {
                    axis,
                    ratio: ratio::clamp(ratio),
                    first: Box::new(self.clone()),
                    second: Box::new(Self::Leaf {
                        pane_id: new_id.clone(),
                    }),
                };
                true
            }
            Self::Leaf { .. } => false,
            Self::Split { first, second, .. } => {
                first.split(target, new_id, axis, ratio, depth + 1)
                    || second.split(target, new_id, axis, ratio, depth + 1)
            }
        }
    }

    fn remove<Q: Eq + ?Sized>(&mut self, id: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        let Self::Split { first, second, .. } = self else {
            return false;
        };
        // Promote the surviving subtree. Only the discarded leaf needs cloning.
        let (removed, survivor) = match (&**first, &**second) {
            (Self::Leaf { pane_id }, _) if pane_id.borrow() == id => (pane_id, second),
            (_, Self::Leaf { pane_id }) if pane_id.borrow() == id => (pane_id, first),
            _ => return first.remove(id) || second.remove(id),
        };
        *self = std::mem::replace(
            survivor.as_mut(),
            Self::Leaf {
                pane_id: removed.clone(),
            },
        );
        true
    }

    fn first_id(&self) -> &T {
        match self {
            Self::Leaf { pane_id } => pane_id,
            Self::Split { first, .. } => first.first_id(),
        }
    }

    /// Keep only leaves matching `keep`, collapsing single-child splits.
    pub fn prune(&self, keep: &impl Fn(&T) -> bool) -> Option<Self> {
        match self {
            Self::Leaf { pane_id } => keep(pane_id).then(|| Self::Leaf {
                pane_id: pane_id.clone(),
            }),
            Self::Split {
                axis,
                ratio,
                first,
                second,
            } => match (first.prune(keep), second.prune(keep)) {
                (Some(a), Some(b)) => Some(Self::Split {
                    axis: *axis,
                    ratio: *ratio,
                    first: Box::new(a),
                    second: Box::new(b),
                }),
                (Some(only), None) | (None, Some(only)) => Some(only),
                (None, None) => None,
            },
        }
    }
}

/// A nonempty window. The last pane is closed by closing the window.
#[derive(Debug, Clone, PartialEq)]
pub struct SplitTree<T = String> {
    pub root: SplitNode<T>,
    pub focused_pane_id: T,
}

impl<T: Eq> SplitTree<T> {
    fn checked_ids(&self) -> Result<Vec<&T>, LayoutError> {
        let mut ids = Vec::new();
        self.root.validate(0, &mut ids)?;
        if !ids.contains(&&self.focused_pane_id) {
            return Err(LayoutError::MissingFocusedPane);
        }
        Ok(ids)
    }

    /// Validate the tree independently of the available window size.
    pub fn validate(&self) -> Result<(), LayoutError> {
        self.checked_ids().map(|_| ())
    }
}

impl<T: Serialize + Eq> Serialize for SplitTree<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate().map_err(serde::ser::Error::custom)?;
        let mut tree = serializer.serialize_struct("SplitTree", 2)?;
        tree.serialize_field("root", &self.root)?;
        tree.serialize_field("focusedPaneId", &self.focused_pane_id)?;
        tree.end()
    }
}

impl<'de, T: Deserialize<'de> + Eq> Deserialize<'de> for SplitTree<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct WireTree<T> {
            root: SplitNode<T>,
            focused_pane_id: T,
        }

        let wire = WireTree::deserialize(deserializer)?;
        let tree = Self {
            root: wire.root,
            focused_pane_id: wire.focused_pane_id,
        };
        tree.validate().map_err(serde::de::Error::custom)?;
        Ok(tree)
    }
}

impl<T: Clone + Eq> SplitTree<T> {
    pub fn new(pane_id: T) -> Self {
        Self {
            root: SplitNode::Leaf {
                pane_id: pane_id.clone(),
            },
            focused_pane_id: pane_id,
        }
    }

    /// Pane IDs in layout order (first child before second child).
    pub fn pane_ids(&self) -> Vec<T> {
        let mut ids = Vec::new();
        self.root.collect_ids(&mut ids);
        ids
    }

    pub fn contains<Q: Eq + ?Sized>(&self, id: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        self.root.find(id).is_some()
    }

    /// Split a leaf and focus the new pane. Invalid edits leave the tree intact.
    pub fn split<Q: Eq + ?Sized>(
        &mut self,
        target: &Q,
        new_id: T,
        axis: SplitAxis,
        ratio: f64,
    ) -> bool
    where
        T: Borrow<Q>,
    {
        let Ok(ids) = self.checked_ids() else {
            return false;
        };
        if ids.len() == MAX_SPLIT_LEAVES
            || ids.contains(&&new_id)
            || !self.root.split(target, &new_id, axis, ratio, 0)
        {
            return false;
        }
        self.focused_pane_id = new_id;
        true
    }

    /// Preserve focus when possible, otherwise focus the first surviving leaf.
    pub fn remove<Q: Eq + ?Sized>(&mut self, id: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        if self.validate().is_err() || !self.root.remove(id) {
            return false;
        }
        if !self.contains::<T>(&self.focused_pane_id) {
            self.focused_pane_id = self.root.first_id().clone();
        }
        true
    }

    pub fn focus<Q: Eq + ?Sized>(&mut self, id: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        if self.validate().is_err() {
            return false;
        }
        let Some(pane_id) = self.root.find(id) else {
            return false;
        };
        self.focused_pane_id = pane_id.clone();
        true
    }

    /// Keep only leaves matching `keep`, collapsing single-child splits and
    /// preserving focus when the focused leaf survives.
    pub fn prune(&self, keep: &impl Fn(&T) -> bool) -> Option<Self> {
        let root = self.root.prune(keep)?;
        let focused_pane_id = if root.find(&self.focused_pane_id).is_some() {
            self.focused_pane_id.clone()
        } else {
            root.first_id().clone()
        };
        Some(Self {
            root,
            focused_pane_id,
        })
    }
}

impl SplitTree<String> {
    /// Tile the window in pane order without reserving separator cells.
    /// Round the first child's extent to the nearest cell (ties up), then
    /// clamp it to fit both subtrees. The second child takes the remainder.
    pub fn compute_rects(&self, width: u16, height: u16) -> Result<Vec<PaneRect>, LayoutError> {
        let mut rects = Vec::with_capacity(self.checked_ids()?.len());
        self.root.append_rects(0, 0, width, height, &mut rects)?;
        Ok(rects)
    }
}

impl SplitNode<String> {
    // A validated subtree needs at most MAX_SPLIT_LEAVES cells on either axis.
    fn min_extent(&self, axis: SplitAxis) -> u16 {
        match self {
            Self::Leaf { .. } => 1,
            Self::Split {
                axis: split_axis,
                first,
                second,
                ..
            } => {
                let a = first.min_extent(axis);
                let b = second.min_extent(axis);
                if *split_axis == axis { a + b } else { a.max(b) }
            }
        }
    }

    fn append_rects(
        &self,
        x: u16,
        y: u16,
        width: u16,
        height: u16,
        rects: &mut Vec<PaneRect>,
    ) -> Result<(), LayoutError> {
        if width == 0 || height == 0 {
            return Err(LayoutError::EmptyPane);
        }
        match self {
            Self::Leaf { pane_id } => rects.push(PaneRect {
                pane_id: pane_id.clone(),
                x,
                y,
                width,
                height,
            }),
            Self::Split {
                axis,
                ratio,
                first,
                second,
            } => {
                let cells = match axis {
                    SplitAxis::Horizontal => width,
                    SplitAxis::Vertical => height,
                };
                let min_first = first.min_extent(*axis);
                let min_second = second.min_extent(*axis);
                if cells < min_first + min_second {
                    return Err(LayoutError::EmptyPane);
                }
                let rounded = (f64::from(cells) * ratio::clamp(*ratio)).round() as u16;
                let extent = rounded.clamp(min_first, cells - min_second);
                match axis {
                    SplitAxis::Horizontal => {
                        first.append_rects(x, y, extent, height, rects)?;
                        second.append_rects(x + extent, y, width - extent, height, rects)?;
                    }
                    SplitAxis::Vertical => {
                        first.append_rects(x, y, width, extent, rects)?;
                        second.append_rects(x, y + extent, width, height - extent, rects)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json, to_value};

    #[test]
    fn layout_snapshot_and_ratio_bounds() {
        let mut tree = SplitTree::new("a".to_owned());
        assert!(tree.split("a", "b".to_owned(), SplitAxis::Horizontal, -1.0));
        let snapshot = json!({
            "root": {
                "kind": "split", "axis": "horizontal", "ratio": 0.15,
                "first": {"kind": "leaf", "paneId": "a"},
                "second": {"kind": "leaf", "paneId": "b"}
            },
            "focusedPaneId": "b"
        });
        assert_eq!(to_value(&tree).unwrap(), snapshot);
        assert_eq!(from_value::<SplitTree>(snapshot.clone()).unwrap(), tree);
        let mut incoming = snapshot;
        incoming["root"]["ratio"] = json!(2.0);
        let mut decoded: SplitTree = from_value(incoming).unwrap();
        let SplitNode::Split { ratio, .. } = &mut decoded.root else {
            panic!()
        };
        assert_eq!(*ratio, 0.85);
        *ratio = f64::NAN;
        assert_eq!(decoded.compute_rects(10, 1).unwrap()[0].width, 5);
        assert_eq!(to_value(decoded).unwrap()["root"]["ratio"], 0.5);

        let rect = PaneRect {
            pane_id: "a".into(),
            x: 0,
            y: 0,
            width: 12,
            height: 24,
        };
        assert_eq!(
            to_value(rect).unwrap(),
            json!({
                "paneId": "a", "x": 0, "y": 0, "width": 12, "height": 24
            })
        );
    }

    #[test]
    fn nested_splits_keep_the_surviving_pane_and_repair_focus() {
        let mut tree = SplitTree::new("a".to_owned());
        assert!(tree.split("a", "b".to_owned(), SplitAxis::Horizontal, 0.6));
        assert!(tree.split("b", "c".to_owned(), SplitAxis::Vertical, 1.0));
        assert_eq!(tree.pane_ids(), ["a", "b", "c"]);
        assert_eq!(tree.focused_pane_id, "c");
        assert_eq!(to_value(&tree).unwrap()["root"]["second"]["ratio"], 0.85);
        assert!(tree.remove("a"));
        assert!(!tree.contains("a"));
        assert_eq!(tree.pane_ids(), ["b", "c"]);
        assert_eq!(tree.focused_pane_id, "c");
        assert!(tree.focus("b"));
        assert!(tree.remove("b"));
        assert_eq!(tree, SplitTree::new("c".to_owned()));
        assert!(!tree.remove("c"));
        assert_eq!(tree.focused_pane_id, "c");
    }

    #[test]
    fn closing_a_nested_pane_preserves_the_outer_split() {
        let mut tree = SplitTree::new("a");
        assert!(tree.split("a", "b", SplitAxis::Horizontal, 0.65));
        let outer = tree.clone();
        assert!(tree.split("a", "c", SplitAxis::Vertical, f64::NAN));
        let SplitNode::Split { first, .. } = &tree.root else {
            panic!("missing outer split")
        };
        assert!(matches!(**first, SplitNode::Split { ratio: 0.5, .. }));
        assert!(tree.focus("b"));
        assert!(tree.remove("c"));
        assert_eq!(tree, outer);
    }

    #[test]
    fn invalid_edits_are_atomic_and_ids_can_be_numeric() {
        let mut tree = SplitTree::new(1);
        assert!(tree.split(&1, 2, SplitAxis::Vertical, 0.5));
        let original = tree.clone();
        assert!(!tree.split(&2, 1, SplitAxis::Horizontal, 0.5));
        assert!(!tree.split(&3, 4, SplitAxis::Horizontal, 0.5));
        assert!(!tree.focus(&3));
        assert!(!tree.remove(&3));
        assert_eq!(tree, original);
        assert!(tree.remove(&2));
        assert_eq!(tree, SplitTree::new(1));
    }

    fn assert_rejected(tree: &SplitTree<usize>, error: LayoutError) {
        assert_eq!(tree.validate(), Err(error));
        assert!(to_value(tree).is_err());
        let snapshot = json!({"root": tree.root, "focusedPaneId": tree.focused_pane_id});
        let err = from_value::<SplitTree<usize>>(snapshot).unwrap_err();
        assert_eq!(err.to_string(), error.to_string());
    }

    #[test]
    fn duplicate_ids_and_missing_focus_block_snapshots_and_edits() {
        let mut tree = SplitTree::new(1);
        assert!(tree.split(&1, 2, SplitAxis::Horizontal, 0.5));
        tree.focused_pane_id = 3;
        assert_rejected(&tree, LayoutError::MissingFocusedPane);
        tree.focused_pane_id = 1;
        let SplitNode::Split { second, .. } = &mut tree.root else {
            panic!("missing split")
        };
        **second = SplitNode::Leaf { pane_id: 1 };
        assert_rejected(&tree, LayoutError::DuplicatePaneId);
        let original = tree.clone();
        assert!(!tree.split(&1, 3, SplitAxis::Vertical, 0.5));
        assert!(!tree.remove(&1));
        assert!(!tree.focus(&1));
        assert_eq!(tree, original);
    }

    fn assert_limit(mut tree: SplitTree<usize>, next: usize, error: LayoutError) {
        let original = from_value::<SplitTree<usize>>(to_value(&tree).unwrap()).unwrap();
        assert!(!tree.split(&0, next, SplitAxis::Horizontal, 0.5));
        assert_eq!(tree, original);

        // Bypass the edit guard to exercise the wire and public-field checks.
        tree.root = SplitNode::Split {
            first: Box::new(tree.root),
            second: Box::new(SplitNode::Leaf { pane_id: next }),
            axis: SplitAxis::Horizontal,
            ratio: 0.5,
        };
        assert_rejected(&tree, error);
    }

    #[test]
    fn depth_limit_allows_sixteen_splits_on_one_path() {
        let mut tree = SplitTree::new(0);
        for id in 1..=16 {
            assert!(tree.split(&0, id, SplitAxis::Horizontal, 0.5));
        }
        assert!(tree.split(&1, 17, SplitAxis::Vertical, 0.5));
        assert_limit(tree, 18, LayoutError::TooDeep);
    }

    #[test]
    fn balanced_tree_accepts_exactly_sixty_four_leaves() {
        let mut tree = SplitTree::new(0);
        for count in [1, 2, 4, 8, 16, 32] {
            for id in 0..count {
                assert!(tree.split(&id, id + count, SplitAxis::Vertical, 0.5));
            }
        }
        assert_limit(tree, 64, LayoutError::TooManyLeaves);
    }

    #[test]
    fn rects_tile_odd_dimensions_in_leaf_order() {
        let mut tree = SplitTree::new("a".to_owned());
        assert!(tree.split("a", "b".into(), SplitAxis::Horizontal, 0.5));
        assert!(tree.split("b", "c".into(), SplitAxis::Vertical, 0.25));
        let rects = tree.compute_rects(11, 9).unwrap();
        assert_eq!(
            to_value(&rects).unwrap(),
            json!([
                {"paneId": "a", "x": 0, "y": 0, "width": 6, "height": 9},
                {"paneId": "b", "x": 6, "y": 0, "width": 5, "height": 2},
                {"paneId": "c", "x": 6, "y": 2, "width": 5, "height": 7}
            ])
        );
        assert!(tree.focus("a"));
        assert_eq!(tree.compute_rects(11, 9).unwrap(), rects);
        let max = tree.compute_rects(u16::MAX, u16::MAX).unwrap();
        assert_eq!(max[2].x + max[2].width, u16::MAX);
        assert_eq!(max[2].y + max[2].height, u16::MAX);
    }

    #[test]
    fn narrow_splits_reserve_cells_for_nested_children() {
        let mut tree = SplitTree::new("a".to_owned());
        assert!(tree.split("a", "b".into(), SplitAxis::Horizontal, 0.15));
        let rects = tree.compute_rects(3, 1).unwrap();
        assert_eq!((rects[0].width, rects[1].width), (1, 2));
        assert!(tree.split("a", "c".into(), SplitAxis::Horizontal, 0.15));
        assert!(tree.split("a", "d".into(), SplitAxis::Horizontal, 0.15));
        for (width, expected) in [(4, [1, 1, 1, 1]), (80, [1, 1, 10, 68])] {
            let rects = tree.compute_rects(width, 1).unwrap();
            assert_eq!(rects.iter().map(|r| r.width).collect::<Vec<_>>(), expected);
        }
        assert_eq!(tree.compute_rects(3, 1), Err(LayoutError::EmptyPane));
    }

    #[test]
    fn perpendicular_splits_share_the_larger_child_extent() {
        let mut tree = SplitTree::new("a".to_owned());
        assert!(tree.split("a", "b".into(), SplitAxis::Horizontal, 0.85));
        assert!(tree.split("b", "c".into(), SplitAxis::Vertical, 0.85));
        assert!(tree.split("c", "d".into(), SplitAxis::Horizontal, 0.5));
        let rects = tree.compute_rects(3, 2).unwrap();
        assert_eq!(
            to_value(rects).unwrap(),
            json!([
                {"paneId": "a", "x": 0, "y": 0, "width": 1, "height": 2},
                {"paneId": "b", "x": 1, "y": 0, "width": 2, "height": 1},
                {"paneId": "c", "x": 1, "y": 1, "width": 1, "height": 1},
                {"paneId": "d", "x": 2, "y": 1, "width": 1, "height": 1}
            ])
        );
        assert_eq!(tree.compute_rects(2, 2), Err(LayoutError::EmptyPane));
        assert_eq!(tree.compute_rects(3, 1), Err(LayoutError::EmptyPane));
    }

    #[test]
    fn rects_reject_invalid_trees_and_zero_sized_subtrees() {
        let mut tree = SplitTree::new("a".to_owned());
        assert_eq!(tree.compute_rects(0, 1), Err(LayoutError::EmptyPane));
        assert_eq!(tree.compute_rects(1, 0), Err(LayoutError::EmptyPane));
        assert!(tree.compute_rects(1, 1).is_ok());
        assert!(tree.split("a", "b".into(), SplitAxis::Horizontal, 0.15));
        assert_eq!(tree.compute_rects(1, 4), Err(LayoutError::EmptyPane));
        assert!(tree.split("a", "c".into(), SplitAxis::Vertical, 0.85));
        assert_eq!(tree.compute_rects(4, 1), Err(LayoutError::EmptyPane));
        assert!(tree.compute_rects(4, 4).is_ok());
        tree.focused_pane_id = "missing".into();
        assert_eq!(
            tree.compute_rects(4, 4),
            Err(LayoutError::MissingFocusedPane)
        );
    }

    #[test]
    fn prune_collapses_unkept_leaves_and_preserves_surviving_split_order() {
        let single = SplitTree::new("a".to_owned());
        assert_eq!(single.prune(&|id| id == "a"), Some(single.clone()));
        assert_eq!(single.prune(&|_| false), None);

        let mut two = SplitTree::new("a".to_owned());
        assert!(two.split("a", "b".into(), SplitAxis::Horizontal, 0.5));
        let collapsed = two.prune(&|id| id == "a").unwrap();
        assert_eq!(collapsed, SplitTree::new("a".to_owned()));

        let mut three = SplitTree::new("a".to_owned());
        assert!(three.split("a", "b".into(), SplitAxis::Horizontal, 0.5));
        assert!(three.split("b", "c".into(), SplitAxis::Vertical, 0.5));
        let pruned = three.prune(&|id| id == "a" || id == "c").unwrap();
        assert_eq!(pruned.pane_ids(), vec!["a".to_owned(), "c".to_owned()]);
        assert_eq!(pruned.focused_pane_id, "c");
        assert!(matches!(
            pruned.root,
            SplitNode::Split {
                axis: SplitAxis::Horizontal,
                ..
            }
        ));
    }
}
