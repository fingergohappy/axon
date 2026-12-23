//! Resolve logical window geometry without touching any PTY.
use crate::{MuxError, Result};
pub use axon_proto::layout::{PaneRect, SplitTree};
use axon_proto::{
    address::validate_id,
    term_frame::{FrameError, MAX_CELLS, MAX_COLS, MAX_ROWS},
};

pub(crate) fn size(cols: u16, rows: u16) -> Result<portable_pty::PtySize> {
    if !(1..=MAX_COLS).contains(&cols)
        || !(1..=MAX_ROWS).contains(&rows)
        || usize::from(cols) * usize::from(rows) > MAX_CELLS
    {
        return Err(FrameError::InvalidDimensions { cols, rows }.into());
    }
    Ok(portable_pty::PtySize {
        cols,
        rows,
        ..Default::default()
    })
}

pub fn pane_sizes(
    tree: &SplitTree,
    width: u16,
    height: u16,
    min_cols: u16,
    min_rows: u16,
) -> Result<Vec<PaneRect>> {
    let rects = tree.compute_rects(width, height)?;
    for rect in &rects {
        validate_id(&rect.pane_id)?;
        size(rect.width, rect.height)?;
        if rect.width < min_cols || rect.height < min_rows {
            return Err(MuxError::Rejected(format!(
                "pane {} below minimum size",
                rect.pane_id
            )));
        }
    }
    Ok(rects)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_each_leaf() {
        let mut tree = SplitTree::new("one".to_string());
        tree.split(
            "one",
            "two".into(),
            axon_proto::layout::SplitAxis::Horizontal,
            0.5,
        );
        assert_eq!(pane_sizes(&tree, 800, 24, 2, 1).unwrap()[0].width, 400);
        assert!(pane_sizes(&tree, 3, 24, 2, 1).is_err());
        assert!(pane_sizes(&tree, 80, 513, 2, 1).is_err());
    }
}
