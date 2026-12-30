use divekit_contract::Rect;
use divekit_core::CoordinateMode;
use serde::{Deserialize, Serialize};

/// Public tool spelling differs from the Rust wire spelling (`normalized1000`).
#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCoordinates {
    #[default]
    #[serde(rename = "normalized_1000")]
    Normalized1000,
    #[serde(rename = "normalized_01")]
    Normalized01,
    ImagePixels,
    TargetPixels,
}

impl ToolCoordinates {
    /// Do not pre-normalize points: the core applies the issued transform once.
    pub fn resolve(self, crop: Option<Rect>, zoom_relative: bool) -> CoordinateMode {
        match self {
            Self::TargetPixels if zoom_relative => CoordinateMode::CropPixels,
            Self::TargetPixels => CoordinateMode::TargetPixels,
            Self::ImagePixels => CoordinateMode::ImagePixels,
            Self::Normalized1000 if crop.is_some() && !zoom_relative => {
                CoordinateMode::TargetNormalized1000
            }
            Self::Normalized01 if crop.is_some() && !zoom_relative => {
                CoordinateMode::TargetNormalized01
            }
            Self::Normalized1000 => CoordinateMode::Normalized1000,
            Self::Normalized01 => CoordinateMode::Normalized01,
        }
    }
}

/// An absent or zero edge is unbounded, including in one-sided requests.
pub fn observe_size(max_width: Option<u32>, max_height: Option<u32>) -> Option<(u32, u32)> {
    const UNBOUNDED: u32 = i32::MAX as u32;
    match (max_width.unwrap_or(0), max_height.unwrap_or(0)) {
        (0, 0) => None,
        (w, 0) => Some((w, UNBOUNDED)),
        (0, h) => Some((UNBOUNDED, h)),
        size => Some(size),
    }
}
