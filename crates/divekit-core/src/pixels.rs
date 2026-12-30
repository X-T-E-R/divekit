//! Render an already validated, source-local crop in one pass. The delivered
//! dimensions and the effective crop are also used to construct the frame transform.
use crate::{DeviceError, FrameEncoding, ObserveOptions, ObserveOverlay};
use divekit_contract::{JpegSubsampling, PngCompression, PngFilter, Rect, ResizeFilter};
use divekit_frame::{RgbaImage, encode_jpeg_rgba, encode_png_rgba, render_view_raster_cow_with_filter};
use std::sync::Arc;

pub fn encode_view(
    frame: &RgbaImage,
    source_bounds: Rect,
    local_roi: Option<Rect>,
    options: &ObserveOptions,
) -> Result<(Arc<[u8]>, u32, u32), DeviceError> {
    encode_view_with_nodes(frame, source_bounds, local_roi, options, &[])
}

/// Node bounds use the coordinate space of `source_bounds` (including its
/// virtual desktop origin); `local_roi` is relative to that origin.
pub fn encode_view_with_nodes(
    frame: &RgbaImage,
    source_bounds: Rect,
    local_roi: Option<Rect>,
    options: &ObserveOptions,
    nodes: &[divekit_contract::AxNodeSummary],
) -> Result<(Arc<[u8]>, u32, u32), DeviceError> {
    let (mut view, roi) = render_view_raster_cow_with_filter(
        frame,
        Rect {
            x: 0,
            y: 0,
            ..source_bounds
        },
        local_roi,
        options.max_size.filter(|&(w, h)| w > 0 && h > 0),
        ResizeFilter::FastBilinear,
        false,
    )
    .map_err(|e| DeviceError::AdapterFailure {
        message: e.to_string(),
    })?;
    match options.overlay.unwrap_or_default() {
        ObserveOverlay::None => {}
        ObserveOverlay::Grid => divekit_frame::draw_grid_overlay(view.to_mut()),
        ObserveOverlay::Numbered if !nodes.is_empty() => {
            let visible = Rect {
                x: source_bounds.x.saturating_add(roi.x),
                y: source_bounds.y.saturating_add(roi.y),
                ..roi
            };
            divekit_frame::draw_node_badges(view.to_mut(), visible, nodes);
        }
        ObserveOverlay::Numbered => {}
    }
    let (w, h) = view.dimensions();
    let encoded = match options.encoding {
        FrameEncoding::RgbaRaw => return Ok((Arc::from(view.as_raw().as_slice()), w, h)),
        FrameEncoding::Png => encode_png_rgba(&view, PngCompression::Fast, PngFilter::Sub),
        FrameEncoding::Jpeg => encode_jpeg_rgba(
            &view,
            options.quality.unwrap_or(82).clamp(1, 100),
            JpegSubsampling::S444,
        ),
    }
    .map_err(|message| DeviceError::AdapterFailure { message })?;
    Ok((Arc::from(encoded), w, h))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tuning_numbered_crop_uses_virtual_origin_and_borrows_unpainted_source() {
        let image = RgbaImage::new(200, 80);
        let bounds = Rect {
            x: -220,
            y: 30,
            width: 200,
            height: 80,
        };
        let roi = Rect {
            x: 50,
            y: 0,
            width: 120,
            height: 80,
        };
        let node = |x: i32| divekit_contract::AxNodeSummary {
            node_ref: x.to_string(),
            role: "button".into(),
            label: None,
            value: None,
            states: vec![],
            bounds: Some(Rect {
                x,
                y: 40,
                width: 1,
                height: 1,
            }),
            is_password: false,
        };
        let nodes = [node(-220), node(-150)];
        let opts = ObserveOptions {
            overlay: Some(ObserveOverlay::Numbered),
            ..Default::default()
        };
        let (png, w, h) = encode_view_with_nodes(&image, bounds, Some(roi), &opts, &nodes).unwrap();
        let painted = divekit_frame::decode_rgba_image(&png).unwrap();
        assert_eq!((w, h), (120, 80));
        assert_eq!(painted.get_pixel(0, 10).0, [0; 4]);
        assert_eq!(painted.get_pixel(25, 12).0, [246, 244, 239, 255]); // #
        assert_eq!(painted.get_pixel(37, 12).0, [246, 244, 239, 255]); // 2, not 1
        assert!(image.as_raw().iter().all(|v| *v == 0));
    }
}
