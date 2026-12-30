//! Render an already validated, source-local crop in one pass. The delivered
//! dimensions and the effective crop are also used to construct the frame transform.
use crate::{DeviceError, FrameEncoding, ObserveOptions};
use divekit_contract::{JpegSubsampling, PngCompression, PngFilter, Rect, ResizeFilter};
use divekit_frame::{RgbaImage, encode_jpeg_rgba, encode_png_rgba, render_view_raster_cow_with_filter};
use std::sync::Arc;

pub fn encode_view(
    frame: &RgbaImage,
    source_bounds: Rect,
    local_roi: Option<Rect>,
    options: &ObserveOptions,
) -> Result<(Arc<[u8]>, u32, u32), DeviceError> {
    let (view, _) = render_view_raster_cow_with_filter(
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
