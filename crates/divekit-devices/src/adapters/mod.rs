//! Feature-gated thin [`crate::DeviceAdapter`] implementations mounting
//! `divekit-devices-remote` (UU / PVE-RFB / V42) and `divekit-devices-android`
//! (ADB / scrcpy v4) directly onto [`crate::DeviceRuntime`].
//!
//! Each adapter is intentionally thin: all wire protocols, window topology/binding,
//! black-bar math, RFB dirty-rect framing, V42 Annex-B assembly, ADB lifecycle,
//! scrcpy v4 streaming, and Tier-S VisionGuard policy live in their dedicated
//! driver crates (`divekit-devices-remote` and `divekit-devices-android`).

use std::borrow::Cow;
use std::sync::Arc;

use divekit_contract::Rect;
use divekit_frame::RgbaImage;

use crate::model::{
    CoordinateMode, DeviceError, FrameEncoding, FrameTransform, ObserveOptions, TargetGeometry,
};

#[cfg(feature = "android")]
pub mod android;
#[cfg(feature = "rfb")]
pub mod rfb_pve;
#[cfg(feature = "uu-window")]
pub mod uu;
#[cfg(feature = "v42-cli")]
pub mod v42;

#[cfg(feature = "android")]
pub use android::AndroidDeviceAdapter;
#[cfg(feature = "rfb")]
pub use rfb_pve::RfbPveDeviceAdapter;
#[cfg(feature = "uu-window")]
pub use uu::UuRemoteDeviceAdapter;
#[cfg(feature = "v42-cli")]
pub use v42::V42DeviceAdapter;

#[cfg(test)]
async fn begin_preview(runtime: &crate::DeviceRuntime, target: &str, owner: &str) -> crate::WriteFence {
    let begin = runtime.human_preempt_begin(target, owner, owner, None).await.unwrap();
    assert!(begin.cleanup_unconfirmed.is_empty());
    let arbiter = runtime.arbiter();
    crate::WriteFence {
        call_id: uuid::Uuid::new_v4().to_string(),
        lease_epoch: begin.domains.iter().map(|d| arbiter.domain_epoch(d)).sum(),
        domains: begin.domains,
        owner_id: owner.into(),
        arbiter,
        lease_id: 0,
        trusted_human_passthrough: true,
    }
}

#[cfg(test)]
async fn end_preview(runtime: &crate::DeviceRuntime, target: &str, owner: &str, still_active: bool) {
    let end = runtime.human_gesture_end(target, owner, None).await.unwrap();
    assert!(end.cleanup_unconfirmed.is_empty(), "{end:?}");
    assert_eq!(end.released_adapters.len(), 1);
    assert!(!end.domains.is_empty());
    for domain in &end.domains {
        assert_eq!(runtime.arbiter().has_active_human_gesture(domain), still_active);
    }
}

/// Encoded observation output produced by [`encode_rgba_for_observe`].
pub(crate) struct EncodedFrame {
    pub bytes: Arc<[u8]>,
    pub width: u32,
    pub height: u32,
    pub encoding: FrameEncoding,
    pub crop_applied: Option<Rect>,
}

/// Construct a canonical [`TargetGeometry`] with explicit donor-provided topology
/// (`logical_px`, `origin_px`, `content_rect`, `rotation`, `dpi`, `display_id`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_target_geometry_full(
    width: u32,
    height: u32,
    logical_px: (u32, u32),
    origin_px: (i32, i32),
    content_rect: Option<Rect>,
    rotation: u16,
    dpi: f32,
    display_id: Option<String>,
    rev: u32,
) -> TargetGeometry {
    let full = Rect {
        x: 0,
        y: 0,
        width,
        height,
    };
    TargetGeometry {
        rev: rev.max(1),
        source_px: (width, height),
        logical_px: if logical_px.0 > 0 && logical_px.1 > 0 {
            logical_px
        } else {
            (width, height)
        },
        origin_px,
        crop: None,
        content_rect: content_rect.unwrap_or(full),
        rotation,
        dpi: if dpi.is_finite() && dpi > 0.0 {
            dpi
        } else {
            96.0
        },
        display_id,
    }
}

/// Construct a canonical [`TargetGeometry`] for `(width, height)` with optional `content_rect`.
pub(crate) fn build_target_geometry(
    width: u32,
    height: u32,
    origin_px: (i32, i32),
    content_rect: Option<Rect>,
    rev: u32,
) -> TargetGeometry {
    build_target_geometry_full(
        width,
        height,
        (width, height),
        origin_px,
        content_rect,
        0,
        96.0,
        None,
        rev,
    )
}

/// Resize an RGBA8 buffer proportionally so neither edge exceeds `max_edge`,
/// using zero-copy `fast_image_resize` directly over the borrowed input slice.
pub(crate) fn downscale_rgba_for_max_edge(
    rgba: &[u8],
    width: u32,
    height: u32,
    max_edge: Option<u32>,
) -> Option<(Cow<'_, [u8]>, u32, u32)> {
    let expected = (width as usize).checked_mul(height as usize)?.checked_mul(4)?;
    if width == 0 || height == 0 || rgba.len() < expected {
        return None;
    }
    let src = &rgba[..expected];
    let Some(limit) = max_edge.filter(|&e| e > 0) else {
        return Some((Cow::Borrowed(src), width, height));
    };
    if width <= limit && height <= limit {
        return Some((Cow::Borrowed(src), width, height));
    }
    let scale = (f64::from(limit) / f64::from(width)).min(f64::from(limit) / f64::from(height));
    let dst_w = ((f64::from(width) * scale).round() as u32).max(1);
    let dst_h = ((f64::from(height) * scale).round() as u32).max(1);
    let resized = divekit_frame::resize_rgba_slice(src, (width, height), None, (dst_w, dst_h), divekit_contract::ResizeFilter::FastBilinear, false).ok()?;
    Some((Cow::Owned(resized.into_raw()), dst_w, dst_h))
}

/// Crop (optional ROI), downscale (optional `max_size`) in a single `fast_image_resize` pass,
/// and encode an owned RGBA buffer into PNG (`Fast + Sub`) / JPEG (WIC or SIMD 4:4:4) / raw RGBA
/// according to [`ObserveOptions`] without redundant full-frame copies.
pub(crate) fn encode_rgba_for_observe(
    mut rgba: Vec<u8>,
    width: u32,
    height: u32,
    options: &ObserveOptions,
    nodes: &[divekit_contract::AxNodeSummary],
) -> Result<EncodedFrame, DeviceError> {
    if width == 0 || height == 0 {
        return Err(DeviceError::AdapterFailure {
            message: "captured frame has zero dimensions".to_owned(),
        });
    }
    let expected_len = (width as usize)
        .checked_mul(height as usize)
        .and_then(|px| px.checked_mul(4))
        .ok_or_else(|| DeviceError::AdapterFailure {
            message: format!("RGBA dimensions overflow {width}x{height}"),
        })?;
    if rgba.len() < expected_len {
        return Err(DeviceError::AdapterFailure {
            message: format!(
                "captured RGBA buffer too short: got {} bytes for {}x{}",
                rgba.len(),
                width,
                height
            ),
        });
    }
    rgba.truncate(expected_len);

    let full = Rect {
        x: 0,
        y: 0,
        width,
        height,
    };
    let crop_applied = options
        .roi
        .map(|r| full.clip_roi(r))
        .transpose()
        .map_err(|e| DeviceError::InvalidRequest { message: e.to_string() })?;
    let source = RgbaImage::from_raw(width, height, rgba).ok_or_else(|| DeviceError::AdapterFailure {
        message: format!("invalid RGBA buffer dimensions {width}x{height}"),
    })?;
    let (bytes, out_w, out_h) =
        crate::pixels::encode_view_with_nodes(&source, full, crop_applied, options, nodes)?;

    Ok(EncodedFrame {
        bytes,
        width: out_w,
        height: out_h,
        encoding: options.encoding,
        crop_applied,
    })
}

/// Decode an encoded PNG/JPEG image into RGBA and re-encode according to [`ObserveOptions`].
pub(crate) fn transcode_image_bytes_for_observe(
    raw_encoded: &[u8],
    options: &ObserveOptions,
    nodes: &[divekit_contract::AxNodeSummary],
) -> Result<(EncodedFrame, u32, u32), DeviceError> {
    use crate::model::ObserveOverlay;
    let paint = match options.overlay.unwrap_or_default() {
        ObserveOverlay::Grid => true,
        ObserveOverlay::Numbered => !nodes.is_empty(),
        ObserveOverlay::None => false,
    };
    // True zero-decode fast path for PNG when no rendering is requested.
    if !paint && options.encoding == FrameEncoding::Png
        && options.roi.is_none()
        && raw_encoded.len() >= 24
        && raw_encoded.starts_with(b"\x89PNG\r\n\x1a\n")
        && &raw_encoded[12..16] == b"IHDR"
    {
        let src_w = u32::from_be_bytes([
            raw_encoded[16],
            raw_encoded[17],
            raw_encoded[18],
            raw_encoded[19],
        ]);
        let src_h = u32::from_be_bytes([
            raw_encoded[20],
            raw_encoded[21],
            raw_encoded[22],
            raw_encoded[23],
        ]);
        if src_w > 0
            && src_h > 0
            && options
                .max_size
                .is_none_or(|(mw, mh)| (mw == 0 || src_w <= mw) && (mh == 0 || src_h <= mh))
        {
            return Ok((
                EncodedFrame {
                    bytes: Arc::from(raw_encoded),
                    width: src_w,
                    height: src_h,
                    encoding: FrameEncoding::Png,
                    crop_applied: None,
                },
                src_w,
                src_h,
            ));
        }
    }

    let rgba = divekit_frame::decode_rgba_image(raw_encoded)
        .map_err(|message| DeviceError::AdapterFailure { message })?;
    let src_w = rgba.width();
    let src_h = rgba.height();

    let encoded = encode_rgba_for_observe(rgba.into_raw(), src_w, src_h, options, nodes)?;
    Ok((encoded, src_w, src_h))
}

/// Direct driver callers can also supply image coordinates, without going through DeviceRuntime.
pub(crate) fn prepare_steps(
    kind: crate::DeviceKind,
    mode: CoordinateMode,
    geometry: &TargetGeometry,
    transform: Option<&FrameTransform>,
    steps: &[crate::ActionStep],
) -> Result<Vec<crate::ActionStep>, crate::AdapterStepOutcome> {
    let reject = |(code, message)| crate::AdapterStepOutcome::rejected(code, message);
    let coords = crate::model::ActionCoordinates::for_steps(mode, geometry, transform, steps).map_err(reject)?;
    steps
        .iter()
        .enumerate()
        .map(|(index, step)| coords.prepare_step(kind, index, step).map(std::borrow::Cow::into_owned).map_err(reject))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic_gradient_rgba(width: u32, height: u32, with_alpha: bool) -> Vec<u8> {
        let mut buf = Vec::with_capacity((width * height * 4) as usize);
        for y in 0..height {
            for x in 0..width {
                let r = ((x * 255) / width.max(1)) as u8;
                let g = ((y * 255) / height.max(1)) as u8;
                let b = (((x + y) * 127) / (width + height).max(1)) as u8;
                let a = if with_alpha && x < width / 2 { 0 } else { 255 };
                if a == 0 {
                    // Transparent black pixels next to bright opaque pixels test alpha premultiply fidelity.
                    buf.extend_from_slice(&[0, 0, 0, 0]);
                } else {
                    buf.extend_from_slice(&[r, g, b, a]);
                }
            }
        }
        buf
    }

    #[test]
    fn fir_crop_and_scale_preserves_transparent_alpha_without_dark_halo() {
        // Left half transparent black [0,0,0,0], right half opaque pure red [255,0,0,255].
        let w = 64u32;
        let h = 32u32;
        let mut rgba = Vec::with_capacity((w * h * 4) as usize);
        for _y in 0..h {
            for x in 0..w {
                if x < w / 2 {
                    rgba.extend_from_slice(&[0, 0, 0, 0]);
                } else {
                    rgba.extend_from_slice(&[255, 0, 0, 255]);
                }
            }
        }
        let encoded = encode_rgba_for_observe(
            rgba,
            w,
            h,
            &ObserveOptions {
                encoding: FrameEncoding::Png,
                max_size: Some((32, 16)),
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("encode translucent scaled PNG");
        assert_eq!((encoded.width, encoded.height), (32, 16));
        let decoded = image::load_from_memory(&encoded.bytes)
            .expect("decode PNG")
            .to_rgba8();
        // Transparent side stays alpha == 0; opaque red side stays red; seam pixel must not darken R<200 if premultiplied properly.
        assert_eq!(decoded.get_pixel(2, 8).0[3], 0);
        let right = decoded.get_pixel(28, 8).0;
        assert_eq!(right, [255, 0, 0, 255]);
        // At seam (x=15 or 16), any pixel with non-zero alpha must preserve pure red hue (R >= 240, G == 0, B == 0).
        for x in 14..=18 {
            let px = decoded.get_pixel(x, 8).0;
            if px[3] > 0 {
                assert!(
                    px[0] >= 240 && px[1] == 0 && px[2] == 0,
                    "alpha premultiplication halo at x={x}: {px:?}"
                );
            }
        }
    }

    #[test]
    fn encode_rgba_for_observe_png_lossless_and_roi_single_pass() {
        let rgba = synthetic_gradient_rgba(80, 60, false);
        let full = encode_rgba_for_observe(
            rgba.clone(),
            80,
            60,
            &ObserveOptions {
                encoding: FrameEncoding::Png,
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("full PNG");
        assert_eq!((full.width, full.height), (80, 60));
        assert!(full.bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
        let decoded = image::load_from_memory(&full.bytes)
            .expect("decode lossless PNG")
            .to_rgba8();
        assert_eq!(decoded.as_raw().as_slice(), rgba.as_slice());

        let cropped_scaled = encode_rgba_for_observe(
            rgba,
            80,
            60,
            &ObserveOptions {
                encoding: FrameEncoding::RgbaRaw,
                roi: Some(Rect {
                    x: 10,
                    y: 10,
                    width: 60,
                    height: 40,
                }),
                max_size: Some((30, 20)),
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("roi + scale");
        assert_eq!((cropped_scaled.width, cropped_scaled.height), (30, 20));
        assert_eq!(
            cropped_scaled.crop_applied,
            Some(Rect {
                x: 10,
                y: 10,
                width: 60,
                height: 40
            })
        );
        assert_eq!(cropped_scaled.bytes.len(), 30 * 20 * 4);
    }

    #[test]
    fn encode_rgba_for_observe_jpeg_respects_caller_quality_and_dimensions() {
        let mut rgba = Vec::with_capacity(128 * 96 * 4);
        for y in 0..96u32 {
            for x in 0..128u32 {
                let r = ((x * 13 + y * 7) % 256) as u8;
                let g = ((x * 5 + y * 19) % 256) as u8;
                let b = ((x * 23 + y * 3) % 256) as u8;
                rgba.extend_from_slice(&[r, g, b, 255]);
            }
        }
        let low_q = encode_rgba_for_observe(
            rgba.clone(),
            128,
            96,
            &ObserveOptions {
                encoding: FrameEncoding::Jpeg,
                quality: Some(35),
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("q35 jpeg");
        let high_q = encode_rgba_for_observe(
            rgba.clone(),
            128,
            96,
            &ObserveOptions {
                encoding: FrameEncoding::Jpeg,
                quality: Some(95),
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("q95 jpeg");
        let default_q = encode_rgba_for_observe(
            rgba,
            128,
            96,
            &ObserveOptions {
                encoding: FrameEncoding::Jpeg,
                quality: None,
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("default q82 jpeg");

        assert!(low_q.bytes.starts_with(&[0xFF, 0xD8]));
        assert!(high_q.bytes.starts_with(&[0xFF, 0xD8]));
        assert!(default_q.bytes.starts_with(&[0xFF, 0xD8]));
        assert!(
            low_q.bytes.len() < high_q.bytes.len(),
            "caller JPEG quality must take effect (q35={} vs q95={})",
            low_q.bytes.len(),
            high_q.bytes.len()
        );
        let dec = image::load_from_memory(&default_q.bytes).expect("decode default JPEG");
        assert_eq!((dec.width(), dec.height()), (128, 96));
    }

    #[test]
    fn numbered_overlay_on_remote_rgba_and_png_uses_the_same_frame_nodes() {
        let options = ObserveOptions {
            overlay: Some(crate::model::ObserveOverlay::Numbered),
            ..Default::default()
        };
        let nodes = [divekit_contract::AxNodeSummary {
            node_ref: "save".into(),
            role: "button".into(),
            label: None,
            value: None,
            states: vec![],
            bounds: Some(Rect { x: 10, y: 8, width: 1, height: 1 }),
            is_password: false,
        }];
        let raw = vec![0; 80 * 60 * 4];
        let plain = encode_rgba_for_observe(raw.clone(), 80, 60, &options, &[]).unwrap();
        let direct = encode_rgba_for_observe(raw, 80, 60, &options, &nodes).unwrap();
        let (transcoded, _, _) = transcode_image_bytes_for_observe(&plain.bytes, &options, &nodes).unwrap();
        for frame in [direct, transcoded] {
            let image = divekit_frame::decode_rgba_image(&frame.bytes).unwrap();
            assert_eq!(image.get_pixel(15, 10).0, [246, 244, 239, 255]);
            assert_eq!(image.get_pixel(0, 0).0, [0; 4]);
        }
    }

    #[test]
    fn transcode_png_passthrough_fast_path_preserves_exact_bytes() {
        let rgba = synthetic_gradient_rgba(40, 30, false);
        let original = encode_rgba_for_observe(
            rgba,
            40,
            30,
            &ObserveOptions {
                encoding: FrameEncoding::Png,
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("original PNG");
        // Fit within max_size and no ROI -> must forward exact bytes untouched.
        let (passthru, src_w, src_h) = transcode_image_bytes_for_observe(
            &original.bytes,
            &ObserveOptions {
                encoding: FrameEncoding::Png,
                max_size: Some((80, 80)),
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("png passthrough");
        assert_eq!((src_w, src_h), (40, 30));
        assert_eq!(passthru.bytes.as_ref(), original.bytes.as_ref());

        // Downscaling must actually resize instead of passing through.
        let (scaled, src_w2, src_h2) = transcode_image_bytes_for_observe(
            &original.bytes,
            &ObserveOptions {
                encoding: FrameEncoding::Png,
                max_size: Some((20, 20)),
                ..ObserveOptions::default()
            },
            &[],
        )
        .expect("png downscale");
        assert_eq!((src_w2, src_h2), (40, 30));
        assert_eq!((scaled.width, scaled.height), (20, 15));
        assert_ne!(scaled.bytes.as_ref(), original.bytes.as_ref());
    }

    #[test]
    fn downscale_rgba_for_max_edge_scales_proportionally() {
        let rgba = synthetic_gradient_rgba(120, 60, false);
        let (same, w0, h0) =
            downscale_rgba_for_max_edge(&rgba, 120, 60, Some(200)).expect("no-op");
        assert_eq!((w0, h0), (120, 60));
        assert!(matches!(same, Cow::Borrowed(_)));
        assert_eq!(same, rgba);

        let (scaled, w1, h1) =
            downscale_rgba_for_max_edge(&rgba, 120, 60, Some(60)).expect("downscale");
        assert_eq!((w1, h1), (60, 30));
        assert_eq!(scaled.len(), 60 * 30 * 4);
    }
}
