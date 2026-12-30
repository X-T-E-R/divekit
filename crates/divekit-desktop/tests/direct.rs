use std::sync::Arc;

use divekit_contract::{
    CursorCompositionMode, DesktopDirect, DesktopDirectResponse, ExecutionEpoch, ExecutionMode,
    ImageFormat, MonitorInfo, ObserveViewRequest, Rect,
};
use divekit_desktop::control::CoreControlError;
use divekit_desktop::control::desktop_ops::{
    DesktopDirectHostMode, DirectContext, DirectHost, execute_desktop_direct,
};
use divekit_desktop::{DesktopBackend, FakeDesktop};
use image::{Rgba, RgbaImage};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn split_direct_reuses_retained_roi_and_rejects_evicted_source() {
    let bounds = Rect {
        x: -20,
        y: 0,
        width: 20,
        height: 12,
    };
    let fake = FakeDesktop::with_monitors(vec![MonitorInfo {
        id: "left".into(),
        bounds,
        primary: true,
        scale_factor: 1.5,
        work_area: None,
    }])
    .unwrap();
    let mut pixels = RgbaImage::new(20, 12);
    pixels.put_pixel(3, 4, Rgba([12, 34, 56, 255]));
    fake.set_frame(pixels).unwrap();
    let desktop: Arc<dyn DesktopBackend> = Arc::new(fake.clone());
    let host = DirectHost::new(DesktopDirectHostMode::Backend, desktop.clone());
    let ctx = DirectContext {
        session_id: "test".into(),
        generation_id: 2,
        execution_epoch: ExecutionEpoch(3),
        scene_revision: 4,
        execution_mode: ExecutionMode::Standard,
        valid_observation_id: None,
    };
    let observe = |source_id, roi| {
        execute_desktop_direct(
            &desktop,
            &host,
            DesktopDirect::ObserveView {
                request: ObserveViewRequest {
                    source_id,
                    roi,
                    format: ImageFormat::Png,
                    ..Default::default()
                },
                cursor_mode: CursorCompositionMode::Native,
            },
            &ctx,
            CancellationToken::new(),
        )
    };
    let (_, original) = observe(None, None).await.unwrap();
    let id = original.unwrap().observation_id;
    fake.set_frame(RgbaImage::new(20, 12)).unwrap();
    let roi = Rect {
        x: -17,
        y: 4,
        width: 5,
        height: 6,
    };
    let (view, captured) = observe(Some(id), Some(roi)).await.unwrap();
    assert!(captured.is_none());
    let DesktopDirectResponse::ObservationView {
        meta,
        image,
        pointer_visible,
        ..
    } = view
    else {
        panic!("expected observation view");
    };
    assert!(meta.derived_from_source && !pointer_visible);
    assert_eq!(meta.observation_id, id);
    assert_eq!(meta.geometry.roi, roi);
    let raster = image::load_from_memory(&image).unwrap().into_rgba8();
    assert_eq!(raster.dimensions(), (5, 6));
    assert_eq!(raster.get_pixel(0, 0).0, [12, 34, 56, 255]);
    for _ in 0..divekit_frame::SOURCE_POOL_MAX_SLOTS {
        fake.observe(Default::default()).await.unwrap();
    }
    assert!(matches!(
        observe(Some(id), Some(roi)).await,
        Err(CoreControlError::StaleBinding(_))
    ));
}
