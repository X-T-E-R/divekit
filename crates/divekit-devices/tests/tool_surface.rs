#![cfg(all(feature = "desktop", feature = "tools"))]

use divekit_contract::ExecutionMode;
use divekit_desktop::desktop::FakeDesktop;
use divekit_devices::{ActionStep, DeviceRuntime, LocalDesktopAdapter, schema_projection::ToolSurface};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn split_tool_projection_tracks_live_mode_and_canonical_target() {
    let rt = DeviceRuntime::new_in_memory();
    rt.register_adapter(Arc::new(LocalDesktopAdapter::new(Arc::new(
        FakeDesktop::new(),
    ))));
    rt.refresh_all(Default::default()).await;
    let surface = ToolSurface {
        prefix: "my_",
        actions: &["drag", "shell"],
        windows: &["list"],
        lifecycle: &[],
    };
    let tools = rt.tool_projection("local:desktop", surface).unwrap();
    assert_eq!(tools[0]["name"], "my_targets");
    assert_eq!(
        tools[0]["parameters"]["properties"]["action"]["enum"],
        json!(["list"])
    );
    assert_eq!(tools[1]["name"], "my_observe");
    assert_eq!(tools[2]["name"], "my_act");
    assert_eq!(
        tools[2]["parameters"]["properties"]["targetId"]["enum"],
        json!(["local:primary"])
    );
    let acts = &tools[2]["parameters"]["properties"]["actions"];
    assert_eq!(acts["maxItems"], 128);
    assert_eq!(acts["items"]["properties"]["kind"]["enum"], json!(["drag"]));
    assert_eq!(tools[3]["name"], "my_windows");
    rt.set_local_execution_mode(ExecutionMode::DryRun);
    let read_only = rt.tool_projection("local:primary", surface).unwrap();
    assert!(
        read_only
            .as_array()
            .unwrap()
            .iter()
            .all(|tool| tool["name"] != "my_act")
    );
    assert_eq!(read_only[1]["name"], "my_observe");
    assert!(rt.tool_projection("unattached", surface).is_err());
}

#[test]
fn split_tool_args_map_camel_case_and_cropped_spaces_without_changing_wire() {
    use divekit_devices::{
        CoordinateMode,
        schema_projection::{ToolCoordinates, observe_size},
    };
    let roi = Some(divekit_contract::Rect {
        x: 20,
        y: 12,
        width: 60,
        height: 42,
    });
    let mode: ToolCoordinates = serde_json::from_str("\"normalized_1000\"").unwrap();
    assert_eq!(
        mode.resolve(roi, false),
        CoordinateMode::TargetNormalized1000
    );
    assert_eq!(mode.resolve(roi, true), CoordinateMode::Normalized1000);
    assert_eq!(
        ToolCoordinates::TargetPixels.resolve(roi, true),
        CoordinateMode::CropPixels
    );
    assert_eq!(
        observe_size(Some(0), Some(200)),
        Some((i32::MAX as u32, 200))
    );
    let step: ActionStep = serde_json::from_value(
        json!({"kind":"drag", "startX":1, "startY":2, "endX":3, "endY":4, "durationMs":120}),
    )
    .unwrap();
    let wire = serde_json::to_value(step).unwrap();
    assert_eq!(wire["start_x"], 1.0);
    assert_eq!(wire["end_y"], 4.0);
    assert_eq!(wire["duration_ms"], 120);
    assert!(
        serde_json::from_value::<ActionStep>(
            json!({"kind":"drag","startQ":1,"startY":2,"endX":3,"endY":4})
        )
        .is_err()
    );
}
