//! Reliable, negotiated desktop batches. The remote kernel, not the CLI adapter,
//! owns projection, reference resolution, after-capture and delivery evidence.
use super::*;
use crate::{ActionReceipt, DeliveryStatus, FrameEncoding};
use divekit_contract::{AxNodeSummary, AxStatus, AxSummary, Rect};
use divekit_core::{ActionEnvelope, ObserveOverlay, RemoteFrame, execution::Dispatch};
use divekit_devices_remote::v42::cua::{Delivery, Format, Observation, Receipt, Target};
use serde_json::{Value, json};

pub(super) async fn advertise(session: &V42ControlSession, usable: &mut Vec<String>) {
    if session.negotiated("act", &["steps", "call_id"]).await {
        usable.extend([
            CapabilityState::REMOTE_BATCH.into(),
            CapabilityState::SEMANTIC_REFS.into(),
        ]);
    }
}

pub(super) fn supported(usable: &[String], connect: bool) -> Vec<String> {
    let mut supported = vec!["observe".into(), "act".into(), "stream".into()];
    if connect {
        supported.insert(0, "connect".into());
    }
    supported.extend(
        usable
            .iter()
            .filter(|s| {
                matches!(
                    s.as_str(),
                    CapabilityState::REMOTE_BATCH | CapabilityState::SEMANTIC_REFS
                )
            })
            .cloned(),
    );
    supported
}

fn unsupported(reason: &str) -> AdapterStepOutcome {
    AdapterStepOutcome::rejected("unsupported_step", reason)
}

struct Request {
    body: Value,
    // A submitted text operation emits one extra Enter inside the same batch.
    // Only acknowledge the caller's step when its last wire step was confirmed.
    ends: Vec<usize>,
}

fn request(env: &ActionEnvelope) -> Result<Request, AdapterStepOutcome> {
    use ActionStep::*;
    use CoordinateMode::*;
    let crop = env
        .frame_ref
        .as_ref()
        .is_some_and(|f| f.transform.crop_bounds.is_some());
    let mode = match env.coordinate_mode {
        TargetPixels => "target_pixels",
        ImagePixels => "image_pixels",
        CropPixels => "crop_pixels",
        Normalized1000 | Normalized01 if crop => "roi_normalized_1000",
        _ => "target_normalized_1000",
    };
    let coord = |value: f64| -> Result<f64, AdapterStepOutcome> {
        let v = if matches!(env.coordinate_mode, Normalized01 | TargetNormalized01) {
            value * 1000.
        } else {
            value
        };
        if !v.is_finite() {
            return Err(AdapterStepOutcome::rejected(
                "invalid_coordinates",
                "non-finite coordinate",
            ));
        }
        Ok(v)
    };
    let mut steps = Vec::with_capacity(env.steps.len());
    let mut ends = Vec::with_capacity(env.steps.len());
    for step in &env.steps {
        let mut item = match step {
            ClickRef {
                ref_id,
                button,
                count,
                modifiers,
            } => {
                json!({"op":"click_ref", "ref_id":ref_id, "button":button, "count":count, "modifiers":modifiers})
            }
            TypeRef { ref_id, text, .. } => {
                json!({"op":"type_ref", "ref_id":ref_id, "text":text, "newline_mode":"shift_enter"})
            }
            Move { x, y } => json!({"op":"move", "x":coord(*x)?, "y":coord(*y)?}),
            Click {
                x,
                y,
                button,
                count,
                modifiers,
            } => {
                json!({"op":"click", "x":coord(*x)?, "y":coord(*y)?, "button":button, "count":count, "modifiers":modifiers})
            }
            MouseDown {
                x: Some(x),
                y: Some(y),
                button,
            }
            | MouseUp {
                x: Some(x),
                y: Some(y),
                button,
            } => {
                let op = if matches!(step, MouseDown { .. }) {
                    "mouse_down"
                } else {
                    "mouse_up"
                };
                json!({"op":op, "x":coord(*x)?, "y":coord(*y)?, "button":button})
            }
            Drag {
                start_x,
                start_y,
                end_x,
                end_y,
                button,
                steps,
                duration_ms,
            } => {
                json!({"op":"drag", "x1":coord(*start_x)?, "y1":coord(*start_y)?, "x2":coord(*end_x)?, "y2":coord(*end_y)?, "button":button, "steps":steps, "duration_ms":duration_ms})
            }
            Scroll {
                x,
                y,
                delta_x,
                delta_y,
            } => {
                if x.is_some() != y.is_some()
                    || [*delta_x, *delta_y].into_iter().any(|d| {
                        !d.is_finite() || d.round() < i32::MIN as f64 || d.round() > i32::MAX as f64
                    })
                {
                    return Err(AdapterStepOutcome::rejected(
                        "invalid_input",
                        "invalid scroll point or delta",
                    ));
                }
                json!({"op":"scroll", "dx":delta_x.round() as i32, "dy":delta_y.round() as i32, "x":x.map(coord).transpose()?, "y":y.map(coord).transpose()?})
            }
            Key { keys } => json!({"op":"key", "keys":keys}),
            KeyDown { key } => json!({"op":"key_down", "key":key}),
            KeyUp { key } => json!({"op":"key_up", "key":key}),
            Type { text, .. } => json!({"op":"type", "text":text, "newline_mode":"shift_enter"}),
            Wait { duration_ms } => json!({"op":"wait", "ms":duration_ms}),
            _ => return Err(unsupported("action not representable in V42 desktop act")),
        };
        if let Some(fields) = item.as_object_mut() {
            fields.retain(|_, v| !v.is_null());
        }
        steps.push(item);
        if matches!(
            step,
            Type { submit: true, .. } | TypeRef { submit: true, .. }
        ) {
            steps.push(json!({"op":"key", "keys":["Return"]}));
        }
        ends.push(steps.len());
    }
    let mut body = json!({"call_id":env.call_id, "steps":steps});
    if env.steps.iter().any(ActionStep::has_point) && mode != "target_pixels" {
        body["coord_mode"] = json!(mode);
    }
    if env.observe_after {
        body["observe_after"] = json!(true);
    }
    if let Some(frame) = &env.frame_ref {
        let remote = frame.remote.as_ref().ok_or_else(|| {
            AdapterStepOutcome::rejected(
                "stale_observation",
                "frame was not registered with the remote kernel",
            )
        })?;
        let shot = remote
            .shot_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                AdapterStepOutcome::rejected("stale_observation", "missing remote shot_id")
            })?;
        body["shot_id"] = json!(shot);
        body["context_id"] = json!(remote.context_id);
        body["target_generation"] = json!(remote.target_generation);
    }
    if let Some(value) = env.override_human_takeover {
        body["override_soft_yield"] = json!(value);
    }
    Ok(Request { body, ends })
}

fn delivery_failure(err: RemoteDriverError) -> AdapterStepOutcome {
    let code = match err {
        RemoteDriverError::UnknownDelivery { .. } => {
            return AdapterStepOutcome::UncertainAfterDispatch {
                completed_steps: 0,
                first_unknown_step: 0,
                error_code: "unknown_delivery".into(),
                error_message: err.to_string(),
            };
        }
        RemoteDriverError::HumanTakeoverActive { .. } => "human_takeover_active",
        RemoteDriverError::Unsupported(_) => "unsupported_step",
        _ => "v42_not_dispatched",
    };
    AdapterStepOutcome::rejected(code, err.to_string())
}

fn receipt(mut remote: Receipt, ends: &[usize], missing_after: bool) -> ActionReceipt {
    let completed_steps = ends.partition_point(|end| *end <= remote.completed_steps as usize);
    // The host attaches a failed post-action capture to the last delivered step.
    let observe_after_error = if missing_after && remote.completed_steps == remote.total_steps {
        remote
            .step_results
            .last_mut()
            .and_then(|step| step.error.take())
            .map(|err| err.message)
    } else {
        None
    };
    let error = remote.step_results.into_iter().find_map(|step| step.error);
    let (delivery_status, outcome) = match remote.delivery_status {
        Delivery::NotDispatched => (DeliveryStatus::NotDispatched, "rejected"),
        Delivery::Accepted => (DeliveryStatus::Accepted, "accepted"),
        Delivery::ExecutedWithEvidence => (DeliveryStatus::ExecutedWithEvidence, "executed"),
        Delivery::Unknown => (DeliveryStatus::Unknown, "unknown_after_dispatch"),
    };
    ActionReceipt {
        call_id: remote.call_id,
        completed_steps,
        delivery_status,
        outcome: outcome.into(),
        paste: None,
        deduplicated: remote.deduplicated,
        error_code: error
            .as_ref()
            .map(|err| err.code.clone())
            .or_else(|| remote.revoked_by.as_ref().map(|_| "revoked".into())),
        error_message: error.map(|err| err.message).or(remote.revoked_by),
        first_unknown_step: remote
            .first_uncertain_step
            .map(|index| ends.partition_point(|end| *end <= index as usize)),
        cleanup_unconfirmed: remote
            .cleanup_unconfirmed
            .then(|| "remote input cleanup unconfirmed".into()),
        evidence_ref: None,
        observe_after_error,
    }
}

fn invalid(message: impl Into<String>) -> DeviceError {
    DeviceError::AdapterFailure {
        message: message.into(),
    }
}

impl V42DeviceAdapter {
    pub(super) async fn execute_cua(
        &self,
        batch: Dispatch<'_>,
    ) -> Result<(ActionReceipt, Option<AdapterObserveOutput>), AdapterStepOutcome> {
        let env = batch.envelope;
        let live = self
            .sessions
            .lock()
            .get(&env.binding.key)
            .cloned()
            .ok_or_else(|| AdapterStepOutcome::rejected("target_not_found", "V42 disconnected"))?;
        let session = live.session;
        if session.is_control_enabled().await == Some(false) {
            return Err(AdapterStepOutcome::rejected(
                "remote_control_disabled",
                "V42 remote control disabled",
            ));
        }
        if session
            .native_target()
            .await
            .map(Self::geometry)
            .is_none_or(|g| {
                g.source_px != batch.geometry.source_px || g.display_id != batch.geometry.display_id
            })
        {
            return Err(AdapterStepOutcome::rejected(
                "stale_observation",
                "V42 native display/window changed",
            ));
        }
        let Request { body, ends } = request(env)?;
        if batch.cancel.is_cancelled() {
            return Err(AdapterStepOutcome::rejected(
                "cancelled",
                "V42 batch cancelled",
            ));
        }
        let mut result = tokio::select! {
            biased;
            result = session.cua_act(body, || {
                if batch.cancel.is_cancelled() {
                    return Err(RemoteDriverError::NotDispatched { reason: "V42 batch cancelled".into() });
                }
                batch.fence.verify_live().map_err(|err| RemoteDriverError::NotDispatched { reason: err.to_string() })
            }) => result.map_err(delivery_failure)?,
            _ = batch.cancel.cancelled() => {
                let _ = session.disconnect().await;
                return Err(AdapterStepOutcome::UncertainAfterDispatch { completed_steps:0, first_unknown_step:0, error_code:"cancelled".into(), error_message:"V42 cancelled while awaiting receipt".into() });
            }
        };
        let observation = result.observation.take();
        let mut receipt = receipt(result, &ends, env.observe_after && observation.is_none());
        let after = observation.and_then(|obs| {
            match self.read_cua_image(obs, &ObserveOptions::default()) {
                Ok(output) => Some(output),
                Err(err) => {
                    receipt.observe_after_error = Some(err.to_string());
                    None
                }
            }
        });
        Ok((receipt, after))
    }

    pub(super) async fn observe_cua(
        &self,
        session: &V42ControlSession,
        opts: &ObserveOptions,
        cancel: CancellationToken,
    ) -> Result<AdapterObserveOutput, DeviceError> {
        let format = if opts.encoding == FrameEncoding::Jpeg {
            "jpeg"
        } else {
            "png"
        };
        let mut body = json!({"include_image":true,"format":format, "register_shot":!opts.passive});
        if opts.include_accessibility || opts.overlay == Some(ObserveOverlay::Numbered) {
            body["include_a11y"] = json!(true);
        }
        if let Some(overlay) = opts.overlay {
            body["overlay"] = json!(overlay);
        }
        if let Some(roi) = opts.roi {
            body["roi"] = json!(roi);
        }
        if let Some(quality) = opts.quality
            && format == "jpeg"
        {
            body["jpeg_quality"] = json!(quality);
        }
        if let Some((w, h)) = opts.max_size.filter(|&(w, h)| w > 0 && h > 0) {
            let target = session
                .native_target()
                .await
                .ok_or_else(|| invalid("missing V42 native geometry"))?;
            let (sw, sh) = opts
                .roi
                .map_or((target.width, target.height), |r| (r.width, r.height));
            let scale = (w as f64 / sw as f64).min(h as f64 / sh as f64).min(1.);
            body["max_long_edge"] = json!((sw.max(sh) as f64 * scale).floor().max(1.) as u32);
        }
        let observation = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(DeviceError::Cancelled { reason:"V42 observe cancelled".into() }),
            result = session.cua_observe(body) => result.map_err(Self::map_remote_error)?,
        };
        self.read_cua_image(observation, opts)
    }

    fn read_cua_image(
        &self,
        obs: Observation,
        opts: &ObserveOptions,
    ) -> Result<AdapterObserveOutput, DeviceError> {
        let g = obs.geometry;
        let mut geometry =
            build_target_geometry(g.width, g.height, (g.origin_x, g.origin_y), None, 1);
        geometry.display_id = match g.kind {
            Target::Display => g.display_id.map(|id| id.to_string()),
            Target::Window => g
                .display_id
                .zip(g.window_id)
                .map(|(display, window)| format!("{display}/window:{window}")),
        };
        geometry.rotation = g.rotation_deg;
        geometry.dpi = g.scale_percent as f32 * 0.96;
        if let Some(content) = g.content_rect {
            geometry.content_rect = content;
        }
        let bounds = Rect {
            x: 0,
            y: 0,
            width: g.width,
            height: g.height,
        };
        if !bounds.contains_rect(geometry.content_rect)
            || g.crop_bounds.is_some_and(|r| !bounds.contains_rect(r))
            || g.crop_bounds.unwrap_or(bounds) != opts.roi.unwrap_or(bounds)
        {
            return Err(invalid("V42 observation geometry or ROI mismatch"));
        }
        let encoded = obs
            .image_base64
            .ok_or_else(|| invalid("V42 observation missing image"))?;
        let data = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|e| invalid(e.to_string()))?;
        if obs.image_bytes.is_some_and(|n| n as usize != data.len()) {
            return Err(invalid("V42 image length mismatch"));
        }
        let reader = image::ImageReader::new(std::io::Cursor::new(&data))
            .with_guessed_format()
            .map_err(|e| invalid(e.to_string()))?;
        let encoding = match (obs.format, reader.format()) {
            (Some(Format::Png), Some(image::ImageFormat::Png)) => FrameEncoding::Png,
            (Some(Format::Jpeg), Some(image::ImageFormat::Jpeg)) => FrameEncoding::Jpeg,
            _ => return Err(invalid("V42 image format mismatch")),
        };
        let (width, height) = reader
            .into_dimensions()
            .map_err(|e| invalid(e.to_string()))?;
        if g.delivered_width.is_some_and(|w| w != width)
            || g.delivered_height.is_some_and(|h| h != height)
        {
            return Err(invalid("V42 image dimensions mismatch"));
        }
        let (bytes, encoding) = if opts.encoding == FrameEncoding::RgbaRaw {
            (
                divekit_frame::decode_rgba_image(&data)
                    .map_err(invalid)?
                    .into_raw(),
                FrameEncoding::RgbaRaw,
            )
        } else {
            (data, encoding)
        };
        let accessibility = obs.a11y.map_or_else(AxSummary::default, |tree| AxSummary {
            status: AxStatus::Ok,
            sampled_at_ms: obs.captured_at_ms,
            window_id: geometry.display_id.clone(),
            detail: tree
                .truncation_reason
                .or_else(|| tree.truncated.then(|| "truncated".into())),
            nodes: tree
                .nodes
                .into_iter()
                .map(|n| AxNodeSummary {
                    node_ref: n.ref_id,
                    role: n.role,
                    label: n.name,
                    bounds: n.bounds,
                    value: None,
                    is_password: false,
                    states: [
                        n.enabled.then_some("enabled"),
                        n.focused.then_some("focused"),
                    ]
                    .into_iter()
                    .flatten()
                    .map(str::to_owned)
                    .collect(),
                })
                .collect(),
            ..Default::default()
        });
        let id = if opts.passive {
            0
        } else {
            self.obs_seq.fetch_add(1, Ordering::Relaxed) + 1
        };
        Ok(AdapterObserveOutput {
            remote: Some(RemoteFrame {
                shot_id: obs.shot_id,
                context_id: obs.context_id,
                target_generation: obs.target_generation,
                geometry_rev: obs.geometry_rev,
            }),
            observation_id: id,
            source_seq: id,
            captured_at_ms: obs.captured_at_ms,
            geometry,
            encoding,
            bytes: bytes.into(),
            width,
            height,
            accessibility,
            crop_applied: g.crop_bounds,
            pointer: None,
            active_window_title: None,
        })
    }
}
