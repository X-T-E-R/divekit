//! E1 and device actions share elementary desktop lowering. Timed drags, button
//! selection, modifier wrapping and horizontal/unbounded scrolling are device extensions.
use crate::{ActionStep, AdapterStepOutcome};
use divekit_contract::{CoreAction, MouseButton, NormPoint, Primitive, Target};
use divekit_desktop::control::desktop_ops::{ResolvedCoreOp, core_action_to_primitive};
use std::time::Duration;

pub(super) enum LoweredOp {
    Primitive(Primitive),
    Wait(Duration),
    ReleaseAll,
}

fn append(ops: &mut Vec<LoweredOp>, action: CoreAction) -> Result<(), String> {
    match core_action_to_primitive(&action)? {
        ResolvedCoreOp::Wait(wait) => ops.push(LoweredOp::Wait(wait)),
        ResolvedCoreOp::ReleaseAll => ops.push(LoweredOp::ReleaseAll),
        ResolvedCoreOp::Primitives(primitives) => {
            ops.extend(primitives.into_iter().map(LoweredOp::Primitive))
        }
        ResolvedCoreOp::Inspect => return Err("unexpected inspection in input batch".into()),
    }
    Ok(())
}

pub(super) fn lower_step(
    step: &ActionStep,
    index: usize,
    point: impl Fn(f64, f64) -> Result<NormPoint, String>,
) -> Result<Vec<LoweredOp>, AdapterStepOutcome> {
    let mut ops = Vec::new();
    let reject = |code: &str, message: String| {
        AdapterStepOutcome::rejected(code, format!("step {index}: {message}"))
    };
    let point = |x, y| point(x, y).map_err(|e| reject("invalid_coordinates", e));
    let add = |ops: &mut Vec<LoweredOp>, action| {
        append(ops, action).map_err(|e| reject("invalid_input", e))
    };
    match step {
        ActionStep::Move { x, y } => add(
            &mut ops,
            CoreAction::Move {
                target: Target::Point(point(*x, *y)?),
            },
        )?,
        ActionStep::Click {
            x,
            y,
            button,
            count,
            modifiers,
        } => {
            let target = Target::Point(point(*x, *y)?);
            if modifiers.iter().any(|m| {
                m.trim().is_empty()
                    || m.contains('+')
                    || divekit_desktop::control::normalize_hotkey_chord(m).is_some()
            }) {
                return Err(reject(
                    "unsupported_modifier",
                    "invalid click modifiers".into(),
                ));
            }
            if *count > 0 {
                for key in modifiers {
                    add(&mut ops, CoreAction::KeyDown { key: key.clone() })?;
                }
                add(
                    &mut ops,
                    CoreAction::Click {
                        target,
                        button: *button,
                        count: *count,
                    },
                )?;
                for key in modifiers.iter().rev() {
                    add(&mut ops, CoreAction::KeyUp { key: key.clone() })?;
                }
            }
        }
        ActionStep::MouseDown { x, y, button } | ActionStep::MouseUp { x, y, button } => {
            let target = match (x, y) {
                (Some(x), Some(y)) => Some(Target::Point(point(*x, *y)?)),
                (None, None) => None,
                _ => {
                    return Err(reject(
                        "invalid_input",
                        "pointer coordinates require both x and y".into(),
                    ));
                }
            };
            let button = *button;
            add(
                &mut ops,
                if matches!(step, ActionStep::MouseDown { .. }) {
                    CoreAction::MouseDown { target, button }
                } else {
                    CoreAction::MouseUp { target, button }
                },
            )?;
        }
        ActionStep::Drag {
            start_x,
            start_y,
            end_x,
            end_y,
            button,
            duration_ms,
            steps: None,
        } => {
            let from = point(*start_x, *start_y)?;
            let to = point(*end_x, *end_y)?;
            if let Some(dur) = duration_ms.filter(|&d| d > 0) {
                add(
                    &mut ops,
                    CoreAction::MouseDown {
                        target: Some(Target::Point(from)),
                        button: *button,
                    },
                )?;
                let segments = ((dur / 16).clamp(2, 32)) as usize;
                let step_wait = Duration::from_millis((dur / segments as u64).max(1));
                for s in 1..=segments {
                    let t = (s as f64) / (segments as f64);
                    ops.push(LoweredOp::Wait(step_wait));
                    ops.push(LoweredOp::Primitive(Primitive::Move {
                        point: NormPoint {
                            x: from.x + (to.x - from.x) * t,
                            y: from.y + (to.y - from.y) * t,
                        },
                    }));
                }
                add(
                    &mut ops,
                    CoreAction::MouseUp {
                        target: None,
                        button: *button,
                    },
                )?;
            } else if *button == MouseButton::Left {
                add(
                    &mut ops,
                    CoreAction::Drag {
                        from: Target::Point(from),
                        to: Target::Point(to),
                    },
                )?;
            } else {
                ops.push(LoweredOp::Primitive(Primitive::Drag {
                    from,
                    to,
                    button: *button,
                }));
            }
        }
        ActionStep::Scroll {
            x: Some(x),
            y: Some(y),
            delta_x,
            delta_y,
        } => {
            if !delta_x.is_finite() || !delta_y.is_finite() {
                return Err(reject("invalid_input", "non-finite scroll deltas".into()));
            }
            let target = point(*x, *y)?;
            let dy = delta_y.round() as i32;
            let dx = delta_x.round() as i32;
            if dy != 0 {
                ops.push(LoweredOp::Primitive(Primitive::Scroll {
                    target,
                    delta: dy,
                }));
            }
            if dx != 0 {
                add(
                    &mut ops,
                    CoreAction::KeyDown {
                        key: "Shift".into(),
                    },
                )?;
                ops.push(LoweredOp::Primitive(Primitive::Scroll {
                    target,
                    delta: dx,
                }));
                add(
                    &mut ops,
                    CoreAction::KeyUp {
                        key: "Shift".into(),
                    },
                )?;
            }
        }
        ActionStep::Type { text, submit } => {
            if !text.is_empty() {
                add(&mut ops, CoreAction::Text(text.clone()))?;
            }
            if *submit {
                add(
                    &mut ops,
                    CoreAction::Key {
                        chord: vec!["Return".into()],
                    },
                )?;
            }
        }
        ActionStep::Key { keys } => add(
            &mut ops,
            CoreAction::Key {
                chord: keys.clone(),
            },
        )?,
        ActionStep::KeyDown { key } => add(&mut ops, CoreAction::KeyDown { key: key.clone() })?,
        ActionStep::KeyUp { key } => add(&mut ops, CoreAction::KeyUp { key: key.clone() })?,
        ActionStep::HoldKey { key, duration_ms } => {
            add(&mut ops, CoreAction::KeyDown { key: key.clone() })?;
            add(&mut ops, CoreAction::WaitMs(*duration_ms))?;
            add(&mut ops, CoreAction::KeyUp { key: key.clone() })?;
        }
        ActionStep::Wait { duration_ms } => add(&mut ops, CoreAction::WaitMs(*duration_ms))?,
        ActionStep::ReleaseAll => add(&mut ops, CoreAction::ReleaseAll)?,
        _ => {
            return Err(reject(
                "unsupported_step",
                "not supported on local-desktop target".into(),
            ));
        }
    }
    Ok(ops)
}
