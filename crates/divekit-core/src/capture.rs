//! Commit captures while holding the owner's existing target lock. Never hold it across I/O.
use crate::{
    AdapterObserveOutput, Binding, DeviceError, FrameRef, FrameTransform, ObserveOptions,
    ObservedFrame, Rect, TargetGeometry,
};
use std::collections::VecDeque;

#[derive(Clone, Copy)]
pub struct EvidenceBaseline<'a> {
    pub binding: &'a Binding,
    pub baseline: u64,
    pub started_at_ms: u64,
}

pub struct CaptureCommit {
    pub frame_ref: FrameRef,
    pub changed: bool,
    pub late: bool,
}

impl CaptureCommit {
    pub fn writer_update(&self) -> Option<Option<u64>> {
        match self.frame_ref.observation_id {
            0 => self.changed.then_some(None),
            id => Some(Some(id)),
        }
    }
}

impl CaptureHistory {
    pub fn latest_writer(&self) -> u64 {
        self.writers.back().map_or(0, |frame| frame.observation_id)
    }

    pub fn issued(&self, frame: &FrameRef) -> bool {
        self.writers.iter().rev().any(|issued| issued == frame)
    }

    pub fn source_seq(&self) -> u64 {
        self.source_seq
    }

    /// `binding` and `capture_seq` are taken before starting the capture. The
    /// caller rechecks connection liveness/generation under this same lock.
    pub fn commit(
        &mut self,
        current: &mut Option<TargetGeometry>,
        binding: Binding,
        capture_seq: u64,
        output: &mut AdapterObserveOutput,
        options: &ObserveOptions,
        capacity: usize,
    ) -> Result<CaptureCommit, DeviceError> {
        self.commit_with_limit(
            current,
            binding,
            capture_seq,
            output,
            options,
            (capacity != 0).then_some(capacity),
        )
    }

    pub(crate) fn commit_with_limit(
        &mut self,
        current: &mut Option<TargetGeometry>,
        mut binding: Binding,
        capture_seq: u64,
        output: &mut AdapterObserveOutput,
        options: &ObserveOptions,
        capacity: Option<usize>,
    ) -> Result<CaptureCommit, DeviceError> {
        let stale = || DeviceError::StaleObservation {
            reason: format!(
                "capture {capture_seq} on '{}' superseded during observe",
                binding.key
            ),
        };
        let late = self.committed > capture_seq;
        let current_rev = current.as_ref().map_or(0, |g| g.rev);
        let changed = current_rev == 0
            || current
                .as_ref()
                .is_none_or(|g| !GeometrySignature::matches(g, &output.geometry));
        // A revision change across a capture can include A → B → A.
        if (!options.passive && self.writer_capture > capture_seq)
            || (changed && (late || current_rev != binding.geometry_rev))
            || current_rev > binding.geometry_rev.saturating_add(1)
        {
            return Err(stale());
        }
        binding.geometry_rev = if changed {
            current_rev.saturating_add(1)
        } else {
            current_rev.max(1)
        };
        output.geometry.rev = binding.geometry_rev;
        if changed {
            *current = Some(output.geometry.clone());
            self.writers.clear();
        }
        if !late {
            self.committed = capture_seq;
            self.source_seq = output.source_seq;
        }
        let frame_ref = FrameRef {
            remote: output.remote.take(),
            binding,
            observation_id: if options.passive {
                0
            } else {
                output.observation_id
            },
            source_seq: output.source_seq,
            captured_at_ms: output.captured_at_ms,
            passive: options.passive,
            transform: FrameTransform {
                delivered_px: (output.width, output.height),
                source_px: output.geometry.source_px,
                content_rect: output.geometry.content_rect,
                crop_bounds: output.crop_applied,
                rotation: output.geometry.rotation,
            },
        };

        if frame_ref.observation_id > 0 {
            self.writer_capture = capture_seq;
            if capacity != Some(0) {
                if capacity.is_some_and(|cap| self.writers.len() >= cap) {
                    self.writers.pop_front();
                }
                self.writers.push_back(frame_ref.clone());
            }
        }
        Ok(CaptureCommit {
            frame_ref,
            changed,
            late,
        })
    }
}

impl AdapterObserveOutput {
    pub fn verify_evidence(&self, evidence: EvidenceBaseline<'_>) -> Result<(), DeviceError> {
        let EvidenceBaseline {
            baseline,
            started_at_ms,
            ..
        } = evidence;
        if (baseline > 0 && self.source_seq > 0 && self.source_seq <= baseline)
            || (self.captured_at_ms > 0 && self.captured_at_ms < started_at_ms)
        {
            return Err(DeviceError::StaleObservation {
                reason: format!(
                    "stale_post_action_frame: source_seq={} (pre={baseline}), captured_at_ms={} (action_started_at_ms={started_at_ms})",
                    self.source_seq, self.captured_at_ms
                ),
            });
        }
        Ok(())
    }

    pub fn into_frame(self, frame_ref: FrameRef, options: &ObserveOptions) -> ObservedFrame {
        ObservedFrame {
            frame_ref,
            encoding: self.encoding,
            width: self.width,
            height: self.height,
            bytes: self.bytes,
            pointer: self.pointer,
            active_window_title: self.active_window_title,
            accessibility: if !options.include_accessibility {
                divekit_contract::AxSummary::default()
            } else if self.accessibility.status == divekit_contract::AxStatus::NotRequested {
                divekit_contract::AxSummary {
                    status: divekit_contract::AxStatus::Unavailable,
                    ..Default::default()
                }
            } else {
                self.accessibility
            },
        }
    }
}

#[derive(Default)]
pub struct CaptureHistory {
    committed: u64,
    source_seq: u64,
    writer_capture: u64,
    // Only issued references, never image payloads. Passive previews cannot evict a writer.
    writers: VecDeque<FrameRef>,
}

/// Compact geometric signature used to block stale/ABA frames whose
/// crop, DPI, content rect, source dimensions, or origin diverged from a
/// consumer's subscribed geometry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeometrySignature {
    source_px: (u32, u32),
    logical_px: (u32, u32),
    display_id: Option<String>,
    origin_px: (i32, i32),
    crop: Option<Rect>,
    content_rect: Rect,
    dpi_bits: u32,
    rotation: u16,
}

impl GeometrySignature {
    pub fn matches(left: &TargetGeometry, right: &TargetGeometry) -> bool {
        Self::from_geometry(left) == Self::from_geometry(right)
    }

    pub fn from_geometry(g: &TargetGeometry) -> Self {
        Self {
            source_px: g.source_px,
            logical_px: g.logical_px,
            display_id: g.display_id.clone(),
            origin_px: g.origin_px,
            crop: g.crop,
            content_rect: g.content_rect,
            dpi_bits: g.dpi.to_bits(),
            rotation: g.rotation,
        }
    }
}
