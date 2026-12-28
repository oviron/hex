//! Programmatic dictation endings and microphone-loss recovery.

use std::collections::VecDeque;
use std::sync::mpsc::TrySendError;

use crate::dictation::DictationClip;
use crate::dictation::service::{
    Completion, MICROPHONE_LOST, TerminalOutcome, remember_completion,
};
use crate::transcription::engine::Partial;

use super::{LostProgrammaticDictation, ProgrammaticDictation};

pub(super) fn log_programmatic_ended(active: Option<ProgrammaticDictation>, outcome: &str) {
    if let Some(active) = active {
        tracing::warn!(
            dictation_id = active.id,
            source = active.source,
            outcome,
            "programmatic dictation ended"
        );
    }
}

/// Hands a client its recording's text so far. A full queue drops it, as on
/// Linux and Windows: the next text carries all of it. A client that left
/// gets no more; the stream itself runs on until the recording ends.
pub(super) fn forward_partial(active: &mut ProgrammaticDictation, partial: Partial) {
    if let Some(partials) = &active.partials
        && let Err(TrySendError::Disconnected(_)) = partials.try_send(partial)
    {
        active.partials = None;
        active._live_text = None;
    }
}

/// Ends a programmatic capture the microphone cut short. The audio delivered
/// before the loss waits for the owner's `/finish`; without any, `/finish`
/// answers `microphone-lost`.
pub(super) fn programmatic_microphone_lost(
    active: Option<ProgrammaticDictation>,
    kept: Option<DictationClip>,
    outcome: &str,
    lost: &mut Option<LostProgrammaticDictation>,
    completions: &mut VecDeque<Completion>,
) {
    let Some(active) = active else {
        return;
    };
    let Some(mut clip) = kept else {
        remember_completion(
            completions,
            Completion {
                id: active.id,
                owner_token: active.owner_token.clone(),
                outcome: TerminalOutcome::Finished(Err(MICROPHONE_LOST.into())),
            },
        );
        log_programmatic_ended(Some(active), outcome);
        return;
    };
    // A held clip must not defer background work until the owner finishes, nor
    // keep its live stream open on the engine: `/finish` decodes the audio.
    drop(clip.take_capture_marker());
    drop(clip.take_stream());
    drop(clip.take_pause_chunks());
    tracing::warn!(
        dictation_id = active.id,
        source = active.source,
        outcome,
        duration_ms = clip.duration_ms(),
        "programmatic dictation kept its audio after a microphone loss"
    );
    let previous = lost.replace(LostProgrammaticDictation {
        id: active.id,
        owner_token: active.owner_token,
        source: active.source,
        lease_deadline: active.lease_deadline,
        clip,
        remote: active.remote,
    });
    if let Some(previous) = previous {
        tracing::warn!(
            dictation_id = previous.id,
            source = previous.source,
            outcome = "superseded",
            "programmatic dictation ended"
        );
        remember_completion(
            completions,
            Completion {
                id: previous.id,
                owner_token: previous.owner_token,
                outcome: TerminalOutcome::Finished(Err(MICROPHONE_LOST.into())),
            },
        );
    }
}
