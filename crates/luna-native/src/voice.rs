use std::path::PathBuf;
use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_core::voice::{self, Source, TrackEnd, VoiceServer};

use crate::errors::VoiceError;

fn to_py_err(error: voice::VoiceError) -> PyErr {
    VoiceError::new_err(error.to_string())
}

/// One voice connection; see `luna.voice` for the gateway handshake around it.
#[pyclass(frozen, module = "luna._native")]
pub struct VoiceCall {
    inner: Arc<voice::VoiceCall>,
}

#[pymethods]
impl VoiceCall {
    #[new]
    fn new() -> Self {
        let _guard = pyo3_async_runtimes::tokio::get_runtime().enter();
        Self { inner: Arc::new(voice::VoiceCall::new()) }
    }

    #[pyo3(signature = (*, guild_id, channel_id, user_id, session_id, endpoint, token))]
    #[expect(clippy::too_many_arguments)]
    fn connect<'py>(
        &self,
        py: Python<'py>,
        guild_id: u64,
        channel_id: u64,
        user_id: u64,
        session_id: String,
        endpoint: String,
        token: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let call = Arc::clone(&self.inner);
        let server = VoiceServer { guild_id, channel_id, user_id, session_id, endpoint, token };
        pyo3_async_runtimes::tokio::future_into_py(py, async move { call.connect(server).await.map_err(to_py_err) })
    }

    /// Plays a file path or in-memory audio, replacing the current track.
    #[pyo3(signature = (*, path = None, data = None))]
    fn play<'py>(&self, py: Python<'py>, path: Option<PathBuf>, data: Option<Vec<u8>>) -> PyResult<Bound<'py, PyAny>> {
        let source = match (path, data) {
            (Some(path), None) => Source::File(path),
            (None, Some(data)) => Source::Bytes(data),
            _ => return Err(PyValueError::new_err("pass exactly one of path and data")),
        };
        let call = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            call.play(source).await.map(|inner| Track { inner }).map_err(to_py_err)
        })
    }

    /// Starts hearing the channel; nobody is heard until the listener's `allow` names them.
    fn listen<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let call = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(VoiceListener { inner: call.listen().await }) })
    }

    fn stop<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let call = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            call.stop().await;
            Ok(())
        })
    }

    fn set_mute<'py>(&self, py: Python<'py>, mute: bool) -> PyResult<Bound<'py, PyAny>> {
        let call = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            call.set_mute(mute).await;
            Ok(())
        })
    }

    fn leave<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let call = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            call.leave().await;
            Ok(())
        })
    }
}

#[pyclass(frozen, module = "luna._native")]
pub struct Track {
    inner: voice::Track,
}

#[pymethods]
impl Track {
    fn pause(&self) -> PyResult<()> {
        self.inner.pause().map_err(to_py_err)
    }

    fn resume(&self) -> PyResult<()> {
        self.inner.resume().map_err(to_py_err)
    }

    fn stop(&self) -> PyResult<()> {
        self.inner.stop().map_err(to_py_err)
    }

    fn set_volume(&self, volume: f32) -> PyResult<()> {
        if !volume.is_finite() || volume < 0.0 {
            return Err(PyValueError::new_err("volume must be a non-negative number"));
        }
        self.inner.set_volume(volume).map_err(to_py_err)
    }

    /// Resolves to `"finished"`, `"stopped"` or `"failed"`.
    fn ended<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let track = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(match track.ended().await {
                TrackEnd::Finished => "finished",
                TrackEnd::Stopped => "stopped",
                TrackEnd::Failed => "failed",
            })
        })
    }
}

/// What a call hears; see `VoiceCall.listen`.
#[pyclass(frozen, module = "luna._native")]
pub struct VoiceListener {
    inner: Arc<voice::Listener>,
}

#[pymethods]
impl VoiceListener {
    /// Replaces the members who may be heard. Everyone else's audio is dropped undecoded.
    fn allow(&self, user_ids: Vec<u64>) {
        self.inner.allow(user_ids);
    }

    /// Resolves to `(user_id, pcm)` for the next utterance, or `None` once the call is gone.
    /// `pcm` is signed 16-bit little-endian mono at `sample_rate`.
    fn next<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let listener = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(listener.next().await.map(|utterance| {
                let pcm: Vec<u8> = utterance.pcm.iter().flat_map(|sample| sample.to_le_bytes()).collect();
                (utterance.user_id, Python::attach(|py| PyBytes::new(py, &pcm).unbind()))
            }))
        })
    }

    #[classattr]
    fn sample_rate() -> u32 {
        voice::SAMPLE_RATE
    }
}
