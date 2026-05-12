//! Python bindings for quix-streams (callback mode).
//!
//! # Example
//! ```python
//! import quixstreams_rs as qx
//!
//! app = qx.Application(
//!     broker_address="localhost:9092",
//!     consumer_group="my-pipeline",
//!     state_dir="/tmp/quix-state",
//! )
//!
//! def process(value, key, timestamp, state):
//!     count = state.get("count", 0) + 1
//!     state.set("count", count)
//!     return {"count": count, **value}
//!
//! app.dataframe("input-topic") \
//!    .map(process) \
//!    .to_topic("output-topic")
//!
//! app.run()
//! ```

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString};
use quix_state::transaction::PartitionTransaction;
use serde_json::Value;
use std::time::Duration;

// ─── State ─────────────────────────────────────────────────────

/// A handle to the current per-partition RocksDB transaction.
///
/// Only valid during a single callback invocation. All get/set
/// operations go directly to RocksDB through the live transaction.
///
/// # Safety
/// `PyState` holds a raw pointer to the `PartitionTransaction`
/// that lives on the stack during the `map_stateful` closure.
/// The Python callback runs synchronously with the GIL held,
/// so the pointer is valid for the duration of the call.
#[pyclass(name = "State")]
pub struct PyState {
    /// Raw pointer to the live PartitionTransaction.
    tx: usize,
}

#[pymethods]
impl PyState {
    /// Get a value from state. Returns `default` if key not found.
    #[pyo3(signature = (key, default = None))]
    fn get(&self, key: &str, default: Option<PyObject>) -> PyResult<PyObject> {
        let tx = self.tx();
        match tx.get(key.as_bytes()) {
            Ok(Some(bytes)) => Python::with_gil(|py| bytes_to_py(py, &bytes)),
            Ok(None) => Ok(default.unwrap_or_else(|| Python::with_gil(|py| py.None()))),
            Err(e) => Err(py_err(e)),
        }
    }

    /// Set a value in state. Accepts int, float, str, dict, list.
    fn set(&mut self, key: &str, value: PyObject) -> PyResult<()> {
        let tx = self.tx_mut();
        let bytes = Python::with_gil(|py| py_to_bytes(py, &value))?;
        tx.set(key.as_bytes().to_vec(), bytes);
        Ok(())
    }

    /// Delete a key from state.
    fn delete(&mut self, key: &str) {
        self.tx_mut().delete(key.as_bytes().to_vec());
    }
}

impl PyState {
    fn tx(&self) -> &PartitionTransaction {
        unsafe { &*(self.tx as *const PartitionTransaction) }
    }

    fn tx_mut(&self) -> &mut PartitionTransaction {
        unsafe { &mut *(self.tx as *mut PartitionTransaction) }
    }
}

// ─── DataFrame ─────────────────────────────────────────────────

#[pyclass(name = "DataFrame")]
pub struct PyDataFrame {
    source_topic: String,
    callbacks: Vec<PyObject>,
    sink: Option<PySink>,
}

enum PySink {
    Topic(String),
    Print,
}

#[pymethods]
impl PyDataFrame {
    /// Add a map callback: `callback(value: dict, state: State) -> dict`.
    fn map(&mut self, callback: PyObject) {
        self.callbacks.push(callback);
    }

    fn to_topic(&mut self, topic: &str) {
        self.sink = Some(PySink::Topic(topic.to_string()));
    }

    fn print(&mut self) {
        self.sink = Some(PySink::Print);
    }
}

impl PyDataFrame {
    fn new(source_topic: String) -> Self {
        Self { source_topic, callbacks: Vec::new(), sink: None }
    }
}

// ─── Application ───────────────────────────────────────────────

#[pyclass(name = "Application")]
pub struct PyApplication {
    config: quix_stream::app::ApplicationConfig,
    dataframes: Vec<PyDataFrame>,
}

#[pymethods]
impl PyApplication {
    #[new]
    #[pyo3(signature = (
        broker_address = "localhost:9092",
        consumer_group = "quixstreams-python",
        auto_offset_reset = "latest",
        commit_interval_ms = 5000_u64,
        state_dir = "/tmp/quix-state",
        use_changelog = false,
        processing_guarantee = "at_least_once",
        metrics_port = 9090_u16,
    ))]
    fn new(
        broker_address: &str,
        consumer_group: &str,
        auto_offset_reset: &str,
        commit_interval_ms: u64,
        state_dir: &str,
        use_changelog: bool,
        processing_guarantee: &str,
        metrics_port: u16,
    ) -> Self {
        let guarantee = match processing_guarantee {
            "exactly_once" => quix_core::types::ProcessingGuarantee::ExactlyOnce,
            _ => quix_core::types::ProcessingGuarantee::AtLeastOnce,
        };

        Self {
            config: quix_stream::app::ApplicationConfig {
                broker_address: broker_address.to_string(),
                consumer_group: consumer_group.to_string(),
                auto_offset_reset: auto_offset_reset.to_string(),
                commit_interval: Duration::from_millis(commit_interval_ms),
                processing_guarantee: guarantee,
                state_dir: std::path::PathBuf::from(state_dir),
                use_changelog_topics: use_changelog,
                metrics_port,
                ..Default::default()
            },
            dataframes: Vec::new(),
        }
    }

    /// Define a streaming pipeline from a Kafka topic.
    fn dataframe(&mut self, topic: &str) -> PyResult<Py<PyDataFrame>> {
        let df = PyDataFrame::new(topic.to_string());
        Python::with_gil(|py| Py::new(py, df))
    }

    /// Run the application. Blocks until the process receives SIGINT/SIGTERM.
    fn run(&mut self) -> PyResult<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .map_err(|e| py_err(e))?;

        let config = self.config.clone();
        let pipelines: Vec<_> = std::mem::take(&mut self.dataframes)
            .into_iter()
            .enumerate()
            .map(|(idx, df)| {
                let sink = df.sink.ok_or_else(|| {
                    pyo3::exceptions::PyRuntimeError::new_err(
                        "DataFrame missing sink. Call .to_topic() or .print()."
                    )
                })?;
                Ok((idx, df.source_topic, df.callbacks, sink))
            })
            .collect::<PyResult<Vec<_>>>()?;

        rt.block_on(async move {
            let mut app = quix_stream::app::Application::new(config.clone())
                .map_err(py_err)?;

            for (idx, source_topic, callbacks, sink) in pipelines {

                let topic = quix_core::types::Topic::new(&source_topic);
                let store_name = format!("py-state-{}", idx);
                let store_ref = app.state_store(&store_name).map_err(py_err)?;

                let mut sdf = app.dataframe(&topic);

                // Wrap each Python callback into a map_stateful operator
                for cb in callbacks {
                    let sr = store_ref.clone();

                    sdf = sdf.map_stateful(sr, move |value: Value, tx: &mut PartitionTransaction| {
                        // SAFETY: tx lives on the stack during this synchronous callback.
                        let state = PyState { tx: tx as *mut PartitionTransaction as usize };

                        Python::with_gil(|py| -> Value {
                            let py_value = match json_value_to_py(py, &value) {
                                Ok(v) => v,
                                Err(e) => {
                                    tracing::error!("JSON→Python error: {}", e);
                                    return value;
                                }
                            };

                            let state_obj = match Py::new(py, state) {
                                Ok(s) => s,
                                Err(e) => {
                                    tracing::error!("PyState creation error: {}", e);
                                    return value;
                                }
                            };

                            match cb.call1(py, (py_value, state_obj)) {
                                Ok(result) => py_to_json_value(py, &result).unwrap_or(value),
                                Err(e) => {
                                    tracing::error!("Python callback error: {}", e);
                                    value
                                }
                            }
                        })
                    });
                }

                // Finalize pipeline
                let pipeline = match sink {
                    PySink::Topic(name) => {
                        let output = quix_core::types::Topic::new(name);
                        let producer = app.producer().await.map_err(py_err)?;
                        sdf.to_topic(&output, producer).map_err(py_err)?
                    }
                    PySink::Print => sdf.print().map_err(py_err)?,
                };

                app.add_pipeline(pipeline);
            }

            app.run().await.map_err(py_err)
        })
    }
}

// ─── JSON ↔ Python conversion ──────────────────────────────────

fn py_err(e: impl std::fmt::Display) -> PyErr {
    pyo3::exceptions::PyRuntimeError::new_err(format!("{}", e))
}

fn bytes_to_py(py: Python<'_>, bytes: &[u8]) -> PyResult<PyObject> {
    if let Ok(v) = serde_json::from_slice::<Value>(bytes) {
        return json_value_to_py(py, &v);
    }
    if let Ok(s) = String::from_utf8(bytes.to_vec()) {
        return Ok(PyString::new(py, &s).into());
    }
    Ok(py.None())
}

fn py_to_bytes(py: Python<'_>, obj: &PyObject) -> PyResult<Vec<u8>> {
    serde_json::to_vec(&py_to_json_value(py, obj)?)
        .map_err(|e| py_err(e))
}

fn json_value_to_py(py: Python<'_>, v: &Value) -> PyResult<PyObject> {
    #[allow(deprecated)]
    match v {
        Value::Null => Ok(py.None()),
        Value::Bool(b) => Ok(b.to_object(py)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() { Ok(i.to_object(py)) }
            else if let Some(f) = n.as_f64() { Ok(f.to_object(py)) }
            else { Ok(py.None()) }
        }
        Value::String(s) => Ok(s.to_object(py)),
        Value::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr { list.append(json_value_to_py(py, item)?)?; }
            Ok(list.into())
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, val) in map { dict.set_item(k, json_value_to_py(py, val)?)?; }
            Ok(dict.into())
        }
    }
}

fn py_to_json_value(py: Python<'_>, obj: &PyObject) -> PyResult<Value> {
    let r = obj.bind(py);
    if r.is_none() { return Ok(Value::Null); }
    if let Ok(b) = r.extract::<bool>() { return Ok(Value::Bool(b)); }
    if let Ok(i) = r.extract::<i64>() { return Ok(serde_json::json!(i)); }
    if let Ok(f) = r.extract::<f64>() { return Ok(serde_json::json!(f)); }
    if let Ok(s) = r.extract::<String>() { return Ok(Value::String(s)); }
    if let Ok(dict) = r.downcast::<PyDict>() {
        let mut map = serde_json::Map::new();
        for (k, v) in dict { map.insert(k.extract()?, py_to_json_value(py, &v.into())?); }
        return Ok(Value::Object(map));
    }
    if let Ok(list) = r.downcast::<PyList>() {
        let mut arr = Vec::new();
        for item in list { arr.push(py_to_json_value(py, &item.into())?); }
        return Ok(Value::Array(arr));
    }
    Err(pyo3::exceptions::PyTypeError::new_err(format!(
        "Unsupported type: {}", r.get_type().name()?
    )))
}

// ─── Module ────────────────────────────────────────────────────

#[pymodule]
fn quixstreams_rs(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyApplication>()?;
    m.add_class::<PyDataFrame>()?;
    Ok(())
}
