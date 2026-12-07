//! Arrow from a yielded object's C Data capsules. A `Null` array arrives with no buffers by the C Data spec, and arrow-rs refuses any; polars exports its all-null columns with one, which Arrow C++ ignores, so the import drops a `Null` array's buffers first. Taking the producer's C structs needs unsafe code, which no safe arrow-rs API offers for this.
#![allow(unsafe_code)]

use std::ffi::{CStr, c_void};
use std::sync::Arc;

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchOptions, StructArray};
use arrow_data::ArrayData;
use arrow_pyarrow::PyArrowException;
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::types::{PyAnyMethods, PyCapsule, PyCapsuleMethods};
use pyo3::{Bound, PyAny, PyErr, PyResult, Python};

/// The C Data Interface's `ArrowArray`, which `FFI_ArrowArray` lays out the same way but keeps private.
#[repr(C)]
struct CArray {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    children: *mut *mut CArray,
    dictionary: *mut CArray,
    release: Option<unsafe extern "C" fn(*mut CArray)>,
    private_data: *mut c_void,
}

/// The batches of an object's `__arrow_c_stream__`, read as arrow-rs's stream reader reads them, each `Null` array's buffers dropped.
#[derive(Debug)]
pub(crate) struct ArrowStream {
    stream: FFI_ArrowArrayStream,
    schema: SchemaRef,
}

impl ArrowStream {
    /// Take the stream `item` exports, and its schema. Sound because a capsule named `arrow_array_stream` holds a C stream, which `from_raw` moves out, leaving the capsule's released, and the schema comes from the stream's own callback.
    pub(crate) fn from_python(item: &Bound<'_, PyAny>) -> PyResult<Self> {
        let capsule: Bound<'_, PyCapsule> = item
            .call_method0("__arrow_c_stream__")?
            .extract()
            .map_err(|error| {
                type_error(
                    item.py(),
                    error,
                    "Expected __arrow_c_stream__ to return a capsule.",
                )
            })?;
        let pointer = capsule
            .pointer_checked(Some(c"arrow_array_stream"))
            .map_err(|error| {
                type_error(
                    item.py(),
                    error,
                    "Expected __arrow_c_stream__ to return a arrow_array_stream capsule.",
                )
            })?;
        let mut stream = unsafe { FFI_ArrowArrayStream::from_raw(pointer.cast().as_ptr()) };
        let c_data_error = |message: String| {
            PyValueError::new_err(ArrowError::CDataInterface(message).to_string())
        };
        if stream.release().is_none() {
            return Err(c_data_error("input stream is already released".into()));
        }
        let Some(get_schema) = stream.get_schema() else {
            return Err(c_data_error(
                "input stream does not provide the required get_schema callback".into(),
            ));
        };
        let mut schema = FFI_ArrowSchema::empty();
        let code = unsafe { get_schema(&raw mut stream, &raw mut schema) };
        if code != 0 {
            return Err(c_data_error(stream_error(&mut stream, "schema", code)));
        }
        let schema =
            Schema::try_from(&schema).map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(Self {
            stream,
            schema: Arc::new(schema),
        })
    }
}

impl Iterator for ArrowStream {
    type Item = Result<RecordBatch, ArrowError>;

    /// The next batch from the stream's own `get_next`, called on that stream.
    fn next(&mut self) -> Option<Self::Item> {
        let Some(get_next) = self.stream.get_next() else {
            return Some(Err(ArrowError::CDataInterface(
                "input stream does not provide the required get_next callback".into(),
            )));
        };
        let mut array = FFI_ArrowArray::empty();
        let code = unsafe { get_next(&raw mut self.stream, &raw mut array) };
        if code != 0 {
            return Some(Err(ArrowError::CDataInterface(stream_error(
                &raw mut self.stream,
                "next batch",
                code,
            ))));
        }
        if array.is_released() {
            return None;
        }
        let data_type = DataType::Struct(self.schema.fields().clone());
        Some(import_array(array, data_type).and_then(|data| {
            let len = data.len();
            RecordBatch::try_new_with_options(
                self.schema.clone(),
                StructArray::from(data).into_parts().1,
                &RecordBatchOptions::new().with_row_count(Some(len)),
            )
        }))
    }
}

/// The batch an object's `__arrow_c_array__` exports, as arrow-pyarrow imports and validates one, its `Null` arrays' buffers dropped. Sound because the `arrow_schema` capsule keeps its schema alive while it is read, and `from_raw` moves the `arrow_array` capsule's array out, leaving the capsule's released.
pub(crate) fn arrow_batch(item: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let arrow_error = |error: ArrowError| PyArrowException::new_err(error.to_string());
    let (schema_capsule, array_capsule): (Bound<'_, PyCapsule>, Bound<'_, PyCapsule>) = item
        .call_method0("__arrow_c_array__")?
        .extract()
        .map_err(|error| {
            type_error(
                item.py(),
                error,
                "Expected __arrow_c_array__ to return a tuple of (schema, array) capsules.",
            )
        })?;
    let schema_pointer = schema_capsule
        .pointer_checked(Some(c"arrow_schema"))
        .map_err(|error| {
            type_error(
                item.py(),
                error,
                "Expected __arrow_c_array__ to return a arrow_schema capsule.",
            )
        })?;
    let array_pointer = array_capsule
        .pointer_checked(Some(c"arrow_array"))
        .map_err(|error| {
            type_error(
                item.py(),
                error,
                "Expected __arrow_c_array__ to return a arrow_array capsule.",
            )
        })?;
    let ffi_schema: &FFI_ArrowSchema = unsafe { schema_pointer.cast().as_ref() };
    let data_type = DataType::try_from(ffi_schema).map_err(arrow_error)?;
    if !matches!(data_type, DataType::Struct(_)) {
        return Err(PyTypeError::new_err(format!(
            "Expected Struct type from __arrow_c_array__, found {data_type}."
        )));
    }
    let array = unsafe { FFI_ArrowArray::from_raw(array_pointer.cast().as_ptr()) };
    let data = import_array(array, data_type).map_err(arrow_error)?;
    data.validate_full().map_err(arrow_error)?;
    let len = data.len();
    let schema = Schema::try_from(ffi_schema).map_err(arrow_error)?;
    let (_, columns, nulls) = StructArray::from(data).into_parts();
    if nulls.is_some_and(|nulls| nulls.null_count() != 0) {
        return Err(PyValueError::new_err(
            "Cannot convert nullable StructArray to RecordBatch, see StructArray documentation",
        ));
    }
    RecordBatch::try_new_with_options(
        Arc::new(schema),
        columns,
        &RecordBatchOptions::default().with_row_count(Some(len)),
    )
    .map_err(arrow_error)
}

/// The data of a C array of `data_type`, its `Null` arrays' buffers dropped first; `array` is live and owned here until the import takes it.
fn import_array(mut array: FFI_ArrowArray, data_type: DataType) -> Result<ArrayData, ArrowError> {
    unsafe { drop_null_buffers((&raw mut array).cast(), &data_type) };
    unsafe { from_ffi_and_data_type(array, data_type) }
}

/// A `TypeError` with `message`, caused by `error`, as arrow-pyarrow reports a capsule it cannot read.
fn type_error(py: Python<'_>, error: impl Into<PyErr>, message: &str) -> PyErr {
    let wrapped = PyTypeError::new_err(message.to_owned());
    wrapped.set_cause(py, Some(error.into()));
    wrapped
}

/// Set every `Null` array's buffer count to 0, at any depth, as the spec has it; `array` must be a live C array of `data_type`, whose children and dictionary are live arrays of their types.
unsafe fn drop_null_buffers(array: *mut CArray, data_type: &DataType) {
    let array = unsafe { &mut *array };
    let children: Vec<&DataType> = match data_type {
        DataType::Null => {
            array.n_buffers = 0;
            return;
        }
        DataType::Dictionary(_, values) => {
            if !array.dictionary.is_null() {
                unsafe { drop_null_buffers(array.dictionary, values) };
            }
            return;
        }
        DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, field)| field.data_type()).collect(),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => vec![field.data_type()],
        DataType::RunEndEncoded(run_ends, values) => vec![run_ends.data_type(), values.data_type()],
        _ => return,
    };
    if array.children.is_null() || usize::try_from(array.n_children) != Ok(children.len()) {
        return;
    }
    for (index, child_type) in children.into_iter().enumerate() {
        let child = unsafe { *array.children.add(index) };
        if !child.is_null() {
            unsafe { drop_null_buffers(child, child_type) };
        }
    }
}

/// Why the stream refused `what`: its code, and the producer's message when it gives one, read right after the failed call from the stream's own `get_last_error`; a non-null message is a NUL-terminated string the producer keeps until its next call.
fn stream_error(stream: *mut FFI_ArrowArrayStream, what: &str, code: i32) -> String {
    let message = format!("Cannot get {what} from input stream. Error code: {code}");
    let Some(last_error) = (unsafe { &*stream }).get_last_error() else {
        return message;
    };
    let text = unsafe { last_error(stream) };
    if text.is_null() {
        return message;
    }
    let text = unsafe { CStr::from_ptr(text) }.to_string_lossy();
    format!("{message}. Producer error: {text}")
}
