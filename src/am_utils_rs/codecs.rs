use automerge::ObjId;
use autosurgeon::HydrateError;
use autosurgeon::ReadDoc;
use autosurgeon::Reconciler;

pub mod json;
pub use json::ThroughJson;

pub mod date {
    use utils_rs::prelude::Timestamp;

    use super::*;

    pub fn reconcile<R: autosurgeon::Reconciler>(
        ts: &Timestamp,
        mut reconciler: R,
    ) -> Result<(), R::Error> {
        reconciler.timestamp(ts.as_second())
    }

    pub fn hydrate<'a, D: autosurgeon::ReadDoc>(
        doc: &D,
        obj: &ObjId,
        prop: autosurgeon::Prop<'a>,
    ) -> Result<Timestamp, autosurgeon::HydrateError> {
        use automerge::ScalarValue;
        use automerge::Value;

        match doc.get(obj, &prop)? {
            Some((Value::Scalar(scalar), _)) => match scalar.as_ref() {
                ScalarValue::Timestamp(ts) => match Timestamp::from_second(*ts) {
                    Ok(dt) => Ok(dt),
                    Err(err) => Err(autosurgeon::HydrateError::unexpected(
                        "a valid timestamp",
                        format!("error converting timestamp: {err}"),
                    )),
                },
                ScalarValue::Str(val) => val.parse::<Timestamp>().map_err(|err| {
                    autosurgeon::HydrateError::unexpected(
                        "a valid ISO 8601 timestamp string",
                        format!("error parsing ISO 8601 timestamp '{val}': {err}"),
                    )
                }),
                _ => Err(autosurgeon::HydrateError::unexpected(
                    "a string or timestamp",
                    format!("unexpected scalar type: {:?}", scalar),
                )),
            },
            _ => Err(autosurgeon::HydrateError::unexpected(
                "a scalar value",
                "value is not a scalar".to_string(),
            )),
        }
    }
}

pub mod skip {
    use super::*;

    pub fn reconcile<T: Default, R: Reconciler>(
        _value: &T,
        _reconciler: R,
    ) -> Result<(), R::Error> {
        Ok(())
    }

    pub fn hydrate<'a, D: ReadDoc, T: Default>(
        _doc: &D,
        _obj: &ObjId,
        _prop: autosurgeon::Prop<'a>,
    ) -> Result<T, HydrateError> {
        Ok(T::default())
    }
}

pub mod through_str {
    use std::str::FromStr;

    use super::*;

    pub fn reconcile<T: AsRef<str>, R: Reconciler>(
        value: &T,
        mut reconciler: R,
    ) -> Result<(), R::Error> {
        reconciler.str(value)
    }

    pub fn hydrate<'a, D: ReadDoc, T: FromStr>(
        doc: &D,
        obj: &ObjId,
        prop: autosurgeon::Prop<'a>,
    ) -> Result<T, HydrateError> {
        use automerge::ScalarValue;
        use automerge::Value;
        let string = match doc.get(obj, &prop)? {
            Some((Value::Scalar(scalar), _)) => {
                match scalar.as_ref() {
                    // If stored as a string (new format), use it directly
                    ScalarValue::Str(str_val) => str_val.to_string(),
                    // If stored as a timestamp (old format), convert to ISO 8601
                    _ => {
                        return Err(autosurgeon::HydrateError::unexpected(
                            "a string",
                            format!("unexpected scalar type: {:?}", scalar),
                        ));
                    }
                }
            }
            _ => {
                return Err(autosurgeon::HydrateError::unexpected(
                    "a scalar value",
                    "value is not a scalar".to_string(),
                ));
            }
        };
        match string.parse() {
            Ok(val) => Ok(val),
            Err(_err) => Err(autosurgeon::HydrateError::unexpected(
                format!("a string repr of {}", std::any::type_name::<T>()),
                "failure parsing string".to_string(),
            )),
        }
    }
}

pub mod path {
    use std::path::PathBuf;

    use super::*;

    pub fn reconcile<R: Reconciler>(
        path: &std::path::Path,
        mut reconciler: R,
    ) -> Result<(), R::Error> {
        reconciler.str(path.to_string_lossy())
    }

    pub fn hydrate<'a, D: ReadDoc>(
        doc: &D,
        obj: &ObjId,
        prop: autosurgeon::Prop<'a>,
    ) -> Result<PathBuf, HydrateError> {
        use automerge::ScalarValue;
        use automerge::Value;
        let string = match doc.get(obj, &prop)? {
            Some((Value::Scalar(scalar), _)) => match scalar.as_ref() {
                ScalarValue::Str(str_val) => str_val.to_string(),
                _ => {
                    return Err(autosurgeon::HydrateError::unexpected(
                        "a string",
                        format!("unexpected scalar type: {:?}", scalar),
                    ));
                }
            },
            _ => {
                return Err(autosurgeon::HydrateError::unexpected(
                    "a scalar value",
                    "value is not a scalar".to_string(),
                ));
            }
        };
        Ok(PathBuf::from(string))
    }
}

pub mod utf8_path {
    use camino::Utf8PathBuf;

    use super::*;

    pub fn reconcile<R: Reconciler>(path: &Utf8PathBuf, mut reconciler: R) -> Result<(), R::Error> {
        reconciler.str(path.as_str())
    }

    pub fn hydrate<'a, D: ReadDoc>(
        doc: &D,
        obj: &ObjId,
        prop: autosurgeon::Prop<'a>,
    ) -> Result<Utf8PathBuf, HydrateError> {
        use automerge::ScalarValue;
        use automerge::Value;
        let string = match doc.get(obj, &prop)? {
            Some((Value::Scalar(scalar), _)) => match scalar.as_ref() {
                ScalarValue::Str(str_val) => str_val.to_string(),
                _ => {
                    return Err(autosurgeon::HydrateError::unexpected(
                        "a string",
                        format!("unexpected scalar type: {:?}", scalar),
                    ));
                }
            },
            _ => {
                return Err(autosurgeon::HydrateError::unexpected(
                    "a scalar value",
                    "value is not a scalar".to_string(),
                ));
            }
        };
        Ok(Utf8PathBuf::from(string))
    }
}
