use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::path::Path;

use serde_json::Value;

use crate::evolution::Surface;

/// One published Lexicon and, for a datum, the sidecar JSON Schema that says what a Lexicon cannot.
///
/// The crate that declares the type checks them in beside its manifest, as `lexicons/<nsid>.json`
/// and `sidecars/<nsid>.schema.json`. The directories are apart because
/// `com.atproto.lexicon.schema` is itself an NSID, so a suffix could not tell the two kinds.
#[derive(Debug, Clone, PartialEq)]
pub struct Contract {
    pub lexicon: Value,
    pub sidecar: Option<Value>,
}

impl Contract {
    pub fn nsid(&self) -> &str {
        self.lexicon["id"].as_str().expect("a Lexicon has an id")
    }

    pub fn surface(&self) -> Surface<'_> {
        Surface {
            lexicon: &self.lexicon,
            sidecar: self.sidecar.as_ref(),
        }
    }

    /// The contracts out of a crate's checked-in files, given as path relative to the crate and
    /// text. Any other file is left out.
    pub fn from_files(files: &BTreeMap<String, String>) -> serde_json::Result<Vec<Self>> {
        files
            .iter()
            .filter(|(path, _)| path.starts_with("lexicons/"))
            .filter_map(|(path, text)| Some((nsid_of(path)?, text)))
            .map(|(nsid, text)| {
                Ok(Self {
                    lexicon: serde_json::from_str(text)?,
                    sidecar: files
                        .get(&sidecar_path(nsid))
                        .map(|text| serde_json::from_str(text))
                        .transpose()?,
                })
            })
            .collect()
    }

    /// The contracts the crate at `directory` has checked in.
    pub fn read(directory: &Path) -> io::Result<Vec<Self>> {
        Ok(Self::from_files(&checked_in(directory)?)?)
    }
}

fn lexicon_path(nsid: &str) -> String {
    format!("lexicons/{nsid}.json")
}

fn sidecar_path(nsid: &str) -> String {
    format!("sidecars/{nsid}.schema.json")
}

/// The NSID whose Lexicon or sidecar `path` holds, by the layout [`Contract`] describes.
pub fn nsid_of(path: &str) -> Option<&str> {
    match path.split_once('/')? {
        ("lexicons", name) => name.strip_suffix(".json"),
        ("sidecars", name) => name.strip_suffix(".schema.json"),
        _ => None,
    }
}

fn checked_in(directory: &Path) -> io::Result<BTreeMap<String, String>> {
    let mut files = BTreeMap::new();
    for kind in ["lexicons", "sidecars"] {
        let listing = match std::fs::read_dir(directory.join(kind)) {
            Ok(listing) => listing,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in listing {
            let entry = entry?;
            let name = entry.file_name().into_string().expect("an NSID is ASCII");
            files.insert(
                format!("{kind}/{name}"),
                std::fs::read_to_string(entry.path())?,
            );
        }
    }
    Ok(files)
}

/// Pretty JSON with every object's keys sorted, so writing a file again never reorders it.
fn render(value: &Value) -> String {
    fn sorted(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let ordered: BTreeMap<_, _> = map.iter().collect();
                Value::Object(
                    ordered
                        .into_iter()
                        .map(|(key, value)| (key.clone(), sorted(value)))
                        .collect(),
                )
            }
            Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
            other => other.clone(),
        }
    }
    let mut text = serde_json::to_string_pretty(&sorted(value)).expect("a JSON value renders");
    text.push('\n');
    text
}

/// Compares what the crate at `directory` declares with what it has checked in, for the crate's
/// own `contract` test. With `BLESS_CONTRACT` set it writes the files instead.
///
/// # Panics
///
/// When a file is missing, extra or different, naming each.
pub fn assert_current(directory: &str, declared: impl IntoIterator<Item = Contract>) {
    let directory = Path::new(directory);
    let current = files(declared);
    let stale = stale(directory, &current).unwrap();
    if std::env::var_os("BLESS_CONTRACT").is_some() {
        write(directory, &current, &stale).unwrap();
    } else {
        assert!(
            stale.is_empty(),
            "the checked-in contract is not what the types say: {stale:#?}\nrun `cargo x \
             guardrails wire --bless` and review the diff"
        );
    }
}

fn files(declared: impl IntoIterator<Item = Contract>) -> BTreeMap<String, String> {
    let mut files = BTreeMap::new();
    for contract in declared {
        let nsid = contract.nsid();
        let lexicon = files.insert(lexicon_path(nsid), render(&contract.lexicon));
        assert!(lexicon.is_none(), "`{nsid}` is declared twice");
        if let Some(sidecar) = &contract.sidecar {
            files.insert(sidecar_path(nsid), render(sidecar));
        }
    }
    files
}

/// The files that are missing, extra or different under `directory`.
fn stale(directory: &Path, current: &BTreeMap<String, String>) -> io::Result<BTreeSet<String>> {
    let on_disk = checked_in(directory)?;
    Ok(current
        .keys()
        .chain(on_disk.keys())
        .filter(|path| current.get(*path) != on_disk.get(*path))
        .cloned()
        .collect())
}

fn write(
    directory: &Path,
    current: &BTreeMap<String, String>,
    stale: &BTreeSet<String>,
) -> io::Result<()> {
    for path in stale {
        let target = directory.join(path);
        match current.get(path) {
            Some(text) => {
                std::fs::create_dir_all(target.parent().expect("a file has a parent"))?;
                std::fs::write(target, text)?;
            }
            None => std::fs::remove_file(target)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn contract(nsid: &str, sidecar: Option<Value>) -> Contract {
        Contract {
            lexicon: json!({"lexicon": 1, "id": nsid, "defs": {}}),
            sidecar,
        }
    }

    #[test]
    fn what_was_written_is_current_until_a_file_or_a_declaration_changes() {
        let crate_dir = tempfile::tempdir().unwrap();
        let directory = crate_dir.path();
        // The second NSID ends as a sidecar's file name does.
        let declared = [
            contract("x.note", Some(json!({"title": "Note"}))),
            contract("x.lexicon.schema", None),
        ];
        let current = files(declared.clone());
        let missing = stale(directory, &current).unwrap();
        assert_eq!(missing.len(), 3);
        write(directory, &current, &missing).unwrap();
        assert!(stale(directory, &current).unwrap().is_empty());
        let read = Contract::read(directory).unwrap();
        assert_eq!(read, [declared[1].clone(), declared[0].clone()]);

        std::fs::write(directory.join("lexicons/x.note.json"), "{}").unwrap();
        let undeclared = files([declared[0].clone()]);
        let stale_files = stale(directory, &undeclared).unwrap();
        let expected = ["lexicons/x.lexicon.schema.json", "lexicons/x.note.json"];
        assert_eq!(stale_files, expected.map(str::to_owned).into());
        write(directory, &undeclared, &stale_files).unwrap();
        assert_eq!(Contract::read(directory).unwrap(), declared[..1]);
    }
}
