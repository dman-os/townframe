//! ReadDatums: gated reads at explicit heads.

use super::pipeline::Codec;
use super::*;

impl Codec {
    fn json<D: ReadDoc>(&self, doc: &D, datums: &ObjId, key: &DatumKey) -> Result<Json, String> {
        let handle = self.schema_repo.resolve_for_read(key.tag().as_str());
        let schema = handle.as_ref().map_or(&self.raw, SchemaHandle::compiled);
        hydrate_value(doc, datums, key.to_string().as_str().into(), schema)
            .map_err(|error| error.to_string())
    }
}

impl DocsService {
    async fn read(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ReadDatums,
    ) -> Result<DatumsRead, DocsError> {
        let caller = self
            .invocation(context, metadata, params.capability)
            .await?;
        let kinds = self
            .authorize_read(context, &caller.authority, &params.doc_id)
            .await?;
        if let Some(key) = params
            .datums
            .iter()
            .flatten()
            .find(|key| key.tag().as_str() == Dmeta::ID)
        {
            return Err(DocsError::SystemDatum {
                datum_key: key.clone(),
            });
        }
        let document = self.handle(&params.doc_id).await?;
        let (heads, verdicts) = {
            let (context, doc_id, at, keys, kinds) = (
                context.clone(),
                params.doc_id.clone(),
                params.at.clone(),
                params.datums.clone(),
                kinds,
            );
            Self::on_doc(&document, move |doc| -> Result<_, DocsError> {
                context.validate()?;
                let heads = resolve(&doc_id, doc, &at)?;
                let keys = match keys {
                    Some(keys) => {
                        if keys.iter().any(|key| !kinds.allows(key)) {
                            return Err(DocsError::Denied);
                        }
                        keys
                    }
                    None => present_keys(doc, &heads)?
                        .into_iter()
                        .filter(|key| kinds.allows(key))
                        .collect(),
                };
                let gate = Gate::new(doc, &heads);
                let verdicts: Vec<_> = keys
                    .into_iter()
                    .map(|key| {
                        let verdict = gate.verify(&key);
                        let version =
                            crate::doc::gate::instr(crate::doc::gate::VERSION, || match &verdict {
                                // INSTR
                                Verdict::Accepted { datum_heads, .. }
                                | Verdict::Pending { datum_heads, .. } => {
                                    datum_version(doc, datum_heads.clone())
                                }
                                Verdict::Rejected { .. } => DatumVersion {
                                    heads: Vec::new(),
                                    clock: 0,
                                },
                            }); // INSTR
                        (key, verdict, version)
                    })
                    .collect();
                Ok((heads, verdicts))
            })
            .await??
        };
        // The values are read at the heads the verdicts were judged at, in a transaction scoped
        // to them (`read_at` rolls it back): the document may have moved since, and what was
        // judged is what is read.
        let (codec, optimistic) = (Arc::clone(&self.codec), params.optimistic);
        let read_heads = heads.clone();
        let datums = document
            .read_at(heads.clone(), move |tx| -> Result<_, DocsError> {
                let datums_obj = match tx.get(automerge::ROOT, "datums").map_err(repository)? {
                    Some((Value::Object(ObjType::Map), datums)) => Some(datums),
                    _ => None,
                };
                let present = |key: &DatumKey| {
                    datums_obj.as_ref().filter(|datums| {
                        tx.get(*datums, key.to_string())
                            .is_ok_and(|value| value.is_some())
                    })
                };
                let mut datums = BTreeMap::new();
                for (key, verdict, version) in verdicts {
                    let read = match verdict {
                        Verdict::Accepted { native: None, .. } => DatumRead::Absent { version },
                        Verdict::Accepted { authors, .. } => {
                            let datums = present(&key).expect("an accepted value is present");
                            match crate::doc::gate::instr(crate::doc::gate::HYDRATE_READ, || {
                                codec.json(&*tx, datums, &key)
                            }) {
                                // INSTR
                                Ok(value) => DatumRead::Accepted {
                                    value,
                                    version,
                                    authors,
                                },
                                Err(reason) => DatumRead::Undecodable { reason, version },
                            }
                        }
                        Verdict::Pending { reason, .. } => DatumRead::Pending {
                            value: present(&key)
                                .filter(|_| optimistic)
                                .and_then(|datums| codec.json(&*tx, datums, &key).ok()),
                            reason,
                            version,
                        },
                        Verdict::Rejected { reason } => DatumRead::Rejected { reason },
                    };
                    datums.insert(key, read);
                }
                Ok(datums)
            })
            .await
            .map_err(|error| Self::read_failure(&params.doc_id, error))??;
        Ok(DatumsRead {
            heads: read_heads,
            datums,
        })
    }
}

impl Handler<ReadDatums> for DocsService {
    async fn call(
        &self,
        request: Envelope<ReadDatums>,
    ) -> Result<ResponseEnvelope<DatumsRead>, DocsError> {
        Ok(self
            .read(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}
