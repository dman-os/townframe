//! `materialize`: the guest's way to get a blob as a file in its working mount (ADR 051 §2).
//!
//! A guest calls it the way it calls everything else the host serves, as an XRPC request to
//! `dispatch.local`: `POST /xrpc/org.example.daybook.blobs.materialize` with a JSON body naming
//! the blobs handle and the blob, either by digest (`{ "capability", "blobId" }`) or as the
//! `Blob` datum that carries it (`{ "capability", "blob" }`, whose `digest` is used). It answers
//! `{ "path", "info" }`, where `path` is a file under [`WORKING_MOUNT`] the guest opens with
//! ordinary file I/O.
//!
//! It is served by the workload's egress and does not go through dispatch. The destination is the
//! calling workload's own [`Mount`], which the egress holds (it is never anything the guest says),
//! and the authorization is the blobs handle alone, under the workload's own actor as the
//! presenter, so a handle bound to another actor is refused.

use big_blobs_core::Blob;
use big_blobs_core::BlobId;
use big_blobs_core::BlobsError;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use http::HeaderMap;
use http::StatusCode;
use method_core::ContextError;
use serde::Deserialize;
use serde_json::json;
use service_client_core_rs::xrpc::XrpcBody;

use crate::mount::Mount;

/// The method's name in a guest's request path.
pub(crate) const NSID: &str = "org.example.daybook.blobs.materialize";

/// Where a guest sees its working directory.
pub const WORKING_MOUNT: &str = "/work";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    capability: CapId,
    blob_id: Option<BlobId>,
    blob: Option<Blob>,
}

fn answer(status: StatusCode, error: &str, message: &str) -> (StatusCode, XrpcBody) {
    (
        status,
        XrpcBody::json(
            serde_json::to_vec(&json!({ "error": error, "message": message }))
                .expect("a JSON value serializes"),
        ),
    )
}

/// Serves one `materialize` request into `mount`, the calling workload's, as `signer`.
/// `mount` is `None` when the executor was booted without [`Mounts`](crate::mount::Mounts).
pub(crate) async fn serve(
    mount: Option<&dyn Mount>,
    signer: CapId,
    headers: &HeaderMap,
    body: XrpcBody,
) -> (StatusCode, XrpcBody) {
    let Some(mount) = mount else {
        return answer(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "this node gives nodules no working mount to materialize into",
        );
    };
    let XrpcBody::Json(body) = body else {
        return answer(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "materialize takes a JSON body",
        );
    };
    let request: Request = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => {
            return answer(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                &format!(
                    "the request is not `{{ capability, blobId }}` or `{{ capability, blob }}`: {error}"
                ),
            );
        }
    };
    let blob_id = match (request.blob_id, request.blob) {
        (Some(blob_id), None) => blob_id,
        (None, Some(blob)) => match blob.digest.parse() {
            Ok(blob_id) => blob_id,
            Err(error) => {
                return answer(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    &format!("the blob's digest is not a blob id: {error}"),
                );
            }
        },
        _ => {
            return answer(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "name the blob by exactly one of `blobId` and `blob`",
            );
        }
    };
    let (context, _) = match service_core_rs::xrpc::request_context(headers) {
        Ok(parsed) => parsed,
        Err(message) => return answer(StatusCode::BAD_REQUEST, "InvalidRequest", &message),
    };
    let authorization = Authorization {
        authority: request.capability,
        signer,
    };
    match mount
        .materialize(&context.next_hop(), authorization, blob_id)
        .await
    {
        Ok(materialized) => (
            StatusCode::OK,
            XrpcBody::json(
                serde_json::to_vec(&json!({
                    "path": format!("{WORKING_MOUNT}/{}", materialized.name),
                    "info": materialized.info,
                }))
                .expect("a JSON value serializes"),
            ),
        ),
        Err(error @ BlobsError::Denied) => {
            answer(StatusCode::FORBIDDEN, "Denied", &error.to_string())
        }
        Err(BlobsError::Context(ContextError::DeadlineExceeded)) => answer(
            StatusCode::GATEWAY_TIMEOUT,
            "DeadlineExceeded",
            "the blob did not arrive before the call's deadline",
        ),
        Err(BlobsError::Context(error)) => answer(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            &error.to_string(),
        ),
        Err(error) => answer(StatusCode::BAD_GATEWAY, "BadGateway", &error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use big_blobs_core::BlobInfo;
    use service_utils_rs::RequestContext;

    use super::*;
    use crate::mount::Materialized;

    /// A mount that records who asked for what and answers with a canned result.
    struct FakeMount {
        asked: Mutex<Vec<(CapId, CapId, BlobId)>>,
        denied: bool,
    }

    #[async_trait]
    impl Mount for FakeMount {
        fn dir(&self) -> &Path {
            Path::new("/unused")
        }

        async fn materialize(
            &self,
            _context: &RequestContext,
            authorization: Authorization,
            blob: BlobId,
        ) -> Result<crate::Materialized, BlobsError> {
            self.asked
                .lock()
                .unwrap()
                .push((authorization.authority, authorization.signer, blob));
            if self.denied {
                return Err(BlobsError::Denied);
            }
            Ok(Materialized {
                info: BlobInfo {
                    blob_id: blob,
                    length_octets: 3,
                },
                name: "abc".to_owned(),
            })
        }

        async fn remove(&self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The `Blob` datum that carries `blob`.
    fn datum(blob: BlobId) -> serde_json::Value {
        json!({ "mime": "text/plain", "lengthOctets": 3, "digest": blob.to_string() })
    }

    fn mount(denied: bool) -> FakeMount {
        FakeMount {
            asked: Mutex::default(),
            denied,
        }
    }

    async fn call(
        mount: Option<&FakeMount>,
        signer: CapId,
        body: serde_json::Value,
    ) -> (u16, serde_json::Value) {
        let (status, body) = serve(
            mount.map(|mount| mount as &dyn Mount),
            signer,
            &HeaderMap::new(),
            XrpcBody::json(serde_json::to_vec(&body).unwrap()),
        )
        .await;
        let XrpcBody::Json(body) = body else {
            panic!("materialize answers JSON")
        };
        (status.as_u16(), serde_json::from_slice(&body).unwrap())
    }

    /// The path is under the working mount, the authorization is the guest's handle presented by
    /// the workload's own actor (never one the guest names), and the blob is the digest asked.
    #[tokio::test]
    async fn a_digest_is_materialized_under_the_workloads_actor() {
        let (handle, actor, blob) = (
            CapId::new_random(),
            CapId::new_random(),
            BlobId::new([9; 32]),
        );
        let mount = mount(false);
        let (status, answer) = call(
            Some(&mount),
            actor,
            json!({ "capability": handle, "blobId": blob }),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(answer["path"], "/work/abc");
        assert_eq!(answer["info"]["lengthOctets"], 3);
        assert_eq!(*mount.asked.lock().unwrap(), vec![(handle, actor, blob)]);
    }

    #[tokio::test]
    async fn a_blob_datum_is_materialized_by_its_digest() {
        let (handle, actor, blob) = (
            CapId::new_random(),
            CapId::new_random(),
            BlobId::new([8; 32]),
        );
        let mount = mount(false);
        let datum = datum(blob);
        let (status, _) = call(
            Some(&mount),
            actor,
            json!({ "capability": handle, "blob": datum }),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(mount.asked.lock().unwrap()[0].2, blob);
    }

    #[tokio::test]
    async fn a_refused_handle_is_forbidden_and_a_bad_request_is_not_asked() {
        let (handle, actor, blob) = (
            CapId::new_random(),
            CapId::new_random(),
            BlobId::new([7; 32]),
        );
        let denying = mount(true);
        let (status, answer) = call(
            Some(&denying),
            actor,
            json!({ "capability": handle, "blobId": blob }),
        )
        .await;
        assert_eq!((status, answer["error"].as_str()), (403, Some("Denied")));
        let mount = mount(false);
        let (status, _) = call(
            Some(&mount),
            actor,
            json!({ "capability": handle, "blobId": blob, "blob": datum(blob) }),
        )
        .await;
        assert_eq!(status, 400, "a blob named twice is refused");
        let (status, _) = call(Some(&mount), actor, json!({ "capability": handle })).await;
        assert_eq!(status, 400, "a blob named not at all is refused");
        assert!(mount.asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_executor_without_mounts_has_nothing_to_materialize_into() {
        let (status, answer) = call(
            None,
            CapId::new_random(),
            json!({ "capability": CapId::new_random(), "blobId": BlobId::new([6; 32]) }),
        )
        .await;
        assert_eq!(
            (status, answer["error"].as_str()),
            (501, Some("NotImplemented"))
        );
    }
}
