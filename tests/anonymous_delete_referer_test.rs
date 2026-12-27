//! With `server.add_referer_header` on (the default), an anonymous or presigned DELETE the proxy
//! forwards carries the proxy's Referer, as every other request it sends to S3 does. An S3
//! server access log query that groups requests by Referer then counts the DELETE as traffic
//! through the proxy.
//!
//! Red side (lever: the `add_proxy_referer` call in `handle_other_request` removed): the
//! anonymous and the presigned DELETE reach the origin with no Referer.
//!
//! The signed DELETE is the control, not the subject: it takes the signed forwarder, which
//! already added the Referer, so a fixture that only sent signed DELETEs could not fail.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions, AUTH};
/// The Referer the rig's proxy adds, as `server.add_referer_header` builds one.
const REFERER: &str = "Hybrid Cache for Amazon S3/3.1.0 (anonymous-delete-test-host)";
/// The Referer of the one DELETE of `path` the origin received, failing the test when it
/// received none.
fn delete_referer(rig: &Rig, path: &str, arm: &str) -> Option<String> {
    let writes = rig.mock.writes();
    let referers = rig.mock.write_referers();
    let seen: Vec<Option<String>> = writes
        .iter()
        .zip(referers.iter())
        .filter(|((method, p), _)| method == "DELETE" && p == path)
        .map(|(_, referer)| referer.clone())
        .collect();
    assert_eq!(
        seen.len(),
        1,
        "PRECONDITION ({arm}): the origin must receive exactly one DELETE of {path}; writes \
         seen: {writes:?}"
    );
    seen[0].clone()
}
#[tokio::test]
async fn an_anonymous_or_presigned_delete_carries_the_proxy_referer() {
    let rig = Rig::new(RigOptions {
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    rig.mock.set_write_reply(Some((204, "")));
    let signed = "/bucket/delete-signed.bin";
    let anonymous = "/bucket/delete-anonymous.bin";
    let presigned = "/bucket/delete-presigned.bin";
    let presigned_query = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=example%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20260101T000000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Signature=0000";
    let (status, _) = rig
        .send("DELETE", signed, &[("authorization", AUTH.to_string())])
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "the signed DELETE");
    let (status, _) = rig.send("DELETE", anonymous, &[]).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "the anonymous DELETE");
    let (status, _) = rig
        .send("DELETE", &format!("{presigned}?{presigned_query}"), &[])
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "the presigned DELETE");
    assert_eq!(
        delete_referer(&rig, signed, "signed control").as_deref(),
        Some(REFERER),
        "PRECONDITION: the signed DELETE (the control) carries the Referer, so the origin's \
         capture works"
    );
    let mut wrong = Vec::new();
    for (arm, path) in [("anonymous", anonymous), ("presigned", presigned)] {
        let referer = delete_referer(&rig, path, arm);
        if referer.as_deref() != Some(REFERER) {
            wrong.push(format!("{arm}: Referer of the DELETE {referer:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "A DELETE REACHED THE ORIGIN WITHOUT THE PROXY'S REFERER (want {REFERER:?}):\n{}",
        wrong.join("\n")
    );
}
