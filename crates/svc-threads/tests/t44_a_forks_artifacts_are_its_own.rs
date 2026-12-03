//! **T44 — A fork's artifacts are its own.**
//!
//! > Thread O has member A and an AI message M1 with an ATTACHED artifact R
//! > (bytes uploaded, digest D) named by an ARTIFACT annotation, and a PENDING
//! > artifact P never attached. The harness forks O at M1, including it, as F1
//! > with owner B and as F2 with owner B: both confirmed. In F1 the copy of M1
//! > carries an ARTIFACT annotation naming an artifact R1 whose id is
//! > fork_copy_id(F1, R), with R's name, media type, size and digest, ATTACHED
//! > to the copy of M1; P is not copied. B, not a member of O, obtains a read
//! > access to R1 and downloads bytes whose digest is D; B is refused a read
//! > access to R (not found). A runner reading F1's context receives R1 among
//! > the artifacts. O is deleted: R is gone, B still downloads R1 with digest
//! > D. F1's messages are erased from the copy of M1 included: R1 is gone, and
//! > B still downloads F2's copy with digest D. F2 is deleted: no bytes of R
//! > remain in the object storage.
//!
//! Readings the scenario makes explicit:
//!
//! - **"ATTACHED to the copy of M1, with R's name, media type, size and
//!   digest"** is read where Threads shows an artifact's declaration and its
//!   message: a runner's context of F1 (T36) lists R1 alone, with them.
//! - **"P is not copied"**: neither P nor an id derived from it is in that
//!   context, and neither has a read access in F1. P's bytes landed: only the
//!   attachment makes an artifact one a fork copies.
//! - **"R is gone" / "R1 is gone"**: no NEW read access to it is given any
//!   more — to anyone who could read it before. A **known limit**, accepted by
//!   the operator and to be recorded as a contract breach in the registry: a
//!   read access signed BEFORE an artifact's removal may keep serving the
//!   bytes until it expires, while another thread still holds the same bytes;
//!   so the scenario does not assert that such an access fetches nothing after
//!   O's deletion nor after F1's erasure. Once no thread holds the bytes any
//!   more (F2 deleted), the access signed for F2's copy fetches nothing, and
//!   the bucket holds no object with R's bytes.
//! - **"No bytes of R remain in the object storage"**: no object of the bucket
//!   holds R's bytes, whatever its key and however the store kept the copies
//!   (`common::artifacts::objects_holding`) — read once beforehand to hold
//!   exactly one.
//!
//! - **"B, not a member of O" / F1 is B's**: A, a member of O and not of F1,
//!   is given no read access to R1.
//! - **The copy records no fact of its own** (the specification: the copied
//!   messages record none, the fork's `Created` fact covers them): right after
//!   the fork, R1 has no `artifact` fact — no `Requested`, no `Attached`.
//!
//! Channels: the answers (4); the messages and the read accesses as members
//! read them (2); a runner's context (2); the object store; the fact log.

mod common;

use common::artifacts::{File, download_url, fetch, objects_holding, sha256_hex, upload};
use common::content::annotations_of;
use common::copies::{as_copied, comparable, ids_held_by};
use common::flows::{
    ai, answer_attaching, command, create_thread, erase_confirmed, erasure_of, fork, fork_of,
    message_ids, messages, thread_confirmed, uuid_of,
};
use common::{PUSH_TIMEOUT, Q_CONTEXT_ARTIFACTS, TestContext, eventually, facts, gql};
use contract_threads::{DeleteThread, fork_copy_id};
use serde_json::json;

/// `url` no longer serves bytes, within a bounded time.
async fn gone(url: &str, what: &str) {
    eventually(what, PUSH_TIMEOUT, || async { fetch(url).await.0 != 200 }).await;
}

/// The bytes a read access serves, asserting it serves them.
async fn downloaded(url: &str) -> Vec<u8> {
    let (status, bytes) = fetch(url).await;
    assert_eq!(status, 200, "the read access serves the bytes: {url}");
    bytes
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t44_a_forks_artifacts_are_copied_with_it_and_outlive_the_origins() {
    // Given O with member A; B, outside O; a runner; agent a1.
    let ctx = TestContext::setup().await;
    let (a, b) = (ctx.enrol("ada").await, ctx.enrol("bob").await);
    let o = create_thread(&ctx, None, &[&a]).await;
    let runner = ctx.service_account(true);
    let analyst = ai("a1", "Analyst");
    // And R uploaded (digest D), and P uploaded and never attached.
    let r_file = File::csv("quarter,revenue\nQ3,42\n");
    let p_file = File::csv("pending,never attached\n");
    let d = r_file.sha256();
    let r = upload(&ctx, &runner.passport, o, &r_file).await;
    let p = upload(&ctx, &runner.passport, o, &p_file).await;
    // And M1, a1's answer naming R in an ARTIFACT annotation: R is ATTACHED.
    let m1 = answer_attaching(&ctx, o, analyst.clone(), "the Q3 report", r).await;
    let origin_views = messages(&ctx, &a.passport, o).await;
    let r_url = download_url(&ctx, &a.passport, o, r)
        .await
        .expect("A reads R");
    assert_eq!(sha256_hex(&downloaded(&r_url).await), d);
    assert_eq!(
        objects_holding(&ctx, &r_file.bytes).await,
        1,
        "the bucket holds R's bytes once"
    );

    // When the harness forks O at M1, including it, as F1 and as F2, each
    // owned by B.
    // Then (4) both are confirmed.
    let f1 = fork(&ctx, fork_of(o, m1, true, Some(b.id), &[])).await;
    let f2 = fork(&ctx, fork_of(o, m1, true, Some(b.id), &[])).await;
    let (r1, r2) = (fork_copy_id(f1, r), fork_copy_id(f2, r));

    // And (2) in F1 the copy of M1 carries an ARTIFACT annotation naming R1 —
    // the copy reading as M1, R's id replaced by R1's.
    let f1_views = messages(&ctx, &b.passport, f1).await;
    assert_eq!(
        f1_views
            .iter()
            .map(|view| uuid_of(&view["id"]))
            .collect::<Vec<_>>(),
        vec![fork_copy_id(f1, m1)]
    );
    let notes = annotations_of(&f1_views[0]);
    assert_eq!(notes.len(), 1, "{}", f1_views[0]);
    assert_eq!(notes[0].1["kind"], "ARTIFACT", "{}", notes[0].1);
    assert_eq!(
        notes[0].1["content"]["artifact_id"],
        json!(r1),
        "{}",
        notes[0].1
    );
    let copied = ids_held_by(&origin_views);
    assert!(copied.contains(&r), "R is among the objects M1 copies");
    assert_eq!(
        comparable(&f1_views[0]),
        as_copied(&origin_views[0], f1, &copied),
        "the copy of M1 reads as M1, naming R1 for R"
    );
    // And R1 is ATTACHED to the copy of M1, with R's name, media type, size
    // and digest: a runner reading F1's context receives it, and it alone.
    let read = ctx
        .run(
            &runner.passport,
            Q_CONTEXT_ARTIFACTS,
            json!({ "thread": f1, "agent": null, "upTo": null }),
        )
        .await;
    assert_eq!(
        gql::data(&read, "threadsContext")["artifacts"],
        json!([{
            "id": r1,
            "name": r_file.name,
            "mediaType": r_file.media_type,
            "size": r_file.bytes.len(),
            "sha256": d,
            "messageId": fork_copy_id(f1, m1),
        }]),
        "{read}"
    );
    // And P is not copied: neither P nor a copy of it in that context, nor
    // readable from F1; neither is R itself.
    let raw = read.to_string();
    for absent in [p, fork_copy_id(f1, p), r] {
        assert!(!raw.contains(&absent.to_string()), "{absent}: {raw}");
    }
    for absent in [p, fork_copy_id(f1, p), r] {
        assert_eq!(
            download_url(&ctx, &b.passport, f1, absent).await,
            None,
            "{absent} is not an artifact of F1"
        );
    }

    // And R1, a copy, records no artifact fact of its own.
    assert!(
        facts::of(&ctx.pool, "artifact", r1).await.is_empty(),
        "R1 has no fact of its own: {:?}",
        facts::types(&facts::of(&ctx.pool, "artifact", r1).await)
    );
    // And A, a member of O and not of F1, is given no read access to R1.
    assert_eq!(download_url(&ctx, &a.passport, f1, r1).await, None);

    // When B, not a member of O, asks for a read access to R1.
    let r1_url = download_url(&ctx, &b.passport, f1, r1)
        .await
        .expect("B reads R1");
    // Then the bytes B downloads have digest D.
    assert_eq!(sha256_hex(&downloaded(&r1_url).await), d);
    // And B is refused a read access to R: not found.
    assert_eq!(download_url(&ctx, &b.passport, o, r).await, None);

    // When O is deleted.
    let deleted = command(
        &ctx,
        &DeleteThread {
            thread_id: o,
            acting_user_id: Some(a.id),
        },
    )
    .await;
    thread_confirmed(&ctx, deleted, "deleting O").await;
    // Then R is gone: no new read access to it is given. (Known limit, see the
    // header: the access signed before may serve until it expires, while a
    // fork holds the same bytes — not asserted.)
    assert_eq!(download_url(&ctx, &a.passport, o, r).await, None);
    // And B still downloads R1, with digest D.
    let r1_again = download_url(&ctx, &b.passport, f1, r1)
        .await
        .expect("R1 outlives O");
    assert_eq!(sha256_hex(&downloaded(&r1_again).await), d);
    assert_eq!(sha256_hex(&downloaded(&r1_url).await), d);

    // When F1's messages are erased from the copy of M1, included.
    let erase = erasure_of(f1, fork_copy_id(f1, m1), true, Some(b.id));
    let erased = command(&ctx, &erase).await;
    erase_confirmed(&ctx, erased, &erase, "erasing F1 from the copy of M1").await;
    assert!(message_ids(&ctx, &b.passport, f1).await.is_empty());
    // Then R1 is gone: no new read access to it is given. (The same known
    // limit: F2 still holds the same bytes.)
    assert_eq!(download_url(&ctx, &b.passport, f1, r1).await, None);
    // And B still downloads F2's copy, with digest D.
    let r2_url = download_url(&ctx, &b.passport, f2, r2)
        .await
        .expect("F2's copy outlives R1");
    assert_eq!(sha256_hex(&downloaded(&r2_url).await), d);

    // When F2 is deleted.
    let deleted = command(
        &ctx,
        &DeleteThread {
            thread_id: f2,
            acting_user_id: Some(b.id),
        },
    )
    .await;
    thread_confirmed(&ctx, deleted, "deleting F2").await;
    // Then no bytes of R remain in the object storage: the access signed for
    // F2's copy fetches nothing, and no object holds R's bytes.
    gone(&r2_url, "F2's copy's bytes are gone with F2").await;
    eventually("no bytes of R remain", PUSH_TIMEOUT, || async {
        objects_holding(&ctx, &r_file.bytes).await == 0
    })
    .await;

    ctx.teardown().await;
}
