// SPDX-License-Identifier: CC0-1.0

//! The Iceberg REST catalog as an engine WRITES through it: the namespace and the
//! table it creates and drops there, and the snapshots a write commits.
//!
//! An engine pointed at the catalog alone never calls the control plane, so the
//! rule these cases hold is that the two cannot disagree: what the catalog creates
//! is what the control plane lists, a snapshot a commit states is the snapshot the
//! next load reports, and a commit prepared against a stale view of the table is
//! refused as the conflict it is.

use serde_json::{json, Value};

use super::harness::{catalog_table_path, Emulator, Reply};

const REGION: &str = "us-east-1";
const NAMESPACE: &str = "sales";
const TABLE: &str = "orders";

/// The catalog path beneath the warehouse `arn`: its namespaces, one namespace, or
/// one namespace's tables.
fn catalog_path(arn: &str, rest: &str) -> String {
    format!(
        "/iceberg/v1/{}/{rest}",
        arn.replace(':', "%3A").replace('/', "%2F")
    )
}

/// The exception type a catalog refusal names its class by.
fn kind(reply: &Reply) -> Option<&str> {
    reply
        .body
        .get("error")
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str)
}

/// A table bucket, and the namespace [`NAMESPACE`] created in it THROUGH THE
/// CATALOG. Answers the bucket's ARN.
async fn warehouse(emulator: &Emulator, name: &str) -> String {
    let arn = emulator
        .create_table_bucket(REGION, &json!({ "name": name }))
        .await
        .text("arn");
    let created = emulator
        .call(
            "POST",
            &catalog_path(&arn, "namespaces"),
            REGION,
            Some(&json!({ "namespace": [NAMESPACE], "properties": {} })),
        )
        .await;
    assert_eq!(created.status, 200, "create namespace: {}", created.body);
    assert_eq!(created.body.get("namespace"), Some(&json!([NAMESPACE])));
    arn
}

/// The create-table request an engine sends: a whole Iceberg schema, with the field
/// ids the engine assigned.
fn orders() -> Value {
    json!({
        "name": TABLE,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                { "id": 1, "name": "id", "required": true, "type": "long" },
                { "id": 2, "name": "customer", "required": false, "type": "string" },
                { "id": 3, "name": "day", "required": false, "type": "date" },
            ],
        },
        "partition-spec": {
            "spec-id": 0,
            "fields": [
                { "source-id": 3, "field-id": 1000, "name": "day", "transform": "identity" },
            ],
        },
        "write-order": { "order-id": 0, "fields": [] },
        "stage-create": false,
        "properties": { "owner": "tests" },
    })
}

/// One snapshot document, as an engine commits it after writing its manifest list
/// into the table's warehouse location.
fn snapshot(location: &str, snapshot_id: i64, sequence_number: i64, parent: Option<i64>) -> Value {
    let mut snapshot = json!({
        "snapshot-id": snapshot_id,
        "sequence-number": sequence_number,
        "timestamp-ms": 1_700_000_000_000_i64 + sequence_number,
        "manifest-list": format!("{location}/metadata/snap-{snapshot_id}.avro"),
        "summary": { "operation": "append", "added-records": "5" },
        "schema-id": 0,
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = json!(parent);
    }
    snapshot
}

/// The commit of one snapshot to the main branch, required to find the branch at
/// `expected`.
fn append(location: &str, snapshot_id: i64, sequence_number: i64, expected: Option<i64>) -> Value {
    json!({
        "requirements": [
            { "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": expected },
        ],
        "updates": [
            { "action": "add-snapshot", "snapshot": snapshot(location, snapshot_id, sequence_number, expected) },
            { "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot_id },
        ],
    })
}

#[tokio::test]
async fn a_table_created_through_the_catalog_is_the_control_planes_table() {
    let emulator = Emulator::new();
    let arn = warehouse(&emulator, "rest-created").await;
    let tables = catalog_path(&arn, &format!("namespaces/{NAMESPACE}/tables"));

    let created = emulator.call("POST", &tables, REGION, Some(&orders())).await;
    assert_eq!(created.status, 200, "create table: {}", created.body);
    let metadata_location = created.text("metadata-location");
    let document = created.body.get("metadata").cloned().unwrap_or_default();
    let location = document["location"].as_str().unwrap_or_default().to_string();
    assert!(
        metadata_location.starts_with(&format!("{location}/metadata/00000-"))
            && metadata_location.ends_with(".metadata.json"),
        "the first metadata file lives under the table's location, got {metadata_location}"
    );
    // The schema is the one the engine stated, field ids included, and the spec's
    // partition field keeps the id it was stated with.
    assert_eq!(document["schemas"][0]["fields"][2]["id"], json!(3));
    assert_eq!(document["schemas"][0]["fields"][2]["type"], json!("date"));
    assert_eq!(document["partition-specs"][0]["fields"][0]["field-id"], json!(1000));
    assert_eq!(document["properties"]["owner"], json!("tests"));
    assert_eq!(document["current-snapshot-id"], json!(-1));

    // The control plane reports the same table, at the same locations.
    let table = emulator.get_table(REGION, &arn, NAMESPACE, TABLE).await;
    assert_eq!(table.status, 200, "get table: {}", table.body);
    assert_eq!(table.text("metadataLocation"), metadata_location);
    assert_eq!(table.text("warehouseLocation"), location);
    assert_eq!(table.text("format"), "ICEBERG");

    // ... and a load through the catalog answers the document the create answered.
    let loaded = emulator
        .call("GET", &catalog_table_path(&arn, NAMESPACE, TABLE), REGION, None)
        .await;
    assert_eq!(loaded.status, 200, "load: {}", loaded.body);
    assert_eq!(loaded.body.get("metadata"), Some(&document));

    // (the case, the path, the body, the status, the exception)
    let namespaces = catalog_path(&arn, "namespaces");
    let elsewhere = catalog_path(&arn, "namespaces/nowhere/tables");
    let staged = {
        let mut staged = orders();
        staged["name"] = json!("staged");
        staged["stage-create"] = json!(true);
        staged
    };
    let placed = {
        let mut placed = orders();
        placed["name"] = json!("placed");
        placed["location"] = json!("s3://somewhere-else");
        placed
    };
    let rows: Vec<(&str, &str, Value, u16, &str)> = vec![
        ("a table name that is taken", &tables, orders(), 409, "AlreadyExistsException"),
        ("a namespace the warehouse does not hold", &elsewhere, orders(), 404, "NoSuchNamespaceException"),
        ("a staged create", &tables, staged, 501, "NotImplementedException"),
        ("a create that places the table's files", &tables, placed, 400, "BadRequestException"),
        ("a create that states no schema", &tables, json!({ "name": "bare" }), 400, "BadRequestException"),
        ("a name the model does not allow", &tables, json!({ "name": "Not-A-Name", "schema": orders()["schema"] }), 400, "BadRequestException"),
        ("a namespace name that is taken", &namespaces, json!({ "namespace": [NAMESPACE] }), 409, "AlreadyExistsException"),
        ("a namespace of two levels", &namespaces, json!({ "namespace": ["a", "b"] }), 400, "BadRequestException"),
    ];
    for (case, path, body, status, exception) in rows {
        let reply = emulator.call("POST", path, REGION, Some(&body)).await;
        assert_eq!(reply.status, status, "case {case:?}: {}", reply.body);
        assert_eq!(kind(&reply), Some(exception), "case {case:?}: {}", reply.body);
    }
    // A refused create left nothing behind.
    let listed = emulator.list_tables(REGION, &arn, &[]).await;
    assert_eq!(listed.list("tables").len(), 1, "tables: {}", listed.body);

    // A namespace that still holds a table is not dropped; the table is, and then
    // the namespace is.
    let namespace = catalog_path(&arn, &format!("namespaces/{NAMESPACE}"));
    let refused = emulator.call("DELETE", &namespace, REGION, None).await;
    assert_eq!(refused.status, 409, "drop a non-empty namespace: {}", refused.body);
    assert_eq!(kind(&refused), Some("NamespaceNotEmptyException"));
    let table_path = catalog_table_path(&arn, NAMESPACE, TABLE);
    assert_eq!(emulator.call("DELETE", &table_path, REGION, None).await.status, 204);
    let gone = emulator.call("DELETE", &table_path, REGION, None).await;
    assert_eq!(gone.status, 404, "drop an absent table: {}", gone.body);
    assert_eq!(kind(&gone), Some("NoSuchTableException"));
    assert_eq!(emulator.get_table(REGION, &arn, NAMESPACE, TABLE).await.status, 404);
    assert_eq!(emulator.call("DELETE", &namespace, REGION, None).await.status, 204);
    let namespaces = emulator.list_namespaces(REGION, &arn, &[]).await;
    assert!(namespaces.list("namespaces").is_empty(), "namespaces: {}", namespaces.body);
}

#[tokio::test]
async fn a_commit_records_the_snapshots_a_write_states() {
    let emulator = Emulator::new();
    let arn = warehouse(&emulator, "rest-snapshots").await;
    let tables = catalog_path(&arn, &format!("namespaces/{NAMESPACE}/tables"));
    let created = emulator.call("POST", &tables, REGION, Some(&orders())).await;
    assert_eq!(created.status, 200, "create table: {}", created.body);
    let location = created.body["metadata"]["location"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let path = catalog_table_path(&arn, NAMESPACE, TABLE);

    // The first write: the branch does not exist yet, and the commit creates it.
    let first = emulator
        .call("POST", &path, REGION, Some(&append(&location, 11, 1, None)))
        .await;
    assert_eq!(first.status, 200, "first append: {}", first.body);
    let document = &first.body["metadata"];
    assert_eq!(document["current-snapshot-id"], json!(11));
    assert_eq!(document["last-sequence-number"], json!(1));
    assert_eq!(document["refs"]["main"], json!({ "snapshot-id": 11, "type": "branch" }));
    assert_eq!(document["snapshots"], json!([snapshot(&location, 11, 1, None)]));
    assert_eq!(document["snapshot-log"].as_array().map(Vec::len), Some(1));
    assert_eq!(document["snapshot-log"][0]["snapshot-id"], json!(11));
    assert_eq!(document["metadata-log"].as_array().map(Vec::len), Some(1));
    assert!(
        first.text("metadata-location").contains("/metadata/00001-"),
        "a commit writes the table's next metadata file, got {}",
        first.text("metadata-location")
    );

    // A second writer that prepared its commit before the first one landed is
    // refused, and changes nothing.
    let stale = emulator
        .call("POST", &path, REGION, Some(&append(&location, 12, 1, None)))
        .await;
    assert_eq!(stale.status, 409, "stale append: {}", stale.body);
    assert_eq!(kind(&stale), Some("CommitFailedException"));

    // (the case, the updates, the sentence the refusal carries)
    let rows: Vec<(&str, Value, &str)> = vec![
        (
            "a snapshot id the table already has",
            json!([{ "action": "add-snapshot", "snapshot": snapshot(&location, 11, 2, Some(11)) }]),
            "already has a snapshot",
        ),
        (
            "a snapshot written against a stale sequence number",
            json!([{ "action": "add-snapshot", "snapshot": snapshot(&location, 13, 1, Some(11)) }]),
            "older than last sequence number",
        ),
        (
            "a snapshot that names no manifest list",
            json!([{ "action": "add-snapshot", "snapshot": { "snapshot-id": 14 } }]),
            "no manifest-list",
        ),
        (
            "a reference to a snapshot the table does not have",
            json!([{ "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 99 }]),
            "unknown snapshot",
        ),
    ];
    for (case, updates, sentence) in rows {
        let reply = emulator
            .call("POST", &path, REGION, Some(&json!({ "updates": updates })))
            .await;
        assert_eq!(reply.status, 400, "case {case:?}: {}", reply.body);
        let message = reply.body["error"]["message"].as_str().unwrap_or_default();
        assert!(message.contains(sentence), "case {case:?}: got {message:?}");
    }

    // The second write lands on the first, and a tag is set beside the branch.
    let mut second = append(&location, 12, 2, Some(11));
    second["updates"].as_array_mut().expect("updates").push(json!({
        "action": "set-snapshot-ref", "ref-name": "v1", "type": "tag", "snapshot-id": 11,
    }));
    let second = emulator.call("POST", &path, REGION, Some(&second)).await;
    assert_eq!(second.status, 200, "second append: {}", second.body);

    // What a fresh load reports is what the commits recorded.
    let loaded = emulator.call("GET", &path, REGION, None).await;
    let document = &loaded.body["metadata"];
    assert_eq!(document["current-snapshot-id"], json!(12));
    assert_eq!(document["last-sequence-number"], json!(2));
    assert_eq!(document["snapshots"].as_array().map(Vec::len), Some(2));
    assert_eq!(document["snapshot-log"].as_array().map(Vec::len), Some(2));
    assert_eq!(document["refs"]["v1"], json!({ "snapshot-id": 11, "type": "tag" }));
    assert_eq!(loaded.text("metadata-location"), second.text("metadata-location"));

    // Expiring the first snapshot removes it, the tag that named it and its log
    // entry; the current snapshot is untouched.
    let expired = emulator
        .call(
            "POST",
            &path,
            REGION,
            Some(&json!({ "updates": [{ "action": "remove-snapshots", "snapshot-ids": [11] }] })),
        )
        .await;
    assert_eq!(expired.status, 200, "expire: {}", expired.body);
    let document = &expired.body["metadata"];
    assert_eq!(document["snapshots"].as_array().map(Vec::len), Some(1));
    assert_eq!(document["current-snapshot-id"], json!(12));
    assert_eq!(document["refs"].as_object().map(|refs| refs.len()), Some(1));
    assert_eq!(document["snapshot-log"].as_array().map(Vec::len), Some(1));

    // A metrics report an engine sends after a scan or a commit is accepted for a
    // table the catalog holds, and refused for one it does not.
    let report = json!({ "report-type": "commit-report", "table-name": TABLE, "snapshot-id": 12 });
    let accepted = emulator
        .call("POST", &format!("{path}/metrics"), REGION, Some(&report))
        .await;
    assert_eq!(accepted.status, 204, "metrics report: {}", accepted.body);
    let absent = emulator
        .call(
            "POST",
            &format!("{}/metrics", catalog_table_path(&arn, NAMESPACE, "absent")),
            REGION,
            Some(&report),
        )
        .await;
    assert_eq!(absent.status, 404, "metrics for an absent table: {}", absent.body);
    assert_eq!(kind(&absent), Some("NoSuchTableException"));

    // A metadata table is loaded first as a table of a two-level namespace, which
    // this catalog answers as an absent TABLE so the engine falls back to it.
    // (The levels travel joined by the unit separator, percent-encoded.)
    let metadata_table = catalog_path(&arn, &format!("namespaces/{NAMESPACE}%1F{TABLE}/tables/snapshots"));
    let fallback = emulator.call("GET", &metadata_table, REGION, None).await;
    assert_eq!(fallback.status, 404, "metadata table load: {}", fallback.body);
    assert_eq!(kind(&fallback), Some("NoSuchTableException"));

    // Removing the main branch leaves the table with no current snapshot.
    let unset = emulator
        .call(
            "POST",
            &path,
            REGION,
            Some(&json!({ "updates": [{ "action": "remove-snapshot-ref", "ref-name": "main" }] })),
        )
        .await;
    assert_eq!(unset.status, 200, "remove ref: {}", unset.body);
    assert_eq!(unset.body["metadata"]["current-snapshot-id"], json!(-1));
    assert_eq!(unset.body["metadata"]["snapshot-log"], json!([]));
}
