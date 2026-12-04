// SPDX-License-Identifier: CC0-1.0

//! The Amazon S3 side of a table's warehouse location.
//!
//! A table's `warehouseLocation` is an S3 location (`s3://<table id>--table-s3`), and it
//! is where an Iceberg engine reads and writes the table's files THROUGH AMAZON S3: the
//! data files, manifests and manifest lists of a write go in with `PutObject` (Iceberg's
//! `S3FileIO`), and the metadata file the catalog names as the table's
//! `metadataLocation` is read back with `GetObject`. A location no bucket stands behind
//! refuses every one of those calls with `NoSuchBucket`, so a table could be created and
//! loaded but never written to.
//!
//! So this module is what puts the location in Amazon S3:
//!
//! * [`provisioned`] creates the bucket behind a table's warehouse location, when the
//!   table itself is created; and
//! * [`metadata_file_written`] stores a metadata document under the key its
//!   `metadataLocation` names, each time the catalog writes one — the create's first
//!   file, and one per commit after it.
//!
//! Both reach Amazon S3 the way every emulated service reaches another: the in-process
//! client of [`::service_common::s3_client`], signed with the emulator's own credentials.
//!
//! # Best effort
//!
//! Neither refuses the request it is made for. The table's record is this service's own
//! and is already stored when either runs; an emulator assembled with no Amazon S3 beside
//! this service (a test that mounts S3 Tables alone, say) has nowhere to put the files,
//! and its control plane and catalog still answer exactly as before. What could not be
//! written is logged, never returned.
//!
//! Call both with NO state guard held — they await.

use ::serde_json::Value;
use ::smithy_server_runtime::OperationContext;

/// The scheme a warehouse location and a metadata location are spelled with.
const S3_SCHEME: &str = "s3://";

/// The Region whose buckets are created with no location constraint: Amazon S3's
/// `CreateBucket` takes a `LocationConstraint` for every Region but this one.
const UNCONSTRAINED_REGION: &str = "us-east-1";

/// The media type an Iceberg table metadata file is stored under.
const METADATA_CONTENT_TYPE: &str = "application/json";

/// The bucket and key an S3 location names; the key is empty for a location that names
/// a bucket alone. `None` for a location that is not an S3 one.
fn bucket_and_key(location: &str) -> Option<(&str, &str)> {
    let path = location.strip_prefix(S3_SCHEME)?;
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    (!bucket.is_empty()).then_some((bucket, key))
}

/// Create the bucket behind `warehouse_location`, in `region`.
///
/// Idempotent: a bucket that is already there (this account's own) is what was asked
/// for, so every outcome but a created or already-held bucket is logged and nothing is
/// returned ([module docs](self)).
pub(crate) async fn provisioned(ctx: &OperationContext<'_>, region: &str, warehouse_location: &str) {
    let Some((bucket, _)) = bucket_and_key(warehouse_location) else {
        return;
    };
    let client = ::service_common::s3_client::s3_client(ctx.callback(), region);
    let mut create = client.create_bucket().bucket(bucket);
    if region != UNCONSTRAINED_REGION {
        create = create.create_bucket_configuration(
            ::aws_sdk_s3::types::CreateBucketConfiguration::builder()
                .location_constraint(::aws_sdk_s3::types::BucketLocationConstraint::from(region))
                .build(),
        );
    }
    // The marker Amazon S3 requires before it creates a bucket under the suffix
    // S3 Tables reserves ([`crate::state::WarehouseBucketProvisioning`]).
    let created = create
        .customize()
        .mutate_request(|request| {
            request.add_extension(crate::state::WarehouseBucketProvisioning);
        })
        .send()
        .await;
    if let Err(error) = created {
        let held = error
            .as_service_error()
            .is_some_and(|error| error.is_bucket_already_owned_by_you());
        if !held {
            ::tracing::warn!(
                bucket,
                error = %::aws_sdk_s3::error::DisplayErrorContext(&error),
                "the bucket behind a table's warehouse location could not be created",
            );
        }
    }
}

/// Store `document` as the metadata file `metadata_location` names, in `region`.
///
/// The bucket is the table's warehouse bucket, which [`provisioned`] created with the
/// table; a table created before this service did so gets it here, so the file a catalog
/// answer names is one Amazon S3 serves either way.
pub(crate) async fn metadata_file_written(
    ctx: &OperationContext<'_>,
    region: &str,
    metadata_location: &str,
    document: &Value,
) {
    let Some((bucket, key)) = bucket_and_key(metadata_location) else {
        return;
    };
    if key.is_empty() {
        return;
    }
    let client = ::service_common::s3_client::s3_client(ctx.callback(), region);
    let put = || {
        client
            .put_object()
            .bucket(bucket)
            .key(key)
            .content_type(METADATA_CONTENT_TYPE)
            .body(document.to_string().into_bytes().into())
            .send()
    };
    let mut written = put().await;
    if written.is_err() {
        provisioned(ctx, region, &format!("{S3_SCHEME}{bucket}")).await;
        written = put().await;
    }
    if let Err(error) = written {
        ::tracing::warn!(
            bucket,
            key,
            error = %::aws_sdk_s3::error::DisplayErrorContext(&error),
            "a table's metadata file could not be written to its warehouse location",
        );
    }
}

/// Empty and delete the bucket behind `warehouse_location`, in `region`: what dropping
/// the table does to its files.
pub(crate) async fn removed(ctx: &OperationContext<'_>, region: &str, warehouse_location: &str) {
    let Some((bucket, _)) = bucket_and_key(warehouse_location) else {
        return;
    };
    let client = ::service_common::s3_client::s3_client(ctx.callback(), region);
    let mut continuation: Option<String> = None;
    loop {
        let Ok(page) = client
            .list_objects_v2()
            .bucket(bucket)
            .set_continuation_token(continuation.take())
            .send()
            .await
        else {
            // No bucket to empty, or no Amazon S3 to ask: nothing is left behind.
            return;
        };
        for object in page.contents() {
            if let Some(key) = object.key() {
                let _ = client.delete_object().bucket(bucket).key(key).send().await;
            }
        }
        continuation = page.next_continuation_token().map(str::to_string);
        if continuation.is_none() {
            break;
        }
    }
    if let Err(error) = client.delete_bucket().bucket(bucket).send().await {
        ::tracing::warn!(
            bucket,
            error = %::aws_sdk_s3::error::DisplayErrorContext(&error),
            "the bucket behind a dropped table's warehouse location could not be deleted",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::bucket_and_key;

    #[test]
    fn an_s3_location_names_its_bucket_and_key() {
        assert_eq!(
            bucket_and_key("s3://abc--table-s3/metadata/00000-x.metadata.json"),
            Some(("abc--table-s3", "metadata/00000-x.metadata.json"))
        );
        assert_eq!(bucket_and_key("s3://abc--table-s3"), Some(("abc--table-s3", "")));
        assert_eq!(bucket_and_key("https://abc/key"), None);
        assert_eq!(bucket_and_key("s3://"), None);
    }
}
