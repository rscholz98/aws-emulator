// SPDX-License-Identifier: CC0-1.0

//! The endpoints of the Iceberg REST catalog that CREATE and DROP what it holds.
//!
//! An engine that is pointed at the catalog alone (Spark's `CREATE NAMESPACE` and
//! `CREATE TABLE`, PyIceberg's `create_namespace` and `create_table`) never calls the
//! control plane: it creates the namespace and the table through the catalog, and
//! drops them the same way. These are those endpoints, where `prefix` is the table
//! bucket's ARN:
//!
//! * `POST /iceberg/v1/{prefix}/namespaces` creates a namespace;
//! * `DELETE /iceberg/v1/{prefix}/namespaces/{namespace}` drops one;
//! * `POST /iceberg/v1/{prefix}/namespaces/{namespace}/tables` creates a table; and
//! * `DELETE /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}` drops one.
//!
//! # One record, one writer
//!
//! Each of them changes the SAME records a modelled operation does, so each one runs
//! that operation's own handler rather than writing the store a second way:
//! `CreateNamespace`, `DeleteNamespace`, `CreateTable` and `DeleteTable` decide what
//! exists, what conflicts and what a store may hold, and the catalog answers their
//! outcome in its own envelope. A namespace or table created here is therefore the one
//! the control plane lists, and the reverse.
//!
//! What the control plane's `CreateTable` cannot carry is the table's description as
//! the catalog states it — a whole Iceberg schema, with the field ids the engine
//! assigned and its nested types — so the table is created through that handler and
//! its metadata document is then written from the catalog's own reading of the request
//! ([`super::schema_of`], [`super::spec_of`], [`super::sort_order_of`]: the readers a
//! commit's updates go through).
//!
//! A STAGED create (`stage-create: true`, the first half of a create-table transaction)
//! is not served: it is answered as unserved rather than creating the table early.

use aws_smithy_runtime_api::http::{Request as RtRequest, Response as RtResponse};
use serde_json::{Map, Value};
use smithy_server_runtime::{Operation, OperationContext};

use super::{
    empty, error, json, CatalogRequest, IcebergCatalog, TableEndpoint, CATALOG_PREFIX,
    NAMESPACES_SEGMENT, TABLES_SEGMENT,
};
use crate::ops::{create_namespace, create_table, delete_namespace, delete_table};
use crate::scaffolded::Scaffolded;
use crate::state::{
    IcebergPartitionFieldRecord, IcebergSnapshots, IcebergSortOrderRecord, IcebergTableMetadata,
};

/// The open table format a table created through the Iceberg catalog has.
const ICEBERG_FORMAT: &str = "ICEBERG";

/// The order id a table's declared sort order takes when the request states none:
/// the first id past the unsorted order's.
const FIRST_SORT_ORDER_ID: i32 = 1;

/// What the catalog says to a create whose body is not a JSON document at all.
const MALFORMED_CREATE: &str = "Malformed request: the body is not a JSON object";

/// One request to create or drop a namespace or a table of the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Provisioning {
    CreateNamespace {
        table_bucket_arn: String,
    },
    DropNamespace {
        table_bucket_arn: String,
        namespace: String,
    },
    CreateTable {
        table_bucket_arn: String,
        namespace: String,
    },
    DropTable {
        table_bucket_arn: String,
        namespace: String,
        table: String,
    },
}

/// The provisioning request `method` and `uri` address, or `None` when they address
/// another endpoint of the catalog or none.
pub(super) fn request_of(method: &str, uri: &str) -> Option<Provisioning> {
    let path = ::service_common::request_path(uri);
    let segments: Vec<&str> = path.strip_prefix(CATALOG_PREFIX)?.split('/').collect();
    let decoded = |segment: &str| ::service_common::percent_decode_path_label(segment);
    match (method, segments.as_slice()) {
        ("POST", [prefix, namespaces]) if *namespaces == NAMESPACES_SEGMENT => {
            Some(Provisioning::CreateNamespace {
                table_bucket_arn: decoded(prefix),
            })
        }
        ("DELETE", [prefix, namespaces, namespace]) if *namespaces == NAMESPACES_SEGMENT => {
            Some(Provisioning::DropNamespace {
                table_bucket_arn: decoded(prefix),
                namespace: decoded(namespace),
            })
        }
        ("POST", [prefix, namespaces, namespace, tables])
            if *namespaces == NAMESPACES_SEGMENT && *tables == TABLES_SEGMENT =>
        {
            Some(Provisioning::CreateTable {
                table_bucket_arn: decoded(prefix),
                namespace: decoded(namespace),
            })
        }
        ("DELETE", [prefix, namespaces, namespace, tables, table])
            if *namespaces == NAMESPACES_SEGMENT && *tables == TABLES_SEGMENT =>
        {
            Some(Provisioning::DropTable {
                table_bucket_arn: decoded(prefix),
                namespace: decoded(namespace),
                table: decoded(table),
            })
        }
        _ => None,
    }
}

impl Provisioning {
    /// What this request acts on, and the control-plane action it is performed
    /// under: the modelled operation whose handler serves it, decided against the
    /// resource that operation is decided against ([`super::governed`]).
    pub(super) fn governed(&self) -> super::Governed {
        match self {
            Self::CreateNamespace { table_bucket_arn } => super::Governed {
                operation: "CreateNamespace",
                table_bucket_arn: table_bucket_arn.clone(),
                table: None,
            },
            Self::DropNamespace {
                table_bucket_arn, ..
            } => super::Governed {
                operation: "DeleteNamespace",
                table_bucket_arn: table_bucket_arn.clone(),
                table: None,
            },
            // The table does not exist yet, so the create is decided on the table
            // bucket it is made in.
            Self::CreateTable {
                table_bucket_arn, ..
            } => super::Governed {
                operation: "CreateTable",
                table_bucket_arn: table_bucket_arn.clone(),
                table: None,
            },
            Self::DropTable {
                table_bucket_arn,
                namespace,
                table,
            } => super::Governed {
                operation: "DeleteTable",
                table_bucket_arn: table_bucket_arn.clone(),
                table: Some((namespace.clone(), table.clone())),
            },
        }
    }
}

/// The status and sentence a modelled handler refused with, read off its error
/// channel. The four operations served here declare the same errors, so one reading
/// covers them.
macro_rules! refusal_of {
    ($error:expr, $modeled:path) => {{
        use $modeled as Modeled;
        match $error {
            Scaffolded::Modeled(Modeled::BadRequestException(refusal)) => (400, refusal.message),
            Scaffolded::Modeled(Modeled::ConflictException(refusal)) => (409, refusal.message),
            Scaffolded::Modeled(Modeled::ForbiddenException(refusal)) => (403, refusal.message),
            Scaffolded::Modeled(Modeled::InternalServerErrorException(refusal)) => {
                (500, refusal.message)
            }
            Scaffolded::Modeled(Modeled::NotFoundException(refusal)) => (404, refusal.message),
            Scaffolded::Modeled(Modeled::TooManyRequestsException(refusal)) => {
                (429, refusal.message)
            }
            Scaffolded::AccessDenied(refusal) => (403, refusal.message),
            Scaffolded::BadRequest(refusal) => (400, refusal.message),
            Scaffolded::ValidationException(_) => (400, None),
            Scaffolded::NotImplemented(_) => (501, None),
        }
    }};
}

/// A modelled handler's refusal in the catalog's envelope. `absent` and `conflict` are
/// the exception types the Iceberg REST catalog specification names a 404 and a 409 of
/// THIS endpoint by, which differ per endpoint; the other classes are named alike
/// everywhere.
fn refused(
    (status, message): (u16, Option<String>),
    absent: &str,
    conflict: &str,
) -> RtResponse {
    let kind = match status {
        400 => "BadRequestException",
        403 => "ForbiddenException",
        404 => absent,
        409 => conflict,
        429 => "TooManyRequestsException",
        501 => "NotImplementedException",
        _ => "InternalServerErrorException",
    };
    error(
        status,
        kind,
        message.as_deref().unwrap_or("The request was refused"),
    )
}

/// Whether `name` can name a namespace or a table of this service: the constraint
/// the model puts on both (`^[0-9a-z_]*$`, 1 to 255 characters). The modelled
/// operations are refused on it before their handler runs; a request that reaches the
/// handler through the catalog is held to it here.
fn is_resource_name(name: &str) -> bool {
    (1..=255).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// The JSON object a create carries, or the refusal for a body that is not one.
fn body_of(req: &RtRequest) -> Result<Value, RtResponse> {
    let Some(body) = req.body().bytes() else {
        return Err(error(500, "InternalServerErrorException", super::UNREADABLE_BODY));
    };
    match ::serde_json::from_slice::<Value>(body) {
        Ok(document) if document.is_object() => Ok(document),
        _ => Err(error(400, "BadRequestException", MALFORMED_CREATE)),
    }
}

impl<Eng: Send + Sync + 'static> IcebergCatalog<Eng> {
    /// Serve one provisioning request.
    pub(super) async fn provision(
        &self,
        request: Provisioning,
        req: &RtRequest,
        ctx: &OperationContext<'_>,
    ) -> RtResponse {
        match request {
            Provisioning::CreateNamespace { table_bucket_arn } => {
                self.create_namespace(req, ctx, table_bucket_arn).await
            }
            Provisioning::DropNamespace {
                table_bucket_arn,
                namespace,
            } => {
                let dropped = delete_namespace::DeleteNamespace::new(self.engine.clone())
                    .handle(
                        crate::ops::types::DeleteNamespaceInput {
                            table_bucket_arn,
                            namespace,
                        },
                        ctx,
                    )
                    .await;
                match dropped {
                    Ok(_) => empty(204),
                    Err(refusal) => {
                        let class =
                            refusal_of!(refusal, delete_namespace::DeleteNamespaceErrorModeled);
                        // The control plane states a namespace that still holds a
                        // table as a client request error; the Iceberg REST catalog
                        // specification names that one case as a conflict (409
                        // `NamespaceNotEmptyException`), which is what an engine's
                        // drop branches on.
                        let class = match class {
                            (400, Some(message))
                                if message == crate::state::NAMESPACE_NOT_EMPTY_MESSAGE =>
                            {
                                (409, Some(message))
                            }
                            other => other,
                        };
                        refused(
                            class,
                            "NoSuchNamespaceException",
                            "NamespaceNotEmptyException",
                        )
                    }
                }
            }
            Provisioning::CreateTable {
                table_bucket_arn,
                namespace,
            } => {
                self.create_table(req, ctx, table_bucket_arn, namespace)
                    .await
            }
            Provisioning::DropTable {
                table_bucket_arn,
                namespace,
                table,
            } => {
                let dropped = delete_table::DeleteTable::new(self.engine.clone())
                    .handle(
                        crate::ops::types::DeleteTableInput {
                            table_bucket_arn,
                            namespace,
                            name: table,
                            version_token: None,
                        },
                        ctx,
                    )
                    .await;
                match dropped {
                    Ok(_) => empty(204),
                    Err(refusal) => refused(
                        refusal_of!(refusal, delete_table::DeleteTableErrorModeled),
                        "NoSuchTableException",
                        "CommitFailedException",
                    ),
                }
            }
        }
    }

    /// Serve `POST .../namespaces`: create the namespace the request names.
    async fn create_namespace(
        &self,
        req: &RtRequest,
        ctx: &OperationContext<'_>,
        table_bucket_arn: String,
    ) -> RtResponse {
        let document = match body_of(req) {
            Ok(document) => document,
            Err(refusal) => return refusal,
        };
        // A namespace is its levels; this service's namespaces have one
        // (`CreateNamespaceRequest.namespace` is bounded at one element).
        let levels: Option<Vec<String>> = document
            .get("namespace")
            .and_then(Value::as_array)
            .map(|levels| {
                levels
                    .iter()
                    .filter_map(|level| level.as_str().map(str::to_string))
                    .collect()
            });
        let Some([namespace]) = levels.as_deref() else {
            return error(
                400,
                "BadRequestException",
                "Invalid request: a namespace of this catalog has exactly one level",
            );
        };
        if !is_resource_name(namespace) {
            return error(
                400,
                "BadRequestException",
                &format!("Invalid namespace name: {namespace}"),
            );
        }
        let created = create_namespace::CreateNamespace::new(self.engine.clone())
            .handle(
                crate::ops::types::CreateNamespaceInput {
                    table_bucket_arn,
                    namespace: vec![namespace.clone()],
                },
                ctx,
            )
            .await;
        match created {
            Ok(created) => {
                let mut members = Map::new();
                members.insert("namespace".to_string(), Value::from(created.namespace));
                // A namespace of this service carries no properties.
                members.insert("properties".to_string(), Value::Object(Map::new()));
                json(200, &Value::Object(members))
            }
            Err(refusal) => refused(
                refusal_of!(refusal, create_namespace::CreateNamespaceErrorModeled),
                "NoSuchNamespaceException",
                "AlreadyExistsException",
            ),
        }
    }

    /// Serve `POST .../tables`: create the table the request describes.
    async fn create_table(
        &self,
        req: &RtRequest,
        ctx: &OperationContext<'_>,
        table_bucket_arn: String,
        namespace: String,
    ) -> RtResponse {
        let document = match body_of(req) {
            Ok(document) => document,
            Err(refusal) => return refusal,
        };
        let invalid = |reason: &str| error(400, "BadRequestException", reason);
        let Some(name) = super::text(&document, "name").filter(|name| is_resource_name(name))
        else {
            return invalid("Invalid request: the table states no valid name");
        };
        if document.get("stage-create").and_then(Value::as_bool) == Some(true) {
            return error(
                501,
                "NotImplementedException",
                "This catalog does not serve a staged table create",
            );
        }
        // S3 Tables owns where a table's files live, so a create may not place them.
        if document.get("location").is_some_and(|location| !location.is_null()) {
            return invalid("Invalid request: the table's location is managed by the service");
        }
        let Some(schema) = document.get("schema") else {
            return invalid("Invalid request: the table states no schema");
        };
        let schema = match super::schema_of(schema) {
            Ok(schema) => schema,
            Err(reason) => return invalid(&reason),
        };
        let mut partition_spec = match document
            .get("partition-spec")
            .filter(|spec| !spec.is_null())
        {
            None => crate::state::IcebergPartitionSpecRecord {
                spec_id: crate::state::INITIAL_SPEC_ID,
                fields: Vec::new(),
            },
            Some(spec) => match super::spec_of(spec) {
                Ok(parsed) => {
                    // The field ids the request states are kept; a field that states
                    // none is numbered by the catalog, as `CreateTable` numbers them.
                    let stated: Vec<Option<i32>> = spec
                        .get("fields")
                        .and_then(Value::as_array)
                        .map(|fields| {
                            fields
                                .iter()
                                .map(|field| super::number(field, "field-id"))
                                .collect()
                        })
                        .unwrap_or_default();
                    let ids = crate::state::assigned_ids(
                        &stated,
                        crate::state::FIRST_PARTITION_FIELD_ID,
                    );
                    crate::state::IcebergPartitionSpecRecord {
                        spec_id: parsed.spec_id,
                        fields: parsed
                            .fields
                            .into_iter()
                            .zip(ids)
                            .map(|(field, field_id)| IcebergPartitionFieldRecord {
                                field_id,
                                ..field
                            })
                            .collect(),
                    }
                }
                Err(reason) => return invalid(&reason),
            },
        };
        partition_spec.spec_id = crate::state::INITIAL_SPEC_ID;
        // Every table carries the unsorted order; a declared order that names a
        // field is the one the table writes in.
        let mut sort_orders = vec![IcebergSortOrderRecord::unsorted()];
        let mut default_sort_order_id = crate::state::UNSORTED_ORDER_ID;
        if let Some(order) = document.get("write-order").filter(|order| !order.is_null()) {
            match super::sort_order_of(order) {
                Ok(parsed) if !parsed.fields.is_empty() => {
                    let order_id = super::number(order, "order-id")
                        .filter(|order_id| *order_id != crate::state::UNSORTED_ORDER_ID)
                        .unwrap_or(FIRST_SORT_ORDER_ID);
                    sort_orders.push(IcebergSortOrderRecord {
                        order_id,
                        ..parsed
                    });
                    default_sort_order_id = order_id;
                }
                Ok(_) => {}
                Err(reason) => return invalid(&reason),
            }
        }
        let stated_properties = document
            .get("properties")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if stated_properties.len() > crate::state::PROPERTIES_PER_TABLE {
            return invalid(&format!(
                "Invalid request: a table carries at most {} properties",
                crate::state::PROPERTIES_PER_TABLE
            ));
        }

        // The table itself is the control plane's to create: it decides the
        // namespace exists, the name is free and the store has room, and mints the
        // table's identity.
        let created = create_table::CreateTable::new(self.engine.clone())
            .handle(
                crate::ops::types::CreateTableInput {
                    table_bucket_arn: table_bucket_arn.clone(),
                    namespace: namespace.clone(),
                    name: name.clone(),
                    format: ICEBERG_FORMAT.to_string(),
                    metadata: None,
                    encryption_configuration: None,
                    storage_class_configuration: None,
                    tags: None,
                },
                ctx,
            )
            .await;
        if let Err(refusal) = created {
            return refused(
                refusal_of!(refusal, create_table::CreateTableErrorModeled),
                "NoSuchNamespaceException",
                "AlreadyExistsException",
            );
        }

        // The table's first metadata document, written from the catalog's reading
        // of the request and stored on the record the create just made.
        let Some(state) = crate::state::service_state(&*self.engine) else {
            return error(503, "ServiceUnavailableException", super::STORE_UNAVAILABLE);
        };
        let now = ::std::time::SystemTime::now();
        let addressed = CatalogRequest {
            table_bucket_arn,
            namespace,
            table: name,
            endpoint: TableEndpoint::Load,
        };
        // The lock covers the state change only: the block ends before the
        // metadata file is written, which awaits Amazon S3.
        let (table_arn, metadata_location, document) = {
            let mut store = state.lock();
            let metadata_id = store.mint_metadata_id();
            let Ok(table) = super::resolve_mut(&mut store, &addressed) else {
                return error(
                    404,
                    "NoSuchTableException",
                    &format!("Table does not exist: {}", super::qualified(&addressed)),
                );
            };
            // The table's id is the last segment of its ARN, and is the UUID its
            // metadata carries — as it is for a table `CreateTable` describes.
            let table_uuid = table
                .table_arn
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_string();
            let metadata = IcebergTableMetadata {
                table_uuid,
                location: table.warehouse_location.clone(),
                last_updated_ms: crate::state::epoch_millis(now),
                current_schema_id: schema.schema_id,
                schemas: vec![schema],
                default_spec_id: partition_spec.spec_id,
                partition_specs: vec![partition_spec],
                sort_orders,
                default_sort_order_id,
                // The properties S3 Tables settles on a table it creates, with the
                // request's own applied over them.
                properties: crate::state::CREATED_TABLE_PROPERTIES
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                    .chain(stated_properties.iter().filter_map(|(key, value)| {
                        value.as_str().map(|value| (key.clone(), value.to_string()))
                    }))
                    .collect(),
                metadata_log: Vec::new(),
                metadata_version: 0,
                snapshots: IcebergSnapshots::default(),
            };
            let metadata_location = crate::state::metadata_location(
                &table.warehouse_location,
                metadata.metadata_version,
                &metadata_id,
            );
            let document = metadata.document();
            table.iceberg = Some(metadata);
            table.metadata_location = Some(metadata_location.clone());
            (table.table_arn.clone(), metadata_location, document)
        };

        if let Some(region) = crate::state::arn_region(&table_arn) {
            crate::service::warehouse_files::metadata_file_written(
                ctx,
                region,
                &metadata_location,
                &document,
            )
            .await;
        }

        let mut members = Map::new();
        members.insert(
            "metadata-location".to_string(),
            Value::from(metadata_location),
        );
        members.insert("metadata".to_string(), document);
        members.insert("config".to_string(), Value::Object(Map::new()));
        json(200, &Value::Object(members))
    }
}

#[cfg(test)]
mod tests {
    use super::{is_resource_name, request_of, Provisioning};

    const PREFIX: &str = "arn%3Aaws%3As3tables%3Aus-east-1%3A000000000000%3Abucket%2Fwarehouse";
    const ARN: &str = "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse";

    #[test]
    fn the_four_provisioning_endpoints_are_claimed_and_nothing_else() {
        assert_eq!(
            request_of("POST", &format!("/iceberg/v1/{PREFIX}/namespaces")),
            Some(Provisioning::CreateNamespace {
                table_bucket_arn: ARN.to_string()
            })
        );
        assert_eq!(
            request_of("DELETE", &format!("/iceberg/v1/{PREFIX}/namespaces/sales")),
            Some(Provisioning::DropNamespace {
                table_bucket_arn: ARN.to_string(),
                namespace: "sales".to_string()
            })
        );
        assert_eq!(
            request_of("POST", &format!("/iceberg/v1/{PREFIX}/namespaces/sales/tables")),
            Some(Provisioning::CreateTable {
                table_bucket_arn: ARN.to_string(),
                namespace: "sales".to_string()
            })
        );
        assert_eq!(
            request_of(
                "DELETE",
                &format!("/iceberg/v1/{PREFIX}/namespaces/sales/tables/orders")
            ),
            Some(Provisioning::DropTable {
                table_bucket_arn: ARN.to_string(),
                namespace: "sales".to_string(),
                table: "orders".to_string()
            })
        );
        // The reads of the same paths, and a commit to a table, are other endpoints.
        for (method, path) in [
            ("GET", "namespaces"),
            ("GET", "namespaces/sales"),
            ("GET", "namespaces/sales/tables"),
            ("POST", "namespaces/sales/tables/orders"),
        ] {
            assert_eq!(
                request_of(method, &format!("/iceberg/v1/{PREFIX}/{path}")),
                None,
                "{method} {path}"
            );
        }
    }

    #[test]
    fn a_resource_name_is_held_to_the_models_constraint() {
        assert!(is_resource_name("daily_sales_2026"));
        for refused in ["", "Sales", "daily-sales", "a.b", &"a".repeat(256)] {
            assert!(!is_resource_name(refused), "{refused}");
        }
    }
}
