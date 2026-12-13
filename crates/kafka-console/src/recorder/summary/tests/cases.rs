//! One representative request and answer for every served API.

use bytes::Bytes;
use kafka_wire::StrBytes;
use kafka_wire::api::{Request, Response};
use kafka_wire::batch::build::BatchBuilder;
use kafka_wire::messages::*;

pub(super) fn s(text: &str) -> StrBytes {
    StrBytes::from_string(text.to_owned())
}
pub(super) fn topic(text: &str) -> TopicName {
    TopicName(s(text))
}
pub(super) fn group(text: &str) -> GroupId {
    GroupId(s(text))
}
pub(super) fn txn(text: &str) -> TransactionalId {
    TransactionalId(s(text))
}

/// A batch of three records from producer 4017 at epoch 2, in a transaction.
pub(super) fn batch() -> Bytes {
    BatchBuilder::new()
        .records(3)
        .producer(4017, 2, 0)
        .attributes(0x10)
        .body(b"PLANTED-RECORD-VALUE".to_vec())
        .build()
}

pub(super) fn produce() -> (Request, Response) {
    let mut p = produce_request::PartitionProduceData::default();
    p.index = 0;
    p.records = Some(batch());
    let mut t = produce_request::TopicProduceData::default();
    t.name = topic("orders");
    t.partition_data = vec![p];
    let mut q = ProduceRequest::default();
    q.acks = -1;
    q.transactional_id = Some(txn("orders-eos"));
    q.topic_data = vec![t];
    let mut pr = produce_response::PartitionProduceResponse::default();
    pr.index = 0;
    pr.error_code = 87;
    pr.error_message = Some(s(
        "Compacted topic cleanup.policy=compact requires every record to have a key",
    ));
    let mut tr = produce_response::TopicProduceResponse::default();
    tr.name = topic("orders");
    tr.partition_responses = vec![pr];
    let mut a = ProduceResponse::default();
    a.responses = vec![tr];
    (Request::Produce(q), Response::Produce(a))
}

pub(super) fn fetch() -> (Request, Response) {
    let mut p = fetch_request::FetchPartition::default();
    p.partition = 1;
    p.fetch_offset = 7402;
    let mut t = fetch_request::FetchTopic::default();
    t.topic = topic("payments.settled");
    t.partitions = vec![p];
    let mut q = FetchRequest::default();
    q.max_wait_ms = 500;
    q.isolation_level = 1;
    q.topics = vec![t];
    let mut pd = fetch_response::PartitionData::default();
    pd.partition_index = 1;
    pd.high_watermark = 7500;
    pd.records = Some(batch());
    let mut tr = fetch_response::FetchableTopicResponse::default();
    tr.topic = topic("payments.settled");
    tr.partitions = vec![pd];
    let mut a = FetchResponse::default();
    a.responses = vec![tr];
    (Request::Fetch(q), Response::Fetch(a))
}

pub(super) fn named<T: Default>(set: impl FnOnce(&mut T)) -> T {
    let mut v = T::default();
    set(&mut v);
    v
}

/// One representative pair for every served API, keyed by the API.
#[allow(clippy::too_many_lines)] // a table of cases: one line of data per API
pub(super) fn cases() -> Vec<(ApiKey, Request, Response)> {
    let (pq, pa) = produce();
    let (fq, fa) = fetch();
    let mut out = vec![(ApiKey::Produce, pq, pa), (ApiKey::Fetch, fq, fa)];
    macro_rules! case {
        ($key:ident, $req:expr, $resp:expr) => {
            out.push((ApiKey::$key, Request::$key($req), Response::$key($resp)));
        };
    }
    case!(
        ListOffsets,
        named(|r: &mut ListOffsetsRequest| {
            r.topics = vec![named(|t: &mut list_offsets_request::ListOffsetsTopic| {
                t.name = topic("orders");
                t.partitions = vec![named(
                    |p: &mut list_offsets_request::ListOffsetsPartition| p.partition_index = 2,
                )];
            })];
        }),
        named(|r: &mut ListOffsetsResponse| {
            r.topics = vec![named(
                |t: &mut list_offsets_response::ListOffsetsTopicResponse| {
                    t.name = topic("orders");
                    t.partitions = vec![named(
                        |p: &mut list_offsets_response::ListOffsetsPartitionResponse| {
                            p.partition_index = 2;
                            p.offset = 16092;
                        },
                    )];
                },
            )];
        })
    );
    case!(
        Metadata,
        MetadataRequest::default(),
        named(|r: &mut MetadataResponse| {
            r.topics = vec![named(|t: &mut metadata_response::MetadataResponseTopic| {
                t.name = Some(topic("orders"))
            })];
        })
    );
    case!(
        OffsetCommit,
        named(|r: &mut OffsetCommitRequest| {
            r.group_id = group("payments-workers");
            r.member_id = s("m-1");
            r.generation_id_or_member_epoch = 4;
            r.topics = vec![named(
                |t: &mut offset_commit_request::OffsetCommitRequestTopic| {
                    t.name = topic("payments.settled");
                    t.partitions = vec![named(
                        |p: &mut offset_commit_request::OffsetCommitRequestPartition| {
                            p.committed_metadata = Some(s("PLANTED-METADATA"))
                        },
                    )];
                },
            )];
        }),
        named(|r: &mut OffsetCommitResponse| {
            r.topics = vec![named(
                |t: &mut offset_commit_response::OffsetCommitResponseTopic| {
                    t.name = topic("payments.settled");
                    t.partitions = vec![named(
                        |p: &mut offset_commit_response::OffsetCommitResponsePartition| {
                            p.error_code = 22
                        },
                    )];
                },
            )];
        })
    );
    case!(
        OffsetFetch,
        named(|r: &mut OffsetFetchRequest| r.group_id = group("search-indexer")),
        OffsetFetchResponse::default()
    );
    case!(
        FindCoordinator,
        named(|r: &mut FindCoordinatorRequest| r.key = s("fulfilment")),
        named(|r: &mut FindCoordinatorResponse| r.error_code = 15)
    );
    case!(
        JoinGroup,
        named(|r: &mut JoinGroupRequest| {
            r.group_id = group("fulfilment");
            r.member_id = s("fulfilment-py-2");
            r.reason = Some(s("rebalance: a member joined"));
        }),
        named(|r: &mut JoinGroupResponse| {
            r.generation_id = 30;
            r.member_id = s("fulfilment-py-2");
        })
    );
    case!(
        Heartbeat,
        named(|r: &mut HeartbeatRequest| {
            r.group_id = group("fulfilment");
            r.member_id = s("fulfilment-py-1");
            r.generation_id = 30;
        }),
        named(|r: &mut HeartbeatResponse| r.error_code = 27)
    );
    case!(
        LeaveGroup,
        named(|r: &mut LeaveGroupRequest| {
            r.group_id = group("fulfilment");
            r.members = vec![named(|m: &mut leave_group_request::MemberIdentity| {
                m.member_id = s("fulfilment-py-2");
                m.reason = Some(s("leaving"));
            })];
        }),
        LeaveGroupResponse::default()
    );
    case!(
        SyncGroup,
        named(|r: &mut SyncGroupRequest| {
            r.group_id = group("fulfilment");
            r.member_id = s("fulfilment-py-1");
            r.generation_id = 30;
        }),
        SyncGroupResponse::default()
    );
    case!(
        DescribeGroups,
        named(|r: &mut DescribeGroupsRequest| r.groups = vec![group("fulfilment")]),
        DescribeGroupsResponse::default()
    );
    case!(
        ListGroups,
        ListGroupsRequest::default(),
        ListGroupsResponse::default()
    );
    case!(
        SaslHandshake,
        named(|r: &mut SaslHandshakeRequest| r.mechanism = s("SCRAM-SHA-256")),
        SaslHandshakeResponse::default()
    );
    case!(
        ApiVersions,
        named(|r: &mut ApiVersionsRequest| {
            r.client_software_name = s("librdkafka");
            r.client_software_version = s("2.3.0");
        }),
        ApiVersionsResponse::default()
    );
    case!(
        CreateTopics,
        named(|r: &mut CreateTopicsRequest| {
            r.topics = vec![named(|t: &mut create_topics_request::CreatableTopic| {
                t.name = topic("clickstream");
                t.configs = vec![named(
                    |c: &mut create_topics_request::CreatableTopicConfig| {
                        c.name = s("sasl.jaas.config");
                        c.value = Some(s("PLANTED-CONFIG-VALUE"));
                    },
                )];
            })];
        }),
        named(|r: &mut CreateTopicsResponse| {
            r.topics = vec![named(
                |t: &mut create_topics_response::CreatableTopicResult| {
                    t.name = topic("clickstream");
                    t.error_code = 36;
                },
            )];
        })
    );
    case!(
        DeleteTopics,
        named(|r: &mut DeleteTopicsRequest| r.topic_names = vec![topic("old")]),
        DeleteTopicsResponse::default()
    );
    case!(
        DeleteRecords,
        named(|r: &mut DeleteRecordsRequest| {
            r.topics = vec![named(
                |t: &mut delete_records_request::DeleteRecordsTopic| t.name = topic("orders"),
            )];
        }),
        DeleteRecordsResponse::default()
    );
    case!(
        InitProducerId,
        named(|r: &mut InitProducerIdRequest| r.transactional_id = Some(txn("orders-eos"))),
        named(|r: &mut InitProducerIdResponse| {
            r.producer_id = ProducerId(4017);
            r.producer_epoch = 2;
        })
    );
    case!(
        AddPartitionsToTxn,
        named(|r: &mut AddPartitionsToTxnRequest| {
            r.v3_and_below_transactional_id = txn("orders-eos");
            r.v3_and_below_producer_id = ProducerId(4017);
            r.v3_and_below_producer_epoch = 2;
        }),
        AddPartitionsToTxnResponse::default()
    );
    case!(
        AddOffsetsToTxn,
        named(|r: &mut AddOffsetsToTxnRequest| {
            r.transactional_id = txn("orders-eos");
            r.group_id = group("payments");
        }),
        AddOffsetsToTxnResponse::default()
    );
    case!(
        EndTxn,
        named(|r: &mut EndTxnRequest| {
            r.transactional_id = txn("orders-eos");
            r.committed = true;
        }),
        EndTxnResponse::default()
    );
    case!(
        TxnOffsetCommit,
        named(|r: &mut TxnOffsetCommitRequest| {
            r.transactional_id = txn("orders-eos");
            r.group_id = group("payments");
        }),
        TxnOffsetCommitResponse::default()
    );
    case!(
        DescribeAcls,
        DescribeAclsRequest::default(),
        DescribeAclsResponse::default()
    );
    case!(
        CreateAcls,
        named(|r: &mut CreateAclsRequest| r.creations =
            vec![create_acls_request::AclCreation::default()]),
        CreateAclsResponse::default()
    );
    case!(
        DeleteAcls,
        DeleteAclsRequest::default(),
        DeleteAclsResponse::default()
    );
    case!(
        DescribeConfigs,
        named(|r: &mut DescribeConfigsRequest| {
            r.resources = vec![named(
                |x: &mut describe_configs_request::DescribeConfigsResource| {
                    x.resource_type = 2;
                    x.resource_name = s("orders");
                },
            )];
        }),
        DescribeConfigsResponse::default()
    );
    case!(
        AlterConfigs,
        named(|r: &mut AlterConfigsRequest| {
            r.resources = vec![named(
                |x: &mut alter_configs_request::AlterConfigsResource| {
                    x.resource_type = 4;
                    x.resource_name = s("0");
                    x.configs = vec![named(|c: &mut alter_configs_request::AlterableConfig| {
                        c.name = s("ssl.key.password");
                        c.value = Some(s("PLANTED-ALTER-VALUE"));
                    })];
                },
            )];
        }),
        AlterConfigsResponse::default()
    );
    case!(
        SaslAuthenticate,
        named(|r: &mut SaslAuthenticateRequest| r.auth_bytes =
            Bytes::from_static(b"\0alice\0PLANTED-PASSWORD")),
        named(|r: &mut SaslAuthenticateResponse| {
            r.error_code = 58;
            r.auth_bytes = Bytes::from_static(b"PLANTED-SERVER-FIRST");
        })
    );
    case!(
        CreatePartitions,
        named(|r: &mut CreatePartitionsRequest| {
            r.topics = vec![named(
                |t: &mut create_partitions_request::CreatePartitionsTopic| {
                    t.name = topic("orders");
                    t.count = 6;
                },
            )];
        }),
        named(|r: &mut CreatePartitionsResponse| {
            r.results = vec![named(
                |t: &mut create_partitions_response::CreatePartitionsTopicResult| {
                    t.name = topic("orders");
                    t.error_code = 37;
                },
            )];
        })
    );
    case!(
        DeleteGroups,
        named(|r: &mut DeleteGroupsRequest| r.groups_names = vec![group("idle")]),
        DeleteGroupsResponse::default()
    );
    case!(
        IncrementalAlterConfigs,
        named(|r: &mut IncrementalAlterConfigsRequest| {
            r.resources = vec![named(
                |x: &mut incremental_alter_configs_request::AlterConfigsResource| {
                    x.resource_type = 2;
                    x.resource_name = s("orders");
                },
            )];
        }),
        IncrementalAlterConfigsResponse::default()
    );
    case!(
        OffsetDelete,
        named(|r: &mut OffsetDeleteRequest| r.group_id = group("idle")),
        OffsetDeleteResponse::default()
    );
    case!(
        DescribeCluster,
        DescribeClusterRequest::default(),
        DescribeClusterResponse::default()
    );
    case!(
        DescribeProducers,
        named(|r: &mut DescribeProducersRequest| {
            r.topics = vec![named(|t: &mut describe_producers_request::TopicRequest| {
                t.name = topic("orders");
                t.partition_indexes = vec![0];
            })];
        }),
        DescribeProducersResponse::default()
    );
    case!(
        DescribeTransactions,
        named(|r: &mut DescribeTransactionsRequest| r.transactional_ids = vec![txn("orders-eos")]),
        DescribeTransactionsResponse::default()
    );
    case!(
        ListTransactions,
        ListTransactionsRequest::default(),
        ListTransactionsResponse::default()
    );
    case!(
        ConsumerGroupHeartbeat,
        named(|r: &mut ConsumerGroupHeartbeatRequest| {
            r.group_id = group("fulfilment");
            r.member_id = s("m");
            r.member_epoch = 5;
        }),
        ConsumerGroupHeartbeatResponse::default()
    );
    case!(
        ConsumerGroupDescribe,
        named(|r: &mut ConsumerGroupDescribeRequest| r.group_ids = vec![group("fulfilment")]),
        ConsumerGroupDescribeResponse::default()
    );
    case!(
        DescribeUserScramCredentials,
        DescribeUserScramCredentialsRequest::default(),
        DescribeUserScramCredentialsResponse::default()
    );
    case!(
        AlterUserScramCredentials,
        named(|r: &mut AlterUserScramCredentialsRequest| {
            r.upsertions = vec![named(
                |u: &mut alter_user_scram_credentials_request::ScramCredentialUpsertion| {
                    u.name = s("alice");
                    u.salt = Bytes::from_static(b"PLANTED-SALT");
                    u.salted_password = Bytes::from_static(b"PLANTED-SALTED-PASSWORD");
                },
            )];
        }),
        AlterUserScramCredentialsResponse::default()
    );
    case!(
        OffsetForLeaderEpoch,
        named(|r: &mut OffsetForLeaderEpochRequest| {
            r.topics = vec![named(
                |t: &mut offset_for_leader_epoch_request::OffsetForLeaderTopic| {
                    t.topic = topic("orders");
                    t.partitions = vec![named(
                        |p: &mut offset_for_leader_epoch_request::OffsetForLeaderPartition| {
                            p.partition = 1;
                            p.leader_epoch = 0;
                        },
                    )];
                },
            )];
        }),
        named(|r: &mut OffsetForLeaderEpochResponse| {
            r.topics = vec![named(
                |t: &mut offset_for_leader_epoch_response::OffsetForLeaderTopicResult| {
                    t.topic = topic("orders");
                    t.partitions = vec![named(
                        |p: &mut offset_for_leader_epoch_response::EpochEndOffset| {
                            p.partition = 1;
                            p.leader_epoch = 0;
                            p.end_offset = 42;
                        },
                    )];
                },
            )];
        })
    );
    case!(
        DescribeLogDirs,
        DescribeLogDirsRequest::default(),
        named(|r: &mut DescribeLogDirsResponse| {
            r.results = vec![named(
                |d: &mut describe_log_dirs_response::DescribeLogDirsResult| {
                    d.log_dir = s("/PLANTED-PATH");
                    d.topics = vec![named(
                        |t: &mut describe_log_dirs_response::DescribeLogDirsTopic| {
                            t.name = topic("orders");
                            t.partitions = vec![
                                describe_log_dirs_response::DescribeLogDirsPartition::default(),
                            ];
                        },
                    )];
                },
            )];
        })
    );
    case!(
        DescribeClientQuotas,
        named(|r: &mut DescribeClientQuotasRequest| {
            r.components = vec![named(
                |c: &mut describe_client_quotas_request::ComponentData| {
                    c.entity_type = s("user");
                    c._match = Some(s("PLANTED-USER"));
                },
            )];
        }),
        DescribeClientQuotasResponse::default()
    );
    case!(
        AlterClientQuotas,
        named(|r: &mut AlterClientQuotasRequest| {
            r.entries = vec![named(|e: &mut alter_client_quotas_request::EntryData| {
                e.entity = vec![named(|p: &mut alter_client_quotas_request::EntityData| {
                    p.entity_type = s("user");
                    p.entity_name = Some(s("PLANTED-USER"));
                })];
            })];
        }),
        named(|r: &mut AlterClientQuotasResponse| {
            r.entries = vec![named(|e: &mut alter_client_quotas_response::EntryData| {
                e.error_code = 42;
                e.error_message = Some(s("Quota producer_byte_rate must be greater than 0"));
            })];
        })
    );
    case!(
        GetTelemetrySubscriptions,
        GetTelemetrySubscriptionsRequest::default(),
        GetTelemetrySubscriptionsResponse::default()
    );
    case!(
        PushTelemetry,
        named(|r: &mut PushTelemetryRequest| r.metrics = Bytes::from_static(b"PLANTED-METRICS")),
        PushTelemetryResponse::default()
    );
    super::cases_share::share(&mut out);
    super::cases_streams::streams(&mut out);
    super::cases_admin::admin(&mut out);
    out
}
