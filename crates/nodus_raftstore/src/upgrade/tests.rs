use super::*;
use openraft::{CommittedLeaderId, LogId, Membership};
fn roster() -> StoredMembership<u64, BasicNode> {
    StoredMembership::new(
        Some(LogId::new(CommittedLeaderId::new(1, 1), 1)),
        Membership::new(
            vec![[1, 2].into()],
            BTreeMap::from([
                (1, BasicNode::new("one")),
                (2, BasicNode::new("two")),
                (3, BasicNode::new("learner")),
            ]),
        ),
    )
}
fn command(old: &RecordV1, operation: OperationV1) -> CommandV1 {
    let session = Uuid::new_v4();
    CommandV1 {
        expected_revision: old.revision,
        target_level: (old.cluster_version + 1 >= TXN_AUTHORITY_LEVEL)
            .then_some(old.cluster_version + 1),
        membership: roster(),
        session,
        operation,
        reports: (1..=3)
            .map(|id| {
                let mut report = CapabilityV1::local(id, session);
                report.ready_for_finalize = true;
                report.catalog_transition_applied = catalog_upgrade_in_flight(old);
                report
            })
            .collect(),
    }
}
#[test]
fn every_voter_and_learner_is_required_and_reports_are_bound_to_challenge() {
    let old = RecordV1::default();
    for defect in 0..6 {
        let mut cmd = command(&old, OperationV1::Start);
        match defect {
            0 => {
                cmd.reports.pop();
            }
            1 => {
                cmd.reports[2].node_id = 99;
            }
            2 => {
                cmd.reports[2] = cmd.reports[0].clone();
            }
            3 => {
                cmd.reports[1].challenge = Uuid::new_v4();
            }
            4 => {
                cmd.reports[1].snapshot_version = 1;
            }
            _ => {
                cmd.reports[1].ready_for_finalize = false;
            }
        }
        assert!(transition(&old, &cmd, &roster(), 2).is_err());
    }
}
#[test]
fn finalization_requires_fresh_reports_and_exact_stable_membership() {
    let start = command(&RecordV1::default(), OperationV1::Start);
    let rolling = transition(&RecordV1::default(), &start, &roster(), 2).unwrap();
    assert_eq!(rolling.cluster_version, 1);
    assert!(
        transition(
            &rolling,
            &command(&rolling, OperationV1::Finalize),
            &roster(),
            3
        )
        .is_err()
    );
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        3,
    )
    .unwrap();
    let mut stale = command(&ready, OperationV1::Finalize);
    stale.session = ready.session;
    stale.reports = ready.reports.values().cloned().collect();
    assert!(transition(&ready, &stale, &roster(), 4).is_err());
    let mut moved = roster();
    moved = StoredMembership::new(
        moved.log_id().to_owned(),
        Membership::new(
            vec![[1, 2, 3].into()],
            BTreeMap::from([
                (1, BasicNode::new("one")),
                (2, BasicNode::new("two")),
                (3, BasicNode::new("learner")),
            ]),
        ),
    );
    assert!(transition(&ready, &command(&ready, OperationV1::Finalize), &moved, 4).is_err());
    let final_state = transition(
        &ready,
        &command(&ready, OperationV1::Finalize),
        &roster(),
        4,
    )
    .unwrap();
    assert_eq!(final_state.cluster_version, 2);
    assert!(
        transition(
            &final_state,
            &command(&final_state, OperationV1::Rollback),
            &roster(),
            5
        )
        .is_err()
    );
    assert!(decode(&serde_json::to_vec(&final_state).unwrap()).is_ok());
    let kv = nodus_storage_mem::MemKvEngine::new();
    let txn = TxnId::new();
    kv.write_intent(
        txn,
        Bytes::from_static(KEY),
        Bytes::from(serde_json::to_vec(&final_state).unwrap()),
    )
    .unwrap();
    kv.commit(txn, 4).unwrap();
    let mut changed = final_state.clone();
    changed.revision = 5;
    assert!(validate_snapshot(&kv, &serde_json::to_vec(&changed).unwrap(), None).is_err());
    assert!(validate_snapshot(&kv, &serde_json::to_vec(&final_state).unwrap(), None).is_ok());
}
#[test]
fn rollback_is_durable_revision_and_old_sessions_cannot_resume() {
    let old = RecordV1::default();
    let cmd = command(&old, OperationV1::Start);
    let rolling = transition(&old, &cmd, &roster(), 2).unwrap();
    let idle = transition(
        &rolling,
        &command(&rolling, OperationV1::Rollback),
        &roster(),
        3,
    )
    .unwrap();
    assert_eq!(idle.phase, Phase::Idle);
    assert!(transition(&idle, &cmd, &roster(), 4).is_err());
    assert_eq!(idle.cluster_version, 1);
}
#[test]
fn corrupt_unknown_or_incomplete_authority_fails_closed() {
    for bytes in [b"garbage".as_slice(), b"{\"version\":99}", b"{}"] {
        assert!(decode(bytes).is_err());
    }
    let old = RecordV1 {
        cluster_version: 2,
        ..Default::default()
    };
    assert!(decode(&serde_json::to_vec(&old).unwrap()).is_err());
    let beyond = RecordV1 {
        cluster_version: MAX_CLUSTER_VERSION + 1,
        ..Default::default()
    };
    assert!(decode(&serde_json::to_vec(&beyond).unwrap()).is_err());
}

fn finalized_two() -> RecordV1 {
    let mut old = RecordV1::default();
    for (index, action) in [
        (2, OperationV1::Start),
        (3, OperationV1::Refresh),
        (4, OperationV1::Finalize),
    ] {
        old = transition(&old, &command(&old, action), &roster(), index).unwrap();
    }
    assert_eq!(old.phase, Phase::Finalized);
    assert_eq!(old.cluster_version, 2);
    old
}

#[test]
fn sequential_lifecycle_restarts_after_finalized_and_reaches_level_four() {
    let two = finalized_two();
    // Only a fresh Start reopens a finalized authority; every other operation
    // stays closed, and a replayed session challenge is rejected.
    for operation in [
        OperationV1::Refresh,
        OperationV1::Finalize,
        OperationV1::Rollback,
    ] {
        assert!(transition(&two, &command(&two, operation), &roster(), 5).is_err());
    }
    let mut replayed = command(&two, OperationV1::Start);
    replayed.session = two.session;
    for report in &mut replayed.reports {
        report.challenge = two.session;
    }
    assert!(transition(&two, &replayed, &roster(), 5).is_err());
    // The in-flight upgrade keeps the finalized base level until finalization.
    let rolling = transition(&two, &command(&two, OperationV1::Start), &roster(), 5).unwrap();
    assert_eq!(rolling.phase, Phase::RollingNodes);
    assert_eq!(rolling.cluster_version, 2);
    assert!(decode(&serde_json::to_vec(&rolling).unwrap()).is_ok());
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        6,
    )
    .unwrap();
    assert_eq!(ready.cluster_version, 2);
    let three = transition(
        &ready,
        &command(&ready, OperationV1::Finalize),
        &roster(),
        7,
    )
    .unwrap();
    assert_eq!(three.phase, Phase::Finalized);
    assert_eq!(three.cluster_version, 3);
    assert!(decode(&serde_json::to_vec(&three).unwrap()).is_ok());

    let rolling = transition(&three, &command(&three, OperationV1::Start), &roster(), 8).unwrap();
    assert_eq!(rolling.cluster_version, 3);
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        9,
    )
    .unwrap();
    let four = transition(
        &ready,
        &command(&ready, OperationV1::Finalize),
        &roster(),
        10,
    )
    .unwrap();
    assert_eq!(four.phase, Phase::Finalized);
    assert_eq!(four.cluster_version, WRITE_BATCH_LEVEL);
    assert!(decode(&serde_json::to_vec(&four).unwrap()).is_ok());
    // Earlier finalized levels never reopen rollback while a later upgrade runs.
    assert!(transition(&four, &command(&four, OperationV1::Rollback), &roster(), 11).is_err());
    let rolling = transition(&four, &command(&four, OperationV1::Start), &roster(), 11).unwrap();
    assert_eq!(rolling.cluster_version, 4);
    assert!(
        transition(
            &rolling,
            &command(&rolling, OperationV1::Rollback),
            &roster(),
            12
        )
        .is_err()
    );
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        12,
    )
    .unwrap();
    let five = transition(
        &ready,
        &command(&ready, OperationV1::Finalize),
        &roster(),
        13,
    )
    .unwrap();
    assert_eq!(five.cluster_version, TXN_AUTHORITY_LEVEL);
    let mut ddl = five;
    for (index, operation) in [
        (14, OperationV1::Start),
        (15, OperationV1::Refresh),
        (16, OperationV1::Finalize),
    ] {
        let command = command(&ddl, operation);
        for member in 0..command.reports.len() {
            let mut stale_reader = command.clone();
            stale_reader.reports[member].txn_authority_version = Some(TXN_AUTHORITY_VERSION);
            assert!(transition(&ddl, &stale_reader, &roster(), index).is_err());
        }
        if matches!(command.operation, OperationV1::Finalize) {
            for member in 0..command.reports.len() {
                let mut lagging_replica = command.clone();
                lagging_replica.reports[member].catalog_transition_applied = false;
                assert!(transition(&ddl, &lagging_replica, &roster(), index).is_err());
            }
        }
        assert_eq!(ddl.cluster_version, TXN_AUTHORITY_LEVEL);
        ddl = transition(&ddl, &command, &roster(), index).unwrap();
        assert_eq!(consensus_level(&ddl), TRANSACTIONAL_DDL_LEVEL);
    }
    assert_eq!(ddl.cluster_version, TRANSACTIONAL_DDL_LEVEL);
    let mut placement = ddl;
    for (index, action) in [
        (17, OperationV1::Start),
        (18, OperationV1::Refresh),
        (19, OperationV1::Finalize),
    ] {
        placement = transition(&placement, &command(&placement, action), &roster(), index).unwrap();
    }
    assert_eq!(placement.cluster_version, PLACEMENT_LEVEL);
    for (index, action) in [
        (20, OperationV1::Start),
        (21, OperationV1::Refresh),
        (22, OperationV1::Finalize),
    ] {
        let cmd = command(&placement, action);
        for member in 0..cmd.reports.len() {
            let mut stale = cmd.clone();
            stale.reports[member].txn_authority_version = Some(CATALOG_TXN_READER);
            assert!(transition(&placement, &stale, &roster(), index).is_err());
        }
        placement = transition(&placement, &cmd, &roster(), index).unwrap();
        assert_eq!(consensus_level(&placement), READ_FENCE_LEVEL);
    }
    assert_eq!(placement.cluster_version, READ_FENCE_LEVEL);
    assert!(
        transition(
            &placement,
            &command(&placement, OperationV1::Start),
            &roster(),
            23
        )
        .is_err()
    );
}

#[test]
fn level_three_requires_migration_capability_from_every_voter_and_learner() {
    let two = finalized_two();
    for defect in 0..4 {
        let mut cmd = command(&two, OperationV1::Start);
        match defect {
            0 => cmd.reports[0].migration_version = None,
            1 => cmd.reports[1].migration_version = Some(3),
            // The learner (node 3) must report the capability as well.
            2 => cmd.reports[2].migration_version = None,
            _ => {
                for report in &mut cmd.reports {
                    report.migration_version = None;
                }
            }
        }
        assert!(transition(&two, &cmd, &roster(), 5).is_err());
    }
    // Refresh and Finalize enforce the same gate while level 3 is in flight.
    let rolling = transition(&two, &command(&two, OperationV1::Start), &roster(), 5).unwrap();
    let mut refresh = command(&rolling, OperationV1::Refresh);
    refresh.reports[2].migration_version = None;
    assert!(transition(&rolling, &refresh, &roster(), 6).is_err());
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        6,
    )
    .unwrap();
    let mut finalize = command(&ready, OperationV1::Finalize);
    finalize.reports[0].migration_version = Some(3);
    assert!(transition(&ready, &finalize, &roster(), 7).is_err());
    // Level 2 steps never require the field, so older readers can run 1 -> 2.
    let start = command(&RecordV1::default(), OperationV1::Start);
    let mut legacy = serde_json::to_value(&start).unwrap();
    for report in legacy["reports"].as_array_mut().unwrap() {
        report.as_object_mut().unwrap().remove("migration_version");
    }
    let legacy: CommandV1 = serde_json::from_value(legacy).unwrap();
    assert!(transition(&RecordV1::default(), &legacy, &roster(), 2).is_ok());
}

#[test]
fn level_four_requires_write_batch_capability_from_every_voter_and_learner() {
    let mut three = finalized_two();
    for (index, action) in [
        (5, OperationV1::Start),
        (6, OperationV1::Refresh),
        (7, OperationV1::Finalize),
    ] {
        three = transition(&three, &command(&three, action), &roster(), index).unwrap();
    }
    for defect in 0..4 {
        let mut cmd = command(&three, OperationV1::Start);
        match defect {
            0 => cmd.reports[0].write_batch_version = None,
            1 => cmd.reports[1].write_batch_version = Some(WRITE_BATCH_VERSION - 1),
            2 => cmd.reports[2].write_batch_version = None,
            _ => {
                for report in &mut cmd.reports {
                    report.write_batch_version = None;
                }
            }
        }
        assert!(transition(&three, &cmd, &roster(), 8).is_err());
    }
    let rolling = transition(&three, &command(&three, OperationV1::Start), &roster(), 8).unwrap();
    let mut refresh = command(&rolling, OperationV1::Refresh);
    refresh.reports[2].write_batch_version = None;
    assert!(transition(&rolling, &refresh, &roster(), 9).is_err());
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        9,
    )
    .unwrap();
    let mut finalize = command(&ready, OperationV1::Finalize);
    finalize.reports[0].write_batch_version = Some(WRITE_BATCH_VERSION - 1);
    assert!(transition(&ready, &finalize, &roster(), 10).is_err());

    let two = finalized_two();
    let mut level3 = command(&two, OperationV1::Start);
    for report in &mut level3.reports {
        report.write_batch_version = None;
    }
    assert!(transition(&two, &level3, &roster(), 5).is_ok());
}

#[test]
fn snapshot_cannot_roll_back_or_mutate_level_three_authority() {
    let two = finalized_two();
    let rolling = transition(&two, &command(&two, OperationV1::Start), &roster(), 5).unwrap();
    let ready = transition(
        &rolling,
        &command(&rolling, OperationV1::Refresh),
        &roster(),
        6,
    )
    .unwrap();
    let three = transition(
        &ready,
        &command(&ready, OperationV1::Finalize),
        &roster(),
        7,
    )
    .unwrap();
    let kv = nodus_storage_mem::MemKvEngine::new();
    let txn = TxnId::new();
    kv.write_intent(
        txn,
        Bytes::from_static(KEY),
        Bytes::from(serde_json::to_vec(&three).unwrap()),
    )
    .unwrap();
    kv.commit(txn, 7).unwrap();
    // A newer snapshot at a lower cluster-compatibility level is a rollback.
    let mut lower = three.clone();
    lower.revision = 8;
    lower.cluster_version = 2;
    assert!(validate_snapshot(&kv, &serde_json::to_vec(&lower).unwrap(), None).is_err());
    // A finalized record is immutable even at a newer revision.
    let mut changed = three.clone();
    changed.revision = 8;
    assert!(validate_snapshot(&kv, &serde_json::to_vec(&changed).unwrap(), None).is_err());
    assert!(validate_snapshot(&kv, &serde_json::to_vec(&three).unwrap(), None).is_ok());
}

#[test]
fn preflight_blocks_while_a_migration_journal_exists() {
    let kv = nodus_storage_mem::MemKvEngine::new();
    assert!(preflight(&kv).unwrap());
    let journal = TxnId::new();
    kv.write_intent(
        journal,
        Bytes::from_static(b"\x01migration/v1/table/9"),
        Bytes::from_static(b"planned"),
    )
    .unwrap();
    kv.commit(journal, 11).unwrap();
    assert!(!preflight(&kv).unwrap());
}

#[test]
fn preflight_ignores_local_raft_intents_but_reports_user_and_decision_state() {
    let kv = nodus_storage_mem::MemKvEngine::new();
    let housekeeping = TxnId::new();
    for key in [b"\0raft\0log".as_slice(), b"shard-a\0\0raft\0applied"] {
        kv.write_intent(
            housekeeping,
            Bytes::copy_from_slice(key),
            Bytes::from_static(b"busy"),
        )
        .unwrap();
    }
    assert!(preflight(&kv).unwrap());
    let user = TxnId::new();
    kv.write_intent(
        user,
        Bytes::from_static(b"shard-a\0row"),
        Bytes::from_static(b"pending"),
    )
    .unwrap();
    assert!(!preflight(&kv).unwrap());
    kv.abort(user).unwrap();
    assert!(preflight(&kv).unwrap());
    let decision = TxnId::new();
    kv.write_intent(
        decision,
        Bytes::from_static(b"\0txn2pc\0decision"),
        Bytes::from_static(b"unresolved"),
    )
    .unwrap();
    kv.commit(decision, 10).unwrap();
    assert!(!preflight(&kv).unwrap());
}

#[test]
fn base_authority_bytes_match_reader_that_discards_admission_capability() {
    let mut old = RecordV1::default();
    for (index, action) in [
        (2, OperationV1::Start),
        (3, OperationV1::Refresh),
        (4, OperationV1::Finalize),
    ] {
        let cmd = command(&old, action);
        assert!(cmd.reports.iter().all(|r| r.admission_version == 1));
        assert_eq!(
            cmd.reports
                .iter()
                .map(|r| r.migration_version)
                .collect::<Vec<_>>(),
            vec![Some(PLACEMENT_READER); 3]
        );
        assert_eq!(
            cmd.reports
                .iter()
                .map(|r| r.write_batch_version)
                .collect::<Vec<_>>(),
            vec![Some(WRITE_BATCH_VERSION); 3]
        );
        let mut legacy_json = serde_json::to_value(&cmd).unwrap();
        for report in legacy_json["reports"].as_array_mut().unwrap() {
            let report = report.as_object_mut().unwrap();
            report.remove("admission_version");
            report.remove("migration_version");
            report.remove("write_batch_version");
            report.remove("txn_authority_version");
        }
        let legacy: CommandV1 = serde_json::from_value(legacy_json).unwrap();
        let new = transition(&old, &cmd, &roster(), index).unwrap();
        let old_reader = transition(&old, &legacy, &roster(), index).unwrap();
        let bytes = serde_json::to_vec(&new).unwrap();
        assert_eq!(bytes, serde_json::to_vec(&old_reader).unwrap());
        let text = String::from_utf8(bytes).unwrap();
        assert!(!text.contains("admission_version"));
        assert!(!text.contains("migration_version"));
        assert!(!text.contains("write_batch_version"));
        assert!(!text.contains("txn_authority_version"));
        // A base record written by a reader that never knew the optional
        // capability fields still decodes and validates.
        assert!(decode(text.as_bytes()).is_ok());
        old = new;
    }
}

#[test]
fn level_five_requires_authenticated_readers_and_an_explicit_target() {
    let mut old = RecordV1::default();
    let mut index = 2;
    for _ in 2..=4 {
        for operation in [
            OperationV1::Start,
            OperationV1::Refresh,
            OperationV1::Finalize,
        ] {
            let cmd = command(&old, operation);
            assert!(
                !serde_json::to_string(&cmd)
                    .unwrap()
                    .contains("target_level")
            );
            old = transition(&old, &cmd, &roster(), index).unwrap();
            index += 1;
        }
    }
    assert!(!requires_txn_reader(&old));
    for operation in [
        OperationV1::Start,
        OperationV1::Refresh,
        OperationV1::Finalize,
    ] {
        let good = command(&old, operation);
        for member in 0..3 {
            // Includes learner 3, not just quorum voters.
            let mut missing = good.clone();
            missing.reports[member].txn_authority_version = None;
            assert!(transition(&old, &missing, &roster(), index).is_err());
        }
        let mut no_target = good.clone();
        no_target.target_level = None;
        assert!(transition(&old, &no_target, &roster(), index).is_err());
        let mut stale = good.clone();
        stale.reports[2].challenge = Uuid::new_v4();
        assert!(transition(&old, &stale, &roster(), index).is_err());
        old = transition(&old, &good, &roster(), index).unwrap();
        assert!(requires_txn_reader(&old));
        assert!(
            transition(
                &old,
                &command(&old, OperationV1::Rollback),
                &roster(),
                index + 1
            )
            .is_err()
        );
        index += 1;
    }
    assert_eq!(old.cluster_version, TXN_AUTHORITY_LEVEL);
    assert!(decode(&serde_json::to_vec(&old).unwrap()).is_ok());
}

#[test]
fn earlier_rollback_apply_keeps_the_historical_reader_result() {
    let mut old = RecordV1::default();
    let mut index = 1;
    for level in 2..=3 {
        for action in [
            OperationV1::Start,
            OperationV1::Refresh,
            OperationV1::Finalize,
        ] {
            index += 1;
            old = transition(&old, &command(&old, action), &roster(), index).unwrap();
        }
        assert_eq!(old.cluster_version, level);
        let rolling = transition(
            &old,
            &command(&old, OperationV1::Start),
            &roster(),
            index + 1,
        )
        .unwrap();
        let rollback = command(&rolling, OperationV1::Rollback);
        assert_eq!(rollback.target_level, None);
        // Existing readers reset this version-1 command to Idle. Preserve that
        // deterministic result; the current service never proposes it here.
        assert_eq!(
            transition(&rolling, &rollback, &roster(), index + 2).unwrap(),
            RecordV1 {
                revision: index + 2,
                ..Default::default()
            }
        );
    }
}

#[test]
fn placement_upgrade_requires_new_migration_reader_on_every_member() {
    let mut old = finalized_two();
    old.cluster_version = TRANSACTIONAL_DDL_LEVEL;
    let cmd = command(&old, OperationV1::Start);
    let next = old.revision + 1;
    for member in 0..cmd.reports.len() {
        let mut stale = cmd.clone();
        stale.reports[member].migration_version = Some(MIGRATION_VERSION);
        assert!(
            transition(&old, &stale, &roster(), next)
                .unwrap_err()
                .to_string()
                .contains("placement-cas-v7")
        );
    }
    let started = transition(&old, &cmd, &roster(), next).unwrap();
    assert_eq!(started.cluster_version, TRANSACTIONAL_DDL_LEVEL);
    assert_eq!(consensus_level(&started), PLACEMENT_LEVEL);
    let ready = transition(
        &started,
        &command(&started, OperationV1::Refresh),
        &roster(),
        next + 1,
    )
    .unwrap();
    let mut stale = command(&ready, OperationV1::Finalize);
    stale.reports[2].migration_version = Some(MIGRATION_VERSION);
    assert!(transition(&ready, &stale, &roster(), next + 2).is_err());
    let finalized = transition(
        &ready,
        &command(&ready, OperationV1::Finalize),
        &roster(),
        next + 2,
    )
    .unwrap();
    assert_eq!(finalized.cluster_version, PLACEMENT_LEVEL);
}
