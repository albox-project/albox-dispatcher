use albox_dispatcher_api::{
    parse_event, parse_request, ActivateReply, AppStateData, AppStateEvent, AppStateGapEvent,
    DispatcherEventPayload, IdentifyPidReply, LaunchReply, ListReply, ParseError, ReloadReply,
    SnapshotReply, StopReply, SubscribeReply, SERVICE_ID,
};
use albox_ipc::{Kind, Message};
use albox_ipc_codegen::schema::{parse_acl, parse_interface};
use serde_json::{json, Value};

const INTERFACE_TOML: &str = include_str!(
    "../../albox-dispatcher-api/files/albox-ipc/com.albox.system.dispatcher.interface.toml"
);
const ACL_TOML: &str = include_str!("../../files/albox-ipc/com.albox.system.dispatcher.acl.toml");

fn req(op: &str, payload: Value) -> Message {
    Message::new(Kind::Request, 1, op, payload)
}

#[test]
fn interface_and_acl_validate_against_schema() {
    assert_eq!(SERVICE_ID, albox_ipc::broker::DISPATCHER_ID);
    assert!(
        !INTERFACE_TOML.contains("callers"),
        "interface TOML must not contain callers"
    );

    let iface = parse_interface(INTERFACE_TOML, Some(SERVICE_ID)).expect("parse interface");
    let acl = parse_acl(ACL_TOML, Some(SERVICE_ID)).expect("parse acl");

    for op in acl.requests.keys() {
        assert!(
            iface.requests.contains_key(op),
            "acl request {op} missing from interface"
        );
    }
    for op in acl.events.keys() {
        assert!(
            iface.events.contains_key(op),
            "acl event {op} missing from interface"
        );
    }

    let expected_common = vec!["root".to_string(), "com.albox.app.*".to_string()];
    assert_eq!(acl.requests.get("reload"), Some(&vec!["root".to_string()]));
    assert_eq!(
        acl.requests.get("identify_pid"),
        Some(&vec!["com.albox.system.ipc-broker".to_string()])
    );
    for op in [
        "list",
        "snapshot",
        "subscribe",
        "launch",
        "stop",
        "activate",
    ] {
        assert_eq!(acl.requests.get(op), Some(&expected_common), "request {op}");
    }
    for ev in ["app_state", "app_state_gap"] {
        assert_eq!(
            acl.events.get(ev).map(|e| &e.to),
            Some(&expected_common),
            "event {ev}"
        );
    }
    for (op, callers) in &acl.requests {
        assert!(
            !callers
                .iter()
                .any(|c| c == "com.albox.system.*" || c == "com.albox.system.compositor"),
            "compositor must not be allowed on request {op}: {callers:?}"
        );
    }
    for (ev, spec) in &acl.events {
        assert!(
            !spec
                .to
                .iter()
                .any(|c| c == "com.albox.system.*" || c == "com.albox.system.compositor"),
            "compositor must not receive event {ev}: {:?}",
            spec.to
        );
    }
}

#[test]
fn parse_request_enforces_strict_payloads_and_unknown_op() {
    let cases = [
        ("list", json!({"extra": 1})),
        ("list", json!([])),
        ("list", json!(null)),
        ("list", json!(42)),
        ("snapshot", json!({"extra": 1})),
        ("snapshot", json!([])),
        ("snapshot", json!(null)),
        ("snapshot", json!("x")),
        ("subscribe", json!({"epoch": 1, "seq": 0, "extra": 1})),
        ("subscribe", json!([1, 0])),
        ("subscribe", json!(null)),
        ("subscribe", json!(true)),
        ("launch", json!({"id": "com.albox.app.a", "extra": 1})),
        ("launch", json!(["com.albox.app.a"])),
        ("launch", json!(null)),
        ("launch", json!("com.albox.app.a")),
        ("stop", json!({"id": "com.albox.app.a", "extra": 1})),
        ("stop", json!(["com.albox.app.a"])),
        ("stop", json!(null)),
        ("stop", json!(1)),
        ("activate", json!({"id": "com.albox.app.a", "extra": 1})),
        ("activate", json!(["com.albox.app.a"])),
        ("activate", json!(null)),
        ("activate", json!(false)),
        ("reload", json!({"extra": 1})),
        ("reload", json!([])),
        ("reload", json!(null)),
        ("reload", json!(0)),
        ("identify_pid", json!({"pid": 1, "extra": 1})),
        ("identify_pid", json!([1])),
        ("identify_pid", json!(null)),
        ("identify_pid", json!(1)),
    ];
    for (op, payload) in cases {
        let err = parse_request(&req(op, payload.clone())).unwrap_err();
        assert!(
            matches!(err, ParseError::BadRequest(_)),
            "{op} {payload} expected BadRequest, got {err:?}"
        );
    }

    assert!(matches!(
        parse_request(&req("no_such_op", json!({}))),
        Err(ParseError::UnknownOp)
    ));
    assert!(matches!(
        parse_request(&req("no_such_op", json!(null))),
        Err(ParseError::UnknownOp)
    ));
}

#[test]
fn parse_event_round_trips_and_rejects_spoofed_from() {
    let variants = [
        AppStateData::Started {
            id: "com.albox.app.a".into(),
            pid: 10,
        },
        AppStateData::Stopped {
            id: "com.albox.app.a".into(),
            pid: 10,
        },
        AppStateData::Exited {
            id: "com.albox.app.a".into(),
            pid: 10,
            status: 0,
        },
        AppStateData::AppsChanged,
    ];
    for data in variants {
        let ev = AppStateEvent {
            epoch: 3,
            seq: 7,
            data,
        };
        let mut msg = Message::new(
            Kind::Event,
            0,
            "app_state",
            serde_json::to_value(&ev).unwrap(),
        );
        msg.from = Some(SERVICE_ID.into());
        let parsed = parse_event(&msg).expect("valid app_state");
        assert!(matches!(parsed, Ok(DispatcherEventPayload::AppState(_))));

        let mut spoofed = msg.clone();
        spoofed.from = Some("com.albox.system.probe".into());
        assert!(parse_event(&spoofed).is_none());

        let mut missing_from = msg.clone();
        missing_from.from = None;
        assert!(parse_event(&missing_from).is_none());

        let mut wrong_kind = msg;
        wrong_kind.kind = Kind::Request;
        assert!(parse_event(&wrong_kind).is_none());
    }

    let gap = AppStateGapEvent { epoch: 3, seq: 9 };
    let mut gap_msg = Message::new(
        Kind::Event,
        0,
        "app_state_gap",
        serde_json::to_value(&gap).unwrap(),
    );
    gap_msg.from = Some(SERVICE_ID.into());
    assert!(matches!(
        parse_event(&gap_msg),
        Some(Ok(DispatcherEventPayload::AppStateGap(_)))
    ));
}

#[test]
fn replies_deserialize_into_generated_types() {
    let _: ListReply = serde_json::from_value(
        json!({"apps": [{"id": "com.albox.app.a", "name": "A", "icon": "a.png"}]}),
    )
    .unwrap();
    let _: SnapshotReply = serde_json::from_value(json!({
        "apps": [{"id": "com.albox.app.a", "name": "A", "icon": "a.png"}],
        "running": ["com.albox.app.a"],
        "cursor": {"epoch": 1, "seq": 2}
    }))
    .unwrap();
    let _: SubscribeReply =
        serde_json::from_value(json!({"cursor": {"epoch": 1, "seq": 2}})).unwrap();
    let _: LaunchReply = serde_json::from_value(json!({"id": "com.albox.app.a"})).unwrap();
    let _: StopReply = serde_json::from_value(json!({"id": "com.albox.app.a"})).unwrap();
    let _: ActivateReply = serde_json::from_value(json!({"id": "com.albox.app.a"})).unwrap();
    let _: ReloadReply = serde_json::from_value(json!({})).unwrap();
    let _: IdentifyPidReply =
        serde_json::from_value(json!({"app_id": "com.albox.app.a", "start_time": 99})).unwrap();
}
