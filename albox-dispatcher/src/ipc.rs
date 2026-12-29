//! Strict request parsing and dispatcher operation seams.
use crate::Catalog;
use albox_dispatcher_api::{DispatcherRequest, ListReply, ListReplyAppsItem, ParseError};
use albox_ipc::Message;
use serde_json::Value;
use spawn_core::AppId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    List,
    Snapshot,
    Subscribe(albox_ipc::Cursor),
    Launch(AppId),
    Stop(AppId),
    Activate(AppId),
    IdentifyPid(i32),
    /// Look for installed and removed apps again.
    Reload,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    UnknownOp,
    BadRequest,
    UnknownApp,
}

pub(crate) fn parse_app_id(raw: &str) -> Result<AppId, Refusal> {
    AppId::parse(raw.as_bytes()).map_err(|_| Refusal::BadRequest)
}

pub(crate) fn parse_pid(raw: i64) -> Result<i32, Refusal> {
    if raw <= 0 || raw > i32::MAX as i64 {
        Err(Refusal::BadRequest)
    } else {
        Ok(raw as i32)
    }
}

/// Parse a request, rejecting every extra field so clients cannot override commands.
pub fn parse_request(message: &Message) -> Result<Request, Refusal> {
    let parsed = albox_dispatcher_api::parse_request(message).map_err(|err| match err {
        ParseError::UnknownOp => Refusal::UnknownOp,
        ParseError::BadRequest(_) => Refusal::BadRequest,
    })?;
    match parsed {
        DispatcherRequest::List(_) => Ok(Request::List),
        DispatcherRequest::Snapshot(_) => Ok(Request::Snapshot),
        DispatcherRequest::Subscribe(p) => Ok(Request::Subscribe(albox_ipc::Cursor {
            epoch: p.epoch,
            seq: p.seq,
        })),
        DispatcherRequest::Launch(p) => parse_app_id(&p.id).map(Request::Launch),
        DispatcherRequest::Stop(p) => parse_app_id(&p.id).map(Request::Stop),
        DispatcherRequest::Activate(p) => parse_app_id(&p.id).map(Request::Activate),
        DispatcherRequest::Reload(_) => Ok(Request::Reload),
        DispatcherRequest::IdentifyPid(p) => parse_pid(p.pid).map(Request::IdentifyPid),
    }
}

/// Side effects supplied by the eventual compositor/spawn integration.
pub trait AppControl {
    fn launch(&mut self, id: &AppId) -> Result<Value, String>;
    fn stop(&mut self, id: &AppId) -> Result<Value, String>;
    fn activate(&mut self, id: &AppId) -> Result<Value, String>;
    fn identify_pid(&mut self, pid: i32) -> Result<Value, String>;
}

/// Apply one validated request. Listing always reflects the current catalog snapshot.
pub fn handle(
    request: Request,
    catalog: &Catalog,
    control: &mut impl AppControl,
) -> Result<Value, String> {
    match request {
        Request::Snapshot | Request::Subscribe(_) => Err("subscription requires broker".into()),
        Request::Reload => Err("reload requires broker".into()),
        Request::List => {
            let reply = ListReply {
                apps: catalog
                    .list()
                    .map(|a| ListReplyAppsItem {
                        id: a.id.clone(),
                        name: a.name.clone(),
                        icon: a.icon.clone(),
                    })
                    .collect(),
            };
            serde_json::to_value(reply).map_err(|e| e.to_string())
        }
        Request::Launch(id) => {
            known(catalog, &id)?;
            control.launch(&id)
        }
        Request::Stop(id) => {
            known(catalog, &id)?;
            control.stop(&id)
        }
        Request::Activate(id) => {
            known(catalog, &id)?;
            control.activate(&id)
        }
        Request::IdentifyPid(pid) => control.identify_pid(pid),
    }
}
fn known(catalog: &Catalog, id: &AppId) -> Result<(), String> {
    catalog
        .find(id.as_str())
        .map(|_| ())
        .ok_or_else(|| "unknown app".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use albox_ipc::Kind;
    use serde_json::json;
    fn msg(op: &str, value: Value) -> Message {
        Message::new(Kind::Request, 1, op, value)
    }
    #[test]
    fn operations_accept_only_id_payloads() {
        assert_eq!(
            parse_request(&msg("launch", json!({"id":"com.albox.app.demo"}))),
            Ok(Request::Launch(
                AppId::parse(b"com.albox.app.demo").unwrap()
            ))
        );
        for (op, payload) in [
            (
                "launch",
                json!({"id":"com.albox.app.demo","command":"/bin/sh"}),
            ),
            ("stop", json!({"id":"com.albox.app.demo","args":[]})),
            ("activate", json!({"id":"../demo"})),
            ("list", json!({"id":"com.albox.app.demo"})),
        ] {
            assert_eq!(parse_request(&msg(op, payload)), Err(Refusal::BadRequest));
        }
        assert_eq!(
            parse_request(&msg("snapshot", json!({}))),
            Ok(Request::Snapshot)
        );
        assert_eq!(
            parse_request(&msg("reload", json!({}))),
            Ok(Request::Reload)
        );
        assert_eq!(
            parse_request(&msg("subscribe", json!({"epoch":1,"seq":0}))),
            Ok(Request::Subscribe(albox_ipc::Cursor { epoch: 1, seq: 0 }))
        );
        for (op, payload) in [
            ("snapshot", json!({"key":"system.boot.launcher_app_id"})),
            ("reload", json!({"root":"/tmp"})),
            ("subscribe", json!({"epoch":1})),
            ("subscribe", json!({"epoch":-1,"seq":0})),
            ("subscribe", json!({"epoch":1,"seq":"0"})),
            ("subscribe", json!({"epoch":1,"seq":0,"extra":true})),
        ] {
            assert_eq!(parse_request(&msg(op, payload)), Err(Refusal::BadRequest));
        }
        assert_eq!(parse_request(&msg("list", json!({}))), Ok(Request::List));
        assert_eq!(
            parse_request(&msg("identify_pid", json!({"pid":123}))),
            Ok(Request::IdentifyPid(123))
        );
        for payload in [
            json!({"pid":0}),
            json!({"pid":-1}),
            json!({"pid":"123"}),
            json!({"pid":123,"extra":true}),
        ] {
            assert_eq!(
                parse_request(&msg("identify_pid", payload)),
                Err(Refusal::BadRequest)
            );
        }
    }
}
