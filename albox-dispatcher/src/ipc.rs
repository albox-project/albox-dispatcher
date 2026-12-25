//! Strict request parsing and dispatcher operation seams.
use crate::Catalog;
use albox_ipc::Message;
use serde_json::{json, Value};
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

/// Parse a request, rejecting every extra field so clients cannot override commands.
pub fn parse_request(message: &Message) -> Result<Request, Refusal> {
    let object = message.payload.as_object().ok_or(Refusal::BadRequest)?;
    match message.op.as_str() {
        "list" if object.is_empty() => Ok(Request::List),
        "snapshot" if object.is_empty() => Ok(Request::Snapshot),
        "reload" if object.is_empty() => Ok(Request::Reload),
        "subscribe" if object.len() == 2 => {
            let epoch = object
                .get("epoch")
                .and_then(Value::as_u64)
                .ok_or(Refusal::BadRequest)?;
            let seq = object
                .get("seq")
                .and_then(Value::as_u64)
                .ok_or(Refusal::BadRequest)?;
            Ok(Request::Subscribe(albox_ipc::Cursor { epoch, seq }))
        }
        "launch" | "stop" | "activate" => {
            if object.len() != 1 {
                return Err(Refusal::BadRequest);
            }
            let id = object
                .get("id")
                .and_then(Value::as_str)
                .ok_or(Refusal::BadRequest)?;
            let id = AppId::parse(id.as_bytes()).map_err(|_| Refusal::BadRequest)?;
            match message.op.as_str() {
                "launch" => Ok(Request::Launch(id)),
                "stop" => Ok(Request::Stop(id)),
                "activate" => Ok(Request::Activate(id)),
                _ => Err(Refusal::UnknownOp),
            }
        }
        "identify_pid" => {
            if object.len() != 1 {
                return Err(Refusal::BadRequest);
            }
            let pid = object
                .get("pid")
                .and_then(Value::as_i64)
                .ok_or(Refusal::BadRequest)?;
            if pid <= 0 || pid > i32::MAX as i64 {
                return Err(Refusal::BadRequest);
            }
            Ok(Request::IdentifyPid(pid as i32))
        }
        "list" | "snapshot" | "reload" | "subscribe" => Err(Refusal::BadRequest),
        _ => Err(Refusal::UnknownOp),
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
        Request::List => Ok(
            json!({"apps": catalog.list().map(|a| json!({"id":a.id,"name":a.name,"icon":a.icon})).collect::<Vec<_>>()}),
        ),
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
