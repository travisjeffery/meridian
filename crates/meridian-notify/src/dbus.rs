use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use zbus::zvariant::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbusOutcome {
    Sent { notification_id: u32 },
    Unavailable { reason: String },
}

/// Native Linux desktop notifications via `zbus` (`org.freedesktop.Notifications.Notify`,
/// docs/DESIGN.md §10.5). Coalesces repeated notifications by `dedup_key` via `replaces_id`.
#[derive(Clone, Default)]
pub struct DbusNotifier {
    replaces_by_key: Arc<Mutex<HashMap<String, u32>>>,
}

impl DbusNotifier {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn notify(
        &self,
        dedup_key: &str,
        summary: &str,
        body: &str,
        urgency: u8,
    ) -> DbusOutcome {
        let conn = match zbus::Connection::session().await {
            Ok(c) => c,
            Err(e) => {
                return DbusOutcome::Unavailable {
                    reason: format!("no session bus: {e}"),
                };
            }
        };

        let replaces_id = *self
            .replaces_by_key
            .lock()
            .expect("replaces lock poisoned")
            .get(dedup_key)
            .unwrap_or(&0);

        let mut hints: HashMap<&str, Value<'_>> = HashMap::new();
        hints.insert("urgency", Value::U8(urgency.min(2)));
        hints.insert("category", Value::Str("im.received".into()));

        let actions: Vec<&str> = vec!["default", "Open in Meridian"];
        let expire_timeout: i32 = if urgency >= 2 { 0 } else { 8_000 };

        let reply = conn
            .call_method(
                Some("org.freedesktop.Notifications"),
                "/org/freedesktop/Notifications",
                Some("org.freedesktop.Notifications"),
                "Notify",
                &(
                    "Meridian",
                    replaces_id,
                    "dialog-information",
                    summary,
                    body,
                    actions,
                    hints,
                    expire_timeout,
                ),
            )
            .await;

        match reply {
            Ok(msg) => match msg.body().deserialize::<u32>() {
                Ok(id) => {
                    self.replaces_by_key
                        .lock()
                        .expect("replaces lock poisoned")
                        .insert(dedup_key.to_string(), id);
                    DbusOutcome::Sent {
                        notification_id: id,
                    }
                }
                Err(e) => DbusOutcome::Unavailable {
                    reason: format!("invalid dbus reply: {e}"),
                },
            },
            Err(e) => DbusOutcome::Unavailable {
                reason: format!("dbus notify failed: {e}"),
            },
        }
    }
}
