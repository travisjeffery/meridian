pub mod dbus;
pub mod policy;
pub mod webpush;

pub use dbus::{DbusNotifier, DbusOutcome};
pub use policy::{
    DeliveryPlan, NotificationPolicyEngine, NotificationRequest, PendingEscalation, PresenceState,
    is_in_quiet_hours,
};
pub use webpush::{PushSubscriptionTarget, WebPushClient, WebPushError, WebPushPayload};

use meridian_types::{NotificationPolicyConfig, TimestampMs};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tracing::debug;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchReport {
    pub plan: DeliveryPlan,
    pub dbus_sent: bool,
    pub web_push_sent: usize,
    pub web_push_failed: usize,
    pub status: String,
}

/// Presence-aware notification router bridging inline UI, Linux D-Bus, and encrypted iPhone Web Push.
#[derive(Clone)]
pub struct NotificationRouter {
    policy: Arc<Mutex<NotificationPolicyEngine>>,
    presence: Arc<Mutex<PresenceState>>,
    webpush: WebPushClient,
    dbus: DbusNotifier,
}

impl NotificationRouter {
    pub fn open(data_dir: &Path, config: NotificationPolicyConfig) -> Result<Self, WebPushError> {
        let vapid_path = data_dir.join("vapid.key");
        let webpush = WebPushClient::load_or_generate(&vapid_path, config.vapid_subject.clone())?;
        Ok(Self {
            policy: Arc::new(Mutex::new(NotificationPolicyEngine::new(config))),
            presence: Arc::new(Mutex::new(PresenceState::default())),
            webpush,
            dbus: DbusNotifier::new(),
        })
    }

    pub fn vapid_public_key_b64url(&self) -> String {
        self.webpush.vapid_public_key_b64url()
    }

    pub fn policy_config(&self) -> NotificationPolicyConfig {
        self.policy.lock().expect("policy lock").config().clone()
    }

    pub fn update_policy_config(&self, cfg: NotificationPolicyConfig) {
        self.policy.lock().expect("policy lock").update_config(cfg);
    }

    pub fn record_desktop_presence(&self, now_ms: TimestampMs, visible: bool, recent_input: bool) {
        self.presence
            .lock()
            .expect("presence lock")
            .record_heartbeat(now_ms, visible, recent_input);
    }

    pub fn presence_snapshot(&self) -> PresenceState {
        self.presence.lock().expect("presence lock").clone()
    }

    pub fn snooze_source(&self, source_id: impl Into<String>, until_ms: TimestampMs) {
        self.policy
            .lock()
            .expect("policy lock")
            .snooze_source(source_id, until_ms);
    }

    pub fn mute_dedup_key(&self, dedup_key: impl Into<String>, until_ms: TimestampMs) {
        self.policy
            .lock()
            .expect("policy lock")
            .mute_dedup_key(dedup_key, until_ms);
    }

    pub fn acknowledge_escalation(&self, dedup_key: &str) -> bool {
        self.policy
            .lock()
            .expect("policy lock")
            .acknowledge_escalation(dedup_key)
    }

    /// Dispatches any unacknowledged desktop P1 notifications whose 90s escalation timer elapsed
    /// directly to iPhone Web Push endpoints.
    pub async fn flush_due_escalations(
        &self,
        subscriptions: &[PushSubscriptionTarget],
        now_ms: TimestampMs,
    ) -> usize {
        let due = self
            .policy
            .lock()
            .expect("policy lock")
            .take_due_escalations(now_ms);
        let mut sent = 0usize;
        for req in due {
            if subscriptions.is_empty() {
                continue;
            }
            let payload = WebPushPayload {
                title: format!("Escalated: {}", req.title),
                body: req.body,
                urgency: req.urgency.as_str().to_string(),
                route: req.route.unwrap_or_else(|| "/inbox".to_string()),
                tag: req.dedup_key,
            };
            for sub in subscriptions {
                if self
                    .webpush
                    .send_push(sub, &payload, req.urgency)
                    .await
                    .is_ok()
                {
                    sent += 1;
                }
            }
        }
        sent
    }

    /// Evaluates priority policy & quiet hours, then dispatches across D-Bus and Web Push.
    pub async fn dispatch(
        &self,
        req: &NotificationRequest,
        subscriptions: &[PushSubscriptionTarget],
        now_ms: TimestampMs,
    ) -> DispatchReport {
        let presence = self.presence.lock().expect("presence lock").clone();
        let plan = self
            .policy
            .lock()
            .expect("policy lock")
            .evaluate(req, &presence, now_ms);

        let mut dbus_sent = false;
        if plan.send_dbus {
            match self
                .dbus
                .notify(&req.dedup_key, &req.title, &req.body, plan.dbus_urgency)
                .await
            {
                DbusOutcome::Sent { .. } => dbus_sent = true,
                DbusOutcome::Unavailable { reason } => {
                    debug!(%reason, "D-Bus desktop notification skipped (no active session bus)");
                }
            }
        }

        let mut web_push_sent = 0usize;
        let mut web_push_failed = 0usize;
        if plan.send_web_push_now && !subscriptions.is_empty() {
            let payload = WebPushPayload {
                title: req.title.clone(),
                body: req.body.clone(),
                urgency: req.urgency.as_str().to_string(),
                route: req.route.clone().unwrap_or_else(|| "/inbox".to_string()),
                tag: req.dedup_key.clone(),
            };
            for sub in subscriptions {
                match self.webpush.send_push(sub, &payload, req.urgency).await {
                    Ok(()) => web_push_sent += 1,
                    Err(e) => {
                        debug!(sub_id = %sub.sub_id, error = %e, "web push delivery failed");
                        web_push_failed += 1;
                    }
                }
            }
        }

        let status = if plan.suppressed_snoozed {
            "suppressed_snoozed".to_string()
        } else if plan.deferred_quiet_hours {
            "deferred_quiet_hours".to_string()
        } else if plan.rate_limited_collapsed {
            "rate_limited_collapsed".to_string()
        } else if web_push_sent > 0 || dbus_sent {
            "delivered".to_string()
        } else if plan.send_inline {
            "inline_only".to_string()
        } else {
            "silent".to_string()
        };

        DispatchReport {
            plan,
            dbus_sent,
            web_push_sent,
            web_push_failed,
            status,
        }
    }
}
