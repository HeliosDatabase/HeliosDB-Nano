//! Server-side [`NodeOpsHost`] implementation for `heliosdb-nano start`.

use heliosdb_nano::replication::online_ops::NodeOpsHost;
use heliosdb_nano::runtime_config::RuntimeConfig;
use heliosdb_nano::EmbeddedDatabase;
use std::sync::Arc;
use tokio::sync::watch;

pub(crate) struct ServerNodeOps {
    pub(crate) serving_db: watch::Receiver<Arc<EmbeddedDatabase>>,
    pub(crate) placeholder: Option<Arc<EmbeddedDatabase>>,
    pub(crate) runtime_config: Option<Arc<RuntimeConfig>>,
}

#[async_trait::async_trait]
impl NodeOpsHost for ServerNodeOps {
    fn serves_instance(&self, instance_id: u64) -> bool {
        if self.serving_db.borrow().storage.instance_id() == instance_id {
            return true;
        }
        self.placeholder
            .as_ref()
            .is_some_and(|p| p.storage.instance_id() == instance_id)
    }

    fn runtime_config(&self) -> Option<Arc<RuntimeConfig>> {
        self.runtime_config.clone()
    }

    fn placeholder_for_release(&self) -> Option<Arc<EmbeddedDatabase>> {
        self.placeholder.clone()
    }
}
