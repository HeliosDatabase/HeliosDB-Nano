//! Multi-tenancy support
//!
//! Provides multi-tenant database isolation with Row-Level Security (RLS).
//!
//! # Features
//!
//! - **Tenant Registration**: Register tenants with optional resource limits
//! - **Isolation Modes**: SharedSchema (RLS), DatabasePerTenant, SchemaPerTenant
//! - **RLS Policies**: Define row-level security policies per table
//! - **Context Management**: Per-request tenant context tracking
//! - **Query Rewriting**: Automatic RLS condition injection into queries
//! - **Plan Management**: Tiered plans with automatic downgrade on deletion

pub mod expression;

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub use expression::{evaluate_rls_expression, RLSExpressionEvaluator};

// Thread-local for current tenant ID (used by SQL functions like current_tenant())
thread_local! {
    static CURRENT_TENANT_ID: RefCell<Option<Uuid>> = const { RefCell::new(None) };
    static CURRENT_USER_ID: RefCell<Option<String>> = const { RefCell::new(None) };
    static IN_TENANT_MIGRATION_APPLY: Cell<bool> = const { Cell::new(false) };
}

struct MigrationApplyGuard {
    prev: bool,
}

impl MigrationApplyGuard {
    fn enter() -> Self {
        let prev = IN_TENANT_MIGRATION_APPLY.with(|flag| flag.replace(true));
        Self { prev }
    }
}

impl Drop for MigrationApplyGuard {
    fn drop(&mut self) {
        IN_TENANT_MIGRATION_APPLY.with(|flag| flag.set(self.prev));
    }
}

struct CutoverFenceGuard<'a> {
    manager: &'a TenantManager,
    tenant_id: TenantId,
    tables: Vec<String>,
    shared_tables: Vec<String>,
}

impl<'a> CutoverFenceGuard<'a> {
    fn enter(manager: &'a TenantManager, tenant_id: TenantId, tables: Vec<String>) -> Self {
        Self::enter_with_shared(manager, tenant_id, tables, Vec::new())
    }

    fn enter_with_shared(
        manager: &'a TenantManager,
        tenant_id: TenantId,
        tables: Vec<String>,
        shared_tables: Vec<String>,
    ) -> Self {
        let mut tenants = manager.migration_fenced_tenants.write();
        tenants.insert(tenant_id);
        if !tables.is_empty() {
            let mut tbl_fence = manager.migration_fenced_tables.write();
            for tbl in &tables {
                tbl_fence.insert(tbl.clone(), tenant_id);
            }
        }
        if !shared_tables.is_empty() {
            let mut shared_fence = manager.migration_fenced_shared_tables.write();
            for tbl in &shared_tables {
                shared_fence.entry(tbl.clone()).or_default().insert(tenant_id);
            }
        }
        manager.has_migration_fences.store(true, Ordering::Release);
        drop(tenants);
        Self {
            manager,
            tenant_id,
            tables,
            shared_tables,
        }
    }
}

impl Drop for CutoverFenceGuard<'_> {
    fn drop(&mut self) {
        let mut tenants = self.manager.migration_fenced_tenants.write();
        tenants.remove(&self.tenant_id);
        let mut tbl_fence = self.manager.migration_fenced_tables.write();
        for tbl in &self.tables {
            tbl_fence.remove(tbl);
        }
        let mut shared_fence = self.manager.migration_fenced_shared_tables.write();
        for tbl in &self.shared_tables {
            if let Some(tids) = shared_fence.get_mut(tbl) {
                tids.remove(&self.tenant_id);
                if tids.is_empty() {
                    shared_fence.remove(tbl);
                }
            }
        }
        let any = !tenants.is_empty() || !tbl_fence.is_empty() || !shared_fence.is_empty();
        self.manager.has_migration_fences.store(any, Ordering::Release);
    }
}

/// The tenant id `current_tenant()` / `current_tenant_id()` answers — the
/// functions an RLS policy is normally written against (`tenant_id =
/// current_tenant_id()`).
///
/// sprinter d03de7fc3b22: the SESSION's binding first, the thread-local second.
/// The thread-local is written only by [`TenantManager::set_current_context`],
/// i.e. by the REPL's `\tenant use` and by embedded callers, so on its own it
/// answers `NULL` for every wire connection. That failed CLOSED (`tenant_id =
/// NULL` is NULL, and the row is filtered out) rather than open, but "a bound
/// connection sees none of its own rows" is not enforcement either — and it
/// would have made the session binding and the policy predicate disagree about
/// which tenant the connection is.
pub fn get_current_tenant_id() -> Option<Uuid> {
    if let Some(bound) = crate::session_tenant_id_tls() {
        return Some(bound);
    }
    CURRENT_TENANT_ID.with(|id| *id.borrow())
}

/// The user id `current_tenant_user()` answers. Same two layers, same order and
/// the same reason as [`get_current_tenant_id`] — a policy that mixes the two
/// (`tenant_id = current_tenant_id() AND owner = current_tenant_user()`) must
/// not resolve one from the connection and the other from a global.
pub fn get_current_user_id() -> Option<String> {
    if let Some(bound) = crate::session_tenant_binding_tls() {
        return Some(bound.user_id);
    }
    CURRENT_USER_ID.with(|id| id.borrow().clone())
}

/// Set current tenant ID in thread-local storage
fn set_current_tenant_id(tenant_id: Option<Uuid>) {
    CURRENT_TENANT_ID.with(|id| {
        *id.borrow_mut() = tenant_id;
    });
}

/// Set current user ID in thread-local storage
fn set_current_user_id(user_id: Option<String>) {
    CURRENT_USER_ID.with(|id| {
        *id.borrow_mut() = user_id;
    });
}

/// Tenant ID
pub type TenantId = Uuid;

/// Plan ID (unique identifier)
pub type PlanId = String;

// ============================================================================
// Plan Management
// ============================================================================

/// Multi-tenancy plan definition
#[derive(Debug, Clone)]
pub struct Plan {
    /// Unique plan identifier (e.g., "free", "starter", "pro")
    pub id: PlanId,
    /// Display name
    pub name: String,
    /// Description
    pub description: String,
    /// Tier ID for ordering (lower = lower tier, higher = higher tier)
    /// Used for automatic downgrade when a plan is deleted
    pub tier_id: u32,
    /// Resource limits for this plan
    pub limits: ResourceLimits,
    /// Whether the plan is enabled (can be assigned to new tenants)
    pub enabled: bool,
    /// Whether this is the default/fallback plan (cannot be deleted)
    pub is_default: bool,
    /// Feature flags for this plan
    pub features: PlanFeatures,
    /// Created at timestamp
    pub created_at: String,
    /// Updated at timestamp
    pub updated_at: String,
}

/// Feature flags for a plan
#[derive(Debug, Clone, Default)]
pub struct PlanFeatures {
    /// RLS policies allowed
    pub rls_enabled: bool,
    /// CDC event tracking
    pub cdc_enabled: bool,
    /// Tenant migrations
    pub migrations_enabled: bool,
    /// Custom quotas (override plan limits)
    pub custom_quotas_enabled: bool,
    /// All isolation modes (vs SharedSchema only)
    pub all_isolation_modes: bool,
}

impl Plan {
    /// Create a new plan
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        description: impl Into<String>,
        tier_id: u32,
        limits: ResourceLimits,
    ) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            id: id.into(),
            name: name.into(),
            description: description.into(),
            tier_id,
            limits,
            enabled: true,
            is_default: false,
            features: PlanFeatures::default(),
            created_at: now.clone(),
            updated_at: now,
        }
    }

    /// Create the unlimited/default plan
    pub fn unlimited() -> Self {
        Self {
            id: "unlimited".to_string(),
            name: "Unlimited".to_string(),
            description: "Default fallback plan with no restrictions".to_string(),
            tier_id: u32::MAX, // Highest tier
            limits: ResourceLimits {
                max_storage_bytes: u64::MAX,
                max_connections: usize::MAX,
                max_qps: usize::MAX,
            },
            enabled: true,
            is_default: true,
            features: PlanFeatures {
                rls_enabled: true,
                cdc_enabled: true,
                migrations_enabled: true,
                custom_quotas_enabled: true,
                all_isolation_modes: true,
            },
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
        }
    }

    /// Set features
    pub fn with_features(mut self, features: PlanFeatures) -> Self {
        self.features = features;
        self
    }

    /// Mark as default plan
    pub fn as_default(&mut self) -> &mut Self {
        self.is_default = true;
        self
    }
}

impl Plan {
    fn to_record(&self) -> crate::rls::record::PlanRecord {
        crate::rls::record::PlanRecord {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            tier_id: self.tier_id,
            max_storage_bytes: self.limits.max_storage_bytes,
            max_connections: self.limits.max_connections as u64,
            max_qps: self.limits.max_qps as u64,
            enabled: self.enabled,
            is_default: self.is_default,
            rls_enabled: self.features.rls_enabled,
            cdc_enabled: self.features.cdc_enabled,
            migrations_enabled: self.features.migrations_enabled,
            custom_quotas_enabled: self.features.custom_quotas_enabled,
            all_isolation_modes: self.features.all_isolation_modes,
            created_at: self.created_at.clone(),
            updated_at: self.updated_at.clone(),
        }
    }

    fn from_record(record: &crate::rls::record::PlanRecord) -> Self {
        Self {
            id: record.id.clone(),
            name: record.name.clone(),
            description: record.description.clone(),
            tier_id: record.tier_id,
            limits: ResourceLimits {
                max_storage_bytes: record.max_storage_bytes,
                max_connections: usize::try_from(record.max_connections).unwrap_or(usize::MAX),
                max_qps: usize::try_from(record.max_qps).unwrap_or(usize::MAX),
            },
            enabled: record.enabled,
            is_default: record.is_default,
            features: PlanFeatures {
                rls_enabled: record.rls_enabled,
                cdc_enabled: record.cdc_enabled,
                migrations_enabled: record.migrations_enabled,
                custom_quotas_enabled: record.custom_quotas_enabled,
                all_isolation_modes: record.all_isolation_modes,
            },
            created_at: record.created_at.clone(),
            updated_at: record.updated_at.clone(),
        }
    }
}

/// Plan manager for CRUD operations
pub struct PlanManager {
    /// All plans indexed by ID
    plans: Arc<parking_lot::RwLock<HashMap<PlanId, Plan>>>,
    /// The database the plans are stored with, once the manager is bound to
    /// one. Until a plan is changed nothing is stored and the built-in plans
    /// are the plans.
    storage: std::sync::OnceLock<Arc<crate::storage::StorageEngine>>,
}

impl PlanManager {
    /// Create a new plan manager with default plans
    pub fn new() -> Self {
        let mut plans = HashMap::new();

        // Add unlimited (default fallback) plan
        let unlimited = Plan::unlimited();
        plans.insert(unlimited.id.clone(), unlimited);

        // Add standard plans
        let free = Plan::new(
            "free",
            "Free",
            "Development and testing",
            100,
            ResourceLimits {
                max_storage_bytes: 100 * 1024 * 1024, // 100 MB
                max_connections: 5,
                max_qps: 10,
            },
        )
        .with_features(PlanFeatures {
            rls_enabled: true,
            cdc_enabled: false,
            migrations_enabled: false,
            custom_quotas_enabled: false,
            all_isolation_modes: false,
        });
        plans.insert(free.id.clone(), free);

        let starter = Plan::new(
            "starter",
            "Starter",
            "Small teams and startups",
            200,
            ResourceLimits {
                max_storage_bytes: 1024 * 1024 * 1024, // 1 GB
                max_connections: 20,
                max_qps: 100,
            },
        )
        .with_features(PlanFeatures {
            rls_enabled: true,
            cdc_enabled: true,
            migrations_enabled: false,
            custom_quotas_enabled: false,
            all_isolation_modes: false,
        });
        plans.insert(starter.id.clone(), starter);

        let pro = Plan::new(
            "pro",
            "Pro",
            "Growing businesses",
            300,
            ResourceLimits {
                max_storage_bytes: 10 * 1024 * 1024 * 1024, // 10 GB
                max_connections: 100,
                max_qps: 1000,
            },
        )
        .with_features(PlanFeatures {
            rls_enabled: true,
            cdc_enabled: true,
            migrations_enabled: true,
            custom_quotas_enabled: true,
            all_isolation_modes: false,
        });
        plans.insert(pro.id.clone(), pro);

        let enterprise = Plan::new(
            "enterprise",
            "Enterprise",
            "Large scale deployments",
            400,
            ResourceLimits {
                max_storage_bytes: 100 * 1024 * 1024 * 1024, // 100 GB
                max_connections: 1000,
                max_qps: 10000,
            },
        )
        .with_features(PlanFeatures {
            rls_enabled: true,
            cdc_enabled: true,
            migrations_enabled: true,
            custom_quotas_enabled: true,
            all_isolation_modes: true,
        });
        plans.insert(enterprise.id.clone(), enterprise);

        Self {
            plans: Arc::new(parking_lot::RwLock::new(plans)),
            storage: std::sync::OnceLock::new(),
        }
    }

    /// Bind the plans to a database: the stored plans (when any plan was ever
    /// changed) replace the built-in set, and every later change is written.
    fn attach_storage(&self, storage: Arc<crate::storage::StorageEngine>) {
        if self.storage.set(storage).is_ok() {
            self.reload();
        }
    }

    /// Read the stored plans again (a physical standby gets them as
    /// replicated records).
    fn reload(&self) {
        let Some(storage) = self.storage.get() else { return };
        match crate::rls::store::read_plans(storage) {
            Ok(records) if records.is_empty() => {}
            Ok(records) => {
                *self.plans.write() = records
                    .iter()
                    .map(Plan::from_record)
                    .map(|plan| (plan.id.clone(), plan))
                    .collect();
            }
            Err(e) => tracing::error!("stored tenant plans could not be read: {e}"),
        }
    }

    /// Write the plans as they now are. This signature family has no storage
    /// error to return: a failure is logged, and the change is in memory only.
    fn persist(&self, plans: &HashMap<PlanId, Plan>) {
        let Some(storage) = self.storage.get() else { return };
        let records: Vec<_> = plans.values().map(Plan::to_record).collect();
        if let Err(e) = crate::rls::store::write_plans(storage, &records) {
            tracing::error!("tenant plans were not stored: {e}");
        }
    }

    /// Get a plan by ID
    pub fn get_plan(&self, plan_id: &str) -> Option<Plan> {
        self.plans.read().get(plan_id).cloned()
    }

    /// List all plans (sorted by tier_id)
    pub fn list_plans(&self) -> Vec<Plan> {
        let mut plans: Vec<_> = self.plans.read().values().cloned().collect();
        plans.sort_by_key(|p| p.tier_id);
        plans
    }

    /// List only enabled plans (sorted by tier_id)
    pub fn list_enabled_plans(&self) -> Vec<Plan> {
        let mut plans: Vec<_> = self.plans.read().values().filter(|p| p.enabled).cloned().collect();
        plans.sort_by_key(|p| p.tier_id);
        plans
    }

    /// Create a new plan
    pub fn create_plan(&self, plan: Plan) -> Result<(), String> {
        let mut plans = self.plans.write();

        if plans.contains_key(&plan.id) {
            return Err(format!("Plan '{}' already exists", plan.id));
        }

        // Validate tier_id is unique
        if plans.values().any(|p| p.tier_id == plan.tier_id) {
            return Err(format!("Tier ID {} is already in use", plan.tier_id));
        }

        plans.insert(plan.id.clone(), plan);
        self.persist(&plans);
        Ok(())
    }

    /// Update an existing plan
    pub fn update_plan(&self, plan_id: &str, updates: PlanUpdate) -> Result<Plan, String> {
        let mut plans = self.plans.write();

        // Check plan exists
        if !plans.contains_key(plan_id) {
            return Err(format!("Plan '{}' not found", plan_id));
        }

        // Check if default plan (read-only check)
        let is_default = plans.get(plan_id).map(|p| p.is_default).unwrap_or(false);
        if is_default && (updates.tier_id.is_some() || updates.enabled == Some(false)) {
            return Err("Cannot modify tier_id or disable the default plan".to_string());
        }

        // Validate new tier_id is unique (before mutable borrow)
        if let Some(new_tier) = updates.tier_id {
            let tier_exists = plans.values().any(|p| p.tier_id == new_tier && p.id != plan_id);
            if tier_exists {
                return Err(format!("Tier ID {} is already in use", new_tier));
            }
        }

        // Now get mutable reference and apply updates
        // Safety: We checked plans.contains_key(plan_id) above and hold the write lock
        let Some(plan) = plans.get_mut(plan_id) else {
            return Err(format!("Plan '{}' not found", plan_id));
        };

        if let Some(new_tier) = updates.tier_id {
            plan.tier_id = new_tier;
        }
        if let Some(name) = updates.name {
            plan.name = name;
        }
        if let Some(description) = updates.description {
            plan.description = description;
        }
        if let Some(limits) = updates.limits {
            plan.limits = limits;
        }
        if let Some(enabled) = updates.enabled {
            plan.enabled = enabled;
        }
        if let Some(features) = updates.features {
            plan.features = features;
        }

        plan.updated_at = chrono::Utc::now().to_rfc3339();
        let updated = plan.clone();
        self.persist(&plans);

        Ok(updated)
    }

    /// Enable a plan
    pub fn enable_plan(&self, plan_id: &str) -> Result<(), String> {
        self.update_plan(
            plan_id,
            PlanUpdate {
                enabled: Some(true),
                ..Default::default()
            },
        )?;
        Ok(())
    }

    /// Disable a plan (existing tenants keep it, new tenants can't use it)
    pub fn disable_plan(&self, plan_id: &str) -> Result<(), String> {
        let plans = self.plans.read();
        let plan = plans
            .get(plan_id)
            .ok_or_else(|| format!("Plan '{}' not found", plan_id))?;

        if plan.is_default {
            return Err("Cannot disable the default plan".to_string());
        }
        drop(plans);

        self.update_plan(
            plan_id,
            PlanUpdate {
                enabled: Some(false),
                ..Default::default()
            },
        )?;
        Ok(())
    }

    /// Delete a plan and return the fallback plan ID for affected tenants
    /// Returns: (deleted_plan, fallback_plan_id)
    pub fn delete_plan(&self, plan_id: &str) -> Result<(Plan, PlanId), String> {
        let mut plans = self.plans.write();

        let plan = plans
            .get(plan_id)
            .ok_or_else(|| format!("Plan '{}' not found", plan_id))?;

        if plan.is_default {
            return Err("Cannot delete the default plan".to_string());
        }

        let deleted_tier = plan.tier_id;
        let deleted_plan = plan.clone();

        // Find the next lower tier plan, or default if none
        let fallback_plan_id = plans
            .values()
            .filter(|p| p.id != plan_id && p.enabled && p.tier_id < deleted_tier)
            .max_by_key(|p| p.tier_id)
            .map(|p| p.id.clone())
            .unwrap_or_else(|| {
                // No lower tier found, use default (unlimited)
                plans
                    .values()
                    .find(|p| p.is_default)
                    .map(|p| p.id.clone())
                    .unwrap_or_else(|| "unlimited".to_string())
            });

        plans.remove(plan_id);
        self.persist(&plans);

        Ok((deleted_plan, fallback_plan_id))
    }

    /// Get the default/fallback plan
    pub fn get_default_plan(&self) -> Plan {
        self.plans
            .read()
            .values()
            .find(|p| p.is_default)
            .cloned()
            .unwrap_or_else(Plan::unlimited)
    }

    /// Find next lower tier plan (for downgrade)
    pub fn get_downgrade_plan(&self, current_tier: u32) -> Option<Plan> {
        self.plans
            .read()
            .values()
            .filter(|p| p.enabled && p.tier_id < current_tier)
            .max_by_key(|p| p.tier_id)
            .cloned()
    }

    /// Check if a plan exists and is enabled
    pub fn is_plan_available(&self, plan_id: &str) -> bool {
        self.plans.read().get(plan_id).map(|p| p.enabled).unwrap_or(false)
    }
}

impl Default for PlanManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Updates to apply to a plan
#[derive(Debug, Clone, Default)]
pub struct PlanUpdate {
    pub name: Option<String>,
    pub description: Option<String>,
    pub tier_id: Option<u32>,
    pub limits: Option<ResourceLimits>,
    pub enabled: Option<bool>,
    pub features: Option<PlanFeatures>,
}

/// Tenant isolation mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationMode {
    /// Shared database + shared schema (RLS)
    SharedSchema,
    /// Database per tenant
    DatabasePerTenant,
    /// Schema per tenant
    SchemaPerTenant,
}

/// Tenant information
#[derive(Debug, Clone)]
pub struct Tenant {
    /// Tenant ID
    pub id: TenantId,
    /// Tenant name
    pub name: String,
    /// Plan ID (references Plan.id)
    pub plan_id: PlanId,
    /// Isolation mode
    pub isolation_mode: IsolationMode,
    /// Resource limits (copied from plan, can be overridden)
    pub limits: ResourceLimits,
    /// RLS enabled
    pub rls_enabled: bool,
    /// Created at (timestamp)
    pub created_at: String,
}

impl IsolationMode {
    fn stored_name(self) -> &'static str {
        match self {
            IsolationMode::SharedSchema => "shared_schema",
            IsolationMode::DatabasePerTenant => "database_per_tenant",
            IsolationMode::SchemaPerTenant => "schema_per_tenant",
        }
    }

    fn from_stored_name(name: &str) -> Option<Self> {
        match name {
            "shared_schema" => Some(IsolationMode::SharedSchema),
            "database_per_tenant" => Some(IsolationMode::DatabasePerTenant),
            "schema_per_tenant" => Some(IsolationMode::SchemaPerTenant),
            _ => None,
        }
    }
}

impl Tenant {
    fn to_record(&self) -> crate::rls::record::TenantRecord {
        crate::rls::record::TenantRecord {
            id: self.id.to_string(),
            name: self.name.clone(),
            plan_id: self.plan_id.clone(),
            isolation_mode: self.isolation_mode.stored_name().to_string(),
            max_storage_bytes: self.limits.max_storage_bytes,
            max_connections: self.limits.max_connections as u64,
            max_qps: self.limits.max_qps as u64,
            rls_enabled: self.rls_enabled,
            created_at: self.created_at.clone(),
        }
    }

    fn from_record(record: &crate::rls::record::TenantRecord) -> Option<Self> {
        Some(Self {
            id: Uuid::parse_str(&record.id).ok()?,
            name: record.name.clone(),
            plan_id: record.plan_id.clone(),
            isolation_mode: IsolationMode::from_stored_name(&record.isolation_mode)?,
            limits: ResourceLimits {
                max_storage_bytes: record.max_storage_bytes,
                max_connections: usize::try_from(record.max_connections).unwrap_or(usize::MAX),
                max_qps: usize::try_from(record.max_qps).unwrap_or(usize::MAX),
            },
            rls_enabled: record.rls_enabled,
            created_at: record.created_at.clone(),
        })
    }
}

/// Resource limits for a tenant
#[derive(Debug, Clone)]
pub struct ResourceLimits {
    /// Maximum storage (bytes)
    pub max_storage_bytes: u64,
    /// Maximum connections
    pub max_connections: usize,
    /// Maximum queries per second
    pub max_qps: usize,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_storage_bytes: 100 * 1024 * 1024 * 1024, // 100 GB
            max_connections: 50,
            max_qps: 1000,
        }
    }
}

/// Row-Level Security policy
#[derive(Debug, Clone)]
pub struct RLSPolicy {
    /// Policy name
    pub name: String,
    /// Table name
    pub table_name: String,
    /// Policy condition (WHERE clause)
    pub condition: String,
    /// Applies to: SELECT, INSERT, UPDATE, DELETE
    pub cmd: RLSCommand,
    /// Using expression (for tenant isolation)
    pub using_expr: String,
    /// With check expression (for INSERT/UPDATE)
    pub with_check_expr: Option<String>,
}

/// RLS command type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RLSCommand {
    Select,
    Insert,
    Update,
    Delete,
    All,
}

/// Tenant context (per-request)
#[derive(Debug, Clone)]
pub struct TenantContext {
    /// Current tenant ID
    pub tenant_id: TenantId,
    /// Current user ID
    pub user_id: String,
    /// User roles
    pub roles: Vec<String>,
    /// Isolation mode
    pub isolation_mode: IsolationMode,
}

/// Quota tracking for a tenant with HWM and average metrics
#[derive(Debug, Clone)]
pub struct QuotaTracking {
    /// Active connection count (current)
    pub active_connections: usize,
    /// Connection high-water mark (max since start)
    pub connections_hwm: usize,
    /// Total connection samples for average
    pub connections_total_samples: u64,
    /// Connection sample count
    pub connections_sample_count: u64,

    /// Current storage usage (bytes)
    pub storage_bytes_used: u64,

    /// Queries executed in current time window (current QPS tracking)
    pub queries_this_window: usize,
    /// QPS high-water mark (max observed QPS)
    pub qps_hwm: usize,
    /// Total queries since start (for average calculation)
    pub total_queries: u64,

    /// Timestamp of last quota window reset
    pub window_reset_at: String,
    /// Timestamp when tracking started
    pub started_at: String,
    /// Total seconds elapsed (for average calculation)
    pub total_seconds: u64,

    /// Monotonic start of the CURRENT QPS window (F3, sprinter c837352dabef).
    ///
    /// `window_reset_at` above is an RFC3339 string for display; it cannot be
    /// used to decide when the window rolls (wall-clock, re-parsed per query,
    /// and it moves backwards when the system clock does). This `Instant` is
    /// the authoritative window start, and it is what `check_quota` /
    /// `record_query` compare against the configured window length.
    pub window_started_at: Instant,
    /// Window time already folded into `total_seconds`, in milliseconds (F3).
    ///
    /// `avg_qps()` divides `total_queries` by `total_seconds`, which is a whole
    /// number of seconds. A sub-second window (used by tests, and legal in
    /// config) would otherwise round to zero on every roll and never advance
    /// the denominator at all, so the remainder is carried here and only whole
    /// newly-completed seconds are credited to `total_seconds`.
    pub measured_window_millis: u64,
}

impl QuotaTracking {
    /// Get average connections since start
    pub fn avg_connections(&self) -> f64 {
        if self.connections_sample_count == 0 {
            0.0
        } else {
            self.connections_total_samples as f64 / self.connections_sample_count as f64
        }
    }

    /// Get average QPS since start
    pub fn avg_qps(&self) -> f64 {
        if self.total_seconds == 0 {
            0.0
        } else {
            self.total_queries as f64 / self.total_seconds as f64
        }
    }

    /// Sample current state (call periodically for accurate averages)
    pub fn sample(&mut self) {
        // Sample connections
        self.connections_total_samples += self.active_connections as u64;
        self.connections_sample_count += 1;

        // Update HWM for connections
        if self.active_connections > self.connections_hwm {
            self.connections_hwm = self.active_connections;
        }

        // Update HWM for QPS
        if self.queries_this_window > self.qps_hwm {
            self.qps_hwm = self.queries_this_window;
        }

        self.total_seconds += 1;
    }

    /// Roll the fixed QPS window forward if `window_len` has elapsed since it
    /// started (F3, sprinter c837352dabef). Returns true if the window rolled.
    ///
    /// This is the whole rate limiter: evaluated lazily on the quota path, it
    /// needs no background task and therefore works identically on the server,
    /// the embedded library (which has no tokio runtime at all) and in tests.
    /// The previous design required an external driver to call
    /// `TenantManager::reset_qps_window` on a cadence — and NOTHING in the tree
    /// ever did, so `queries_this_window` only ever climbed and `max_qps`
    /// silently degraded into a lifetime quota.
    ///
    /// Fixed window, restarted at `now` rather than aligned to a multiple of
    /// `window_len` — the same shape as the sibling limiter in
    /// `multi_tenant::quotas::RateLimiter::check`.
    pub(crate) fn roll_qps_window_if_elapsed(&mut self, window_len: Duration, now: Instant) -> bool {
        if now.saturating_duration_since(self.window_started_at) < window_len {
            return false;
        }
        self.force_roll_qps_window(now);
        true
    }

    /// Close the current QPS window and open a fresh one at `now`, whatever
    /// the elapsed time (F3). This is the body an external driver gets through
    /// [`TenantManager::reset_qps_window`]; the lazy path above reaches it once
    /// the configured window length has elapsed. Sharing one body is what keeps
    /// the two drivers from disagreeing about when the window started.
    pub(crate) fn force_roll_qps_window(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.window_started_at);

        // The window that just closed contributes its peak to the HWM before
        // the counter is zeroed — the order `reset_qps_window` has always used.
        if self.queries_this_window > self.qps_hwm {
            self.qps_hwm = self.queries_this_window;
        }

        // `avg_qps()` = total_queries / total_seconds, so the denominator has to
        // advance with measured window time or the average is meaningless (it
        // reads 0.0 today, because nothing ever advanced it). Credit only whole
        // newly-completed seconds and carry the remainder, so a sub-second
        // window accumulates instead of truncating to nothing on every roll.
        let credited_before = self.measured_window_millis / 1000;
        self.measured_window_millis = self
            .measured_window_millis
            .saturating_add(elapsed.as_millis().min(u128::from(u64::MAX)) as u64);
        self.total_seconds += (self.measured_window_millis / 1000).saturating_sub(credited_before);

        self.queries_this_window = 0;
        self.window_started_at = now;
        self.window_reset_at = chrono::Utc::now().to_rfc3339();
    }
}

impl Default for QuotaTracking {
    fn default() -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            active_connections: 0,
            connections_hwm: 0,
            connections_total_samples: 0,
            connections_sample_count: 0,
            storage_bytes_used: 0,
            queries_this_window: 0,
            qps_hwm: 0,
            total_queries: 0,
            window_reset_at: now.clone(),
            started_at: now,
            total_seconds: 0,
            window_started_at: Instant::now(),
            measured_window_millis: 0,
        }
    }
}

/// Change event type (INSERT, UPDATE, DELETE)
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ChangeType {
    /// Row inserted
    Insert,
    /// Row updated
    Update,
    /// Row deleted
    Delete,
}

/// Single change event captured by CDC
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChangeEvent {
    /// Unique event ID
    pub event_id: u64,
    /// Change type (INSERT/UPDATE/DELETE)
    pub change_type: ChangeType,
    /// Table name
    pub table_name: String,
    /// Row key/ID
    pub row_key: String,
    /// Old values (for UPDATE/DELETE)
    pub old_values: Option<String>,
    /// New values (for INSERT/UPDATE)
    pub new_values: Option<String>,
    /// Tenant ID affected
    pub tenant_id: TenantId,
    /// Timestamp of change
    pub timestamp: String,
    /// Transaction ID
    pub transaction_id: Option<u64>,
}

/// Migration state for a tenant replication
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationState {
    /// Waiting to start
    Pending,
    /// Capturing initial snapshot
    Snapshotting,
    /// Replicating incremental changes
    Replicating,
    /// Verifying consistency
    Verifying,
    /// Migration complete
    Completed,
    /// Migration failed
    Failed(String),
    /// Migration paused
    Paused,
}

/// Replication target for tenant migration
#[derive(Debug, Clone)]
pub struct ReplicationTarget {
    /// Target tenant ID
    pub target_tenant_id: TenantId,
    /// Source tenant ID
    pub source_tenant_id: TenantId,
    /// Current migration state
    pub migration_state: MigrationState,
    /// Number of changes replicated
    pub changes_replicated: u64,
    /// Total changes to replicate
    pub total_changes: u64,
    /// Consistency check hash (source)
    pub source_checksum: Option<String>,
    /// Consistency check hash (target)
    pub target_checksum: Option<String>,
    /// Last LSN replicated
    pub last_lsn: Option<u64>,
    /// Started at
    pub started_at: String,
    /// Completed at (if finished)
    pub completed_at: Option<String>,
}

/// Retention policy for persistent tenant CDC logs (`N-W03`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CdcRetentionPolicy {
    /// Maximum events retained per tenant before oldest events are pruned.
    pub max_events_per_tenant: usize,
    /// Maximum estimated byte footprint retained per tenant.
    pub max_bytes_per_tenant: u64,
    /// Optional time-to-live in seconds; events older than `now - ttl_secs` are pruned.
    pub ttl_secs: Option<u64>,
}

impl Default for CdcRetentionPolicy {
    fn default() -> Self {
        Self {
            max_events_per_tenant: 10_000,
            max_bytes_per_tenant: 16 * 1024 * 1024,
            ttl_secs: None,
        }
    }
}

/// CDC log entry for change tracking
#[derive(Debug, Clone)]
pub struct CDCLog {
    /// Log entry ID (monotonically increasing)
    pub log_id: u64,
    /// Change events
    pub changes: Vec<ChangeEvent>,
    /// Total size in bytes
    pub size_bytes: u64,
}

impl Default for CDCLog {
    fn default() -> Self {
        Self {
            log_id: 0,
            changes: Vec::new(),
            size_bytes: 0,
        }
    }
}

/// Tenant manager
pub struct TenantManager {
    /// Registered tenants
    tenants: Arc<parking_lot::RwLock<HashMap<TenantId, Tenant>>>,
    /// Plan manager
    pub plan_manager: PlanManager,
    /// The policy store: every policy, per-table switch and stored tenant.
    /// The tenant model is one user of it; `CREATE POLICY` is another.
    rls: crate::rls::PolicyStore,
    /// The schema generation the tenant registry was last read at, on a
    /// physical standby (which gets tenants as replicated bytes, not calls).
    tenants_generation: AtomicU64,
    /// Current tenant context (thread-local or request-scoped)
    current_context: Arc<parking_lot::RwLock<Option<TenantContext>>>,
    /// Quota tracking per tenant
    quota_tracking: Arc<parking_lot::RwLock<HashMap<TenantId, QuotaTracking>>>,
    /// CDC logs per tenant
    cdc_logs: Arc<parking_lot::RwLock<HashMap<TenantId, CDCLog>>>,
    /// Retention policy for CDC logs (`N-W03`)
    cdc_retention: Arc<parking_lot::RwLock<CdcRetentionPolicy>>,
    /// Replication targets per source tenant
    replication_targets: Arc<parking_lot::RwLock<HashMap<TenantId, Vec<ReplicationTarget>>>>,
    /// Resume cursors `(source_table, last_row_id)` for paused live migrations (`N-L06`)
    migration_resume_cursors: Arc<parking_lot::RwLock<HashMap<(TenantId, TenantId), (String, u64)>>>,
    /// Persisted CDC high-water `event_id` per active/paused live migration (`N-L06`)
    migration_cdc_high_water: Arc<parking_lot::RwLock<HashMap<(TenantId, TenantId), u64>>>,
    /// Persisted per-table snapshot `max(row_id)` ceiling per live migration (`N-L06`)
    migration_snapshot_max_row_ids: Arc<parking_lot::RwLock<HashMap<(TenantId, TenantId), HashMap<String, u64>>>>,
    /// Whether Phase 1 snapshot copy completed before a pause (`N-L06`)
    migration_snapshot_complete: Arc<parking_lot::RwLock<HashMap<(TenantId, TenantId), bool>>>,
    /// Source tenants currently write-fenced during cutover (`N-L06`)
    migration_fenced_tenants: Arc<parking_lot::RwLock<HashSet<TenantId>>>,
    /// `SchemaPerTenant` source tables currently write-fenced during cutover (`N-L06`)
    migration_fenced_tables: Arc<parking_lot::RwLock<HashMap<String, TenantId>>>,
    /// `SharedSchema` source tables currently write-fenced against uncontextualized
    /// writes during cutover (`N-L06`). Maps `table_name -> active cutover source TenantIds`.
    migration_fenced_shared_tables: Arc<parking_lot::RwLock<HashMap<String, HashSet<TenantId>>>>,
    /// `SchemaPerTenant` schema prefix (`"{name}."`) -> `TenantId` for active/paused migrations (`N-L06`)
    active_migrating_schema_tenants: Arc<parking_lot::RwLock<HashMap<String, TenantId>>>,
    /// `SharedSchema` / `DatabasePerTenant` source `TenantId`s with active/paused migrations (`N-L06`).
    active_migrating_shared_tenants: Arc<parking_lot::RwLock<HashSet<TenantId>>>,
    /// Lock-free mirror of `!migration_fenced_tenants.is_empty() || !migration_fenced_tables.is_empty() || !migration_fenced_shared_tables.is_empty()`.
    has_migration_fences: AtomicBool,
    /// Lock-free mirror of `!active_migrating_schema_tenants.is_empty()`.
    has_active_migrating_schema: AtomicBool,
    /// Lock-free mirror of `!active_migrating_shared_tenants.is_empty()`.
    has_active_migrating_shared: AtomicBool,
    /// Lock-free mirror of `current_context.is_some()`.
    has_global_context: AtomicBool,
    /// Cached `table_name -> tenant_id column index` for shared tables while
    /// `has_active_migrating_shared` is true, synced to `storage.schema_generation()`.
    active_migrating_shared_tables: Arc<parking_lot::RwLock<HashMap<String, usize>>>,
    active_migrating_shared_tables_gen: AtomicU64,
    /// Global event ID counter
    event_id_counter: AtomicU64,
    /// Length of one QPS window, in milliseconds (F3, sprinter c837352dabef).
    ///
    /// `max_qps` is a budget PER WINDOW; this is the window. Configured by
    /// `[resource_quotas].tenant_qps_window_ms` (default 1000 ms) and readable
    /// per-manager so tests can use a short window without sleeping.
    qps_window_ms: AtomicU64,
}

/// Default QPS window: one second — the cadence `start_qps_reset_task` used.
const DEFAULT_QPS_WINDOW_MS: u64 = 1000;

impl TenantManager {
    /// Create a new tenant manager (1-second QPS window)
    pub fn new() -> Self {
        Self::with_qps_window(Duration::from_millis(DEFAULT_QPS_WINDOW_MS))
    }

    /// Create a tenant manager with an explicit QPS window length (F3).
    ///
    /// The window is what turns `max_qps` into a RATE. A test (or an embedder
    /// with a different SLA shape) can pick a short window and observe the
    /// refill without waiting a real second.
    pub fn with_qps_window(qps_window: Duration) -> Self {
        Self {
            tenants: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            plan_manager: PlanManager::new(),
            rls: crate::rls::PolicyStore::new(),
            tenants_generation: AtomicU64::new(u64::MAX),
            current_context: Arc::new(parking_lot::RwLock::new(None)),
            quota_tracking: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            cdc_logs: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            cdc_retention: Arc::new(parking_lot::RwLock::new(CdcRetentionPolicy::default())),
            replication_targets: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            migration_resume_cursors: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            migration_cdc_high_water: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            migration_snapshot_max_row_ids: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            migration_snapshot_complete: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            migration_fenced_tenants: Arc::new(parking_lot::RwLock::new(HashSet::new())),
            migration_fenced_tables: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            migration_fenced_shared_tables: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            active_migrating_schema_tenants: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            active_migrating_shared_tenants: Arc::new(parking_lot::RwLock::new(HashSet::new())),
            has_migration_fences: AtomicBool::new(false),
            has_active_migrating_schema: AtomicBool::new(false),
            has_active_migrating_shared: AtomicBool::new(false),
            has_global_context: AtomicBool::new(false),
            active_migrating_shared_tables: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            active_migrating_shared_tables_gen: AtomicU64::new(u64::MAX),
            event_id_counter: AtomicU64::new(1),
            // A zero-length window would refill the budget on every query and
            // make `max_qps` unenforceable — clamp it the way config validation
            // does, so a programmatic caller cannot open that hole either.
            qps_window_ms: AtomicU64::new((qps_window.as_millis() as u64).max(1)),
        }
    }

    /// Build a `TenantManager` from the `[resource_quotas]` config section.
    ///
    /// Mirrors `LockManager::from_lock_config`: the config value reaches the
    /// component that enforces it, instead of being validated and orphaned.
    pub fn from_quota_config(cfg: &crate::config::ResourceQuotaConfig) -> Self {
        Self::with_qps_window(Duration::from_millis(cfg.tenant_qps_window_ms))
    }

    /// The configured QPS window length.
    pub fn qps_window(&self) -> Duration {
        Duration::from_millis(self.qps_window_ms.load(Ordering::Relaxed))
    }

    /// Change the QPS window length at runtime (F3).
    ///
    /// Takes effect at the next quota check; the in-flight window keeps its
    /// existing start instant, so a shortened window may roll immediately.
    pub fn set_qps_window(&self, qps_window: Duration) {
        self.qps_window_ms
            .store((qps_window.as_millis() as u64).max(1), Ordering::Relaxed);
    }

    /// Register a new tenant on the DEFAULT plan.
    ///
    /// sprinter d03de7fc3b22: this used to hard-code `"free"`, whose limits are
    /// `max_qps: 10` and `max_connections: 5`. That contradicted the rest of
    /// this type — `PlanManager` models a default plan explicitly (`is_default`
    /// / [`PlanManager::get_default_plan`]) and
    /// [`Self::register_tenant_with_plan`] already resolves an unknown or
    /// disabled plan id to it — so the overload that takes NO plan argument was
    /// the only place where "no plan specified" silently meant a specific
    /// commercial tier rather than the default.
    ///
    /// It was invisible while nothing enforced either number (`record_query` had
    /// one caller on one funnel; `add_connection` had none at all). This item
    /// makes both bite, and a caller who never chose a plan must not discover
    /// that they were put on a ten-queries-per-second budget. Picking a tier is
    /// an explicit act: [`Self::register_tenant_with_plan`], `\tenant create
    /// … PLAN free` in the REPL, or `update_resource_limits`.
    pub fn register_tenant(&self, name: String, isolation_mode: IsolationMode) -> Tenant {
        let default_plan = self.plan_manager.get_default_plan();
        self.register_tenant_with_plan(name, isolation_mode, &default_plan.id)
    }

    /// Register a new tenant with a specific plan
    pub fn register_tenant_with_plan(&self, name: String, isolation_mode: IsolationMode, plan_id: &str) -> Tenant {
        // Get plan limits or use default
        let (plan_id, limits) = if let Some(plan) = self.plan_manager.get_plan(plan_id) {
            if plan.enabled {
                (plan.id, plan.limits)
            } else {
                // Plan is disabled, use default
                let default = self.plan_manager.get_default_plan();
                (default.id, default.limits)
            }
        } else {
            // Plan not found, use default
            let default = self.plan_manager.get_default_plan();
            (default.id, default.limits)
        };

        let tenant = Tenant {
            id: Uuid::new_v4(),
            name,
            plan_id,
            isolation_mode,
            limits,
            rls_enabled: isolation_mode == IsolationMode::SharedSchema,
            created_at: chrono::Utc::now().to_rfc3339(),
        };

        self.tenants.write().insert(tenant.id, tenant.clone());
        // Initialize quota tracking for the new tenant
        self.quota_tracking.write().insert(tenant.id, QuotaTracking::default());
        self.store_tenant(&tenant);
        tenant
    }

    /// Change a tenant's plan
    pub fn change_tenant_plan(&self, tenant_id: TenantId, new_plan_id: &str) -> Result<Tenant, String> {
        let plan = self
            .plan_manager
            .get_plan(new_plan_id)
            .ok_or_else(|| format!("Plan '{}' not found", new_plan_id))?;

        if !plan.enabled {
            return Err(format!("Plan '{}' is disabled", new_plan_id));
        }

        let mut tenants = self.tenants.write();
        let tenant = tenants
            .get_mut(&tenant_id)
            .ok_or_else(|| format!("Tenant {} not found", tenant_id))?;

        tenant.plan_id = plan.id;
        tenant.limits = plan.limits;
        let changed = tenant.clone();
        drop(tenants);
        self.store_tenant(&changed);

        Ok(changed)
    }

    /// Get tenants by plan ID
    pub fn get_tenants_by_plan(&self, plan_id: &str) -> Vec<Tenant> {
        self.tenants
            .read()
            .values()
            .filter(|t| t.plan_id == plan_id)
            .cloned()
            .collect()
    }

    /// Downgrade all tenants from a plan to another
    pub fn downgrade_tenants(&self, from_plan_id: &str, to_plan_id: &str) -> Result<Vec<TenantId>, String> {
        let new_plan = self
            .plan_manager
            .get_plan(to_plan_id)
            .ok_or_else(|| format!("Target plan '{}' not found", to_plan_id))?;

        let mut downgraded = Vec::new();
        let mut changed = Vec::new();
        let mut tenants = self.tenants.write();

        for tenant in tenants.values_mut() {
            if tenant.plan_id == from_plan_id {
                tenant.plan_id = new_plan.id.clone();
                tenant.limits = new_plan.limits.clone();
                downgraded.push(tenant.id);
                changed.push(tenant.clone());
            }
        }
        drop(tenants);
        for tenant in &changed {
            self.store_tenant(tenant);
        }

        Ok(downgraded)
    }

    /// Delete a plan and downgrade all affected tenants
    pub fn delete_plan_and_downgrade(&self, plan_id: &str) -> Result<(Plan, PlanId, Vec<TenantId>), String> {
        // First, delete the plan and get the fallback
        let (deleted_plan, fallback_id) = self.plan_manager.delete_plan(plan_id)?;

        // Then downgrade all affected tenants
        let downgraded = self.downgrade_tenants(plan_id, &fallback_id)?;

        Ok((deleted_plan, fallback_id, downgraded))
    }

    /// Is ANY tenant registered? — sprinter d03de7fc3b22's hot-path gate.
    ///
    /// The QPS meter runs on every statement of every execution family, and on
    /// the `_for_session` families resolving the tenant means a session lookup
    /// (`SessionId` -> `Session` -> its `SessionScopedState`) that the statement
    /// guard is about to perform again one line later. On a deployment with no
    /// tenants at all — which is most of them, and every single-tenant embedded
    /// user — there is nothing to charge and that lookup is pure cost. One
    /// uncontended `RwLock` read answers it, and derives the answer from the map
    /// itself rather than a counter that could drift out of step with it.
    ///
    /// A context referencing no registered tenant is not chargeable either
    /// (`record_query` fails "Tenant not found"), so `false` here is a complete
    /// answer, not an approximation.
    #[inline]
    pub fn has_any_tenant(&self) -> bool {
        self.sync_tenants();
        !self.tenants.read().is_empty()
    }

    /// Get a tenant by ID
    pub fn get_tenant(&self, tenant_id: TenantId) -> Option<Tenant> {
        self.sync_tenants();
        self.tenants.read().get(&tenant_id).cloned()
    }

    /// List all tenants (sorted by name for deterministic ordering)
    pub fn list_tenants(&self) -> Vec<Tenant> {
        self.sync_tenants();
        let mut tenants: Vec<Tenant> = self.tenants.read().values().cloned().collect();
        tenants.sort_by(|a, b| a.name.cmp(&b.name));
        tenants
    }

    /// Set current tenant context
    /// Also sets thread-local context for use by SQL functions like current_tenant()
    pub fn set_current_context(&self, context: TenantContext) {
        // Set thread-local for SQL functions
        set_current_tenant_id(Some(context.tenant_id));
        set_current_user_id(Some(context.user_id.clone()));
        // Set on TenantManager (for RLS checks in query planning)
        *self.current_context.write() = Some(context);
        self.has_global_context.store(true, Ordering::Release);
    }

    /// Get current tenant context
    pub fn get_current_context(&self) -> Option<TenantContext> {
        if !self.has_global_context.load(Ordering::Acquire) {
            return None;
        }
        self.current_context.read().clone()
    }

    /// Is a tenant context active?
    ///
    /// Definitionally identical to `get_current_context().is_some()`, but
    /// without the `TenantContext` clone that predicate pays (a `String`
    /// `user_id` plus a `Vec<String>` `roles`) only to drop it again.
    ///
    /// This is the spelling the RLS read-path gates use (ROADMAP_V5 §1.1
    /// Residual): they run on the result-cache probe and plan-execution
    /// choke points — several times per statement — and need only the
    /// yes/no answer, never the context itself.
    pub fn has_current_context(&self) -> bool {
        if !self.has_global_context.load(Ordering::Acquire) {
            return false;
        }
        self.current_context.read().is_some()
    }

    /// The active tenant's id, or `None` when no tenant context is set.
    ///
    /// sprinter d03de7fc3b22: the spelling the QPS meter uses. It runs on EVERY
    /// statement of EVERY execution family, so it must not pay the
    /// `TenantContext` clone [`Self::get_current_context`] does (a `String`
    /// `user_id` plus a `Vec<String>` of roles, allocated and dropped again) just
    /// to read one `Copy` id — that was affordable when metering existed on one
    /// funnel and is not when it exists on all of them.
    pub fn active_tenant_id(&self) -> Option<TenantId> {
        if !self.has_global_context.load(Ordering::Acquire) {
            return None;
        }
        self.current_context.read().as_ref().map(|c| c.tenant_id)
    }

    /// sprinter d03de7fc3b22 (the KEYSTONE): the tenant context in force for the
    /// statement running on this thread — the `TenantManager`-side spelling of
    /// [`crate::EmbeddedDatabase::effective_tenant_context`], for the RLS
    /// deciders that live on this type and hold no `EmbeddedDatabase` handle.
    ///
    /// The SESSION's binding first, [`Self::get_current_context`] second. The
    /// fallback is load-bearing, not a convenience: the embedded API and the
    /// REPL have no session, so the process-global slot is the only place they
    /// can express a tenant at all, and `\tenant use` must keep working exactly
    /// as it does.
    pub fn effective_context(&self) -> Option<TenantContext> {
        crate::session_tenant_binding_tls().or_else(|| self.get_current_context())
    }

    /// Effective tenant ID in force for the calling thread without cloning `TenantContext`.
    pub(crate) fn effective_tenant_id(&self) -> Option<TenantId> {
        crate::session_tenant_id_tls().or_else(|| self.active_tenant_id())
    }

    /// Clear current tenant context
    pub fn clear_current_context(&self) {
        set_current_tenant_id(None);
        set_current_user_id(None);
        *self.current_context.write() = None;
        self.has_global_context.store(false, Ordering::Release);
    }

    /// Create RLS policy for table.
    ///
    /// The policy is a stored policy, the same kind `CREATE POLICY` makes:
    /// permissive, for every role. It is kept with the database and is there
    /// after a restart. A policy of the same name on the table is replaced.
    ///
    /// It applies to sessions bound to a tenant with row security on. For it
    /// to apply to every role that is not exempt, switch the table on with
    /// `ALTER TABLE … ENABLE ROW LEVEL SECURITY`.
    pub fn create_rls_policy(
        &self,
        table_name: String,
        policy_name: String,
        // Never read by enforcement: the USING text is the policy.
        _condition: String,
        cmd: RLSCommand,
        using_expr: String,
        with_check_expr: Option<String>,
    ) {
        let policy = crate::rls::PolicyRecord {
            name: policy_name,
            table: table_name.clone(),
            permissive: true,
            command: match cmd {
                RLSCommand::Select => crate::rls::PolicyCommand::Select,
                RLSCommand::Insert => crate::rls::PolicyCommand::Insert,
                RLSCommand::Update => crate::rls::PolicyCommand::Update,
                RLSCommand::Delete => crate::rls::PolicyCommand::Delete,
                RLSCommand::All => crate::rls::PolicyCommand::All,
            },
            roles: Vec::new(),
            using: Some(using_expr),
            with_check: with_check_expr,
            oid: 0,
        };
        if let Err(e) = self.rls.put_policy(&table_name, policy) {
            // This signature has no error to return. The policy is not in the
            // store, so it does not apply; say so loudly.
            tracing::error!("row-level security policy on '{table_name}' was not stored: {e}");
        }
    }

    /// Delete an RLS policy. `Ok(false)` when the table has no such policy.
    pub fn delete_rls_policy(&self, table_name: &str, policy_name: &str) -> Result<bool, String> {
        self.rls
            .delete_policy(table_name, policy_name)
            .map_err(|e| e.to_string())
    }

    /// Get RLS policies for table
    pub fn get_rls_policies(&self, table_name: &str) -> Vec<RLSPolicy> {
        let Ok(Some(entry)) = self.rls.table(table_name) else {
            return Vec::new();
        };
        entry
            .policies
            .iter()
            .map(|policy| {
                let using = policy.using.clone().unwrap_or_default();
                RLSPolicy {
                    name: policy.name.clone(),
                    table_name: table_name.to_string(),
                    condition: using.clone(),
                    cmd: match policy.command {
                        crate::rls::PolicyCommand::Select => RLSCommand::Select,
                        crate::rls::PolicyCommand::Insert => RLSCommand::Insert,
                        crate::rls::PolicyCommand::Update => RLSCommand::Update,
                        crate::rls::PolicyCommand::Delete => RLSCommand::Delete,
                        crate::rls::PolicyCommand::All => RLSCommand::All,
                    },
                    using_expr: using,
                    with_check_expr: policy.with_check.clone(),
                }
            })
            .collect()
    }

    /// The policy store this manager reads and writes.
    pub fn policy_store(&self) -> &crate::rls::PolicyStore {
        &self.rls
    }

    /// Bind the manager to a database: policies and tenants are read from it
    /// and every later change is written to it. Called once, when the
    /// database handle is built.
    pub fn attach_storage(&self, storage: Arc<crate::storage::StorageEngine>) {
        self.plan_manager.attach_storage(Arc::clone(&storage));
        if let Err(e) = self.rls.attach(storage) {
            // The store now refuses every lookup, so statements on tables that
            // may have policies fail instead of running unfiltered.
            tracing::error!("row-level security records could not be loaded: {e}");
        }
        match self.rls.load_tenants() {
            Ok(records) => {
                let mut tenants = self.tenants.write();
                let mut tracking = self.quota_tracking.write();
                for record in records {
                    let Some(tenant) = Tenant::from_record(&record) else {
                        tracing::error!("stored tenant '{}' has an unreadable id or isolation mode", record.id);
                        continue;
                    };
                    tracking.entry(tenant.id).or_default();
                    tenants.entry(tenant.id).or_insert(tenant);
                }
            }
            Err(e) => tracing::error!("stored tenants could not be loaded: {e}"),
        }
        self.reload_cdc_logs_from_storage();
        self.reload_migrations_from_storage();
    }

    /// On a physical standby the registry arrives as replicated records:
    /// read them again whenever the catalog moved. Elsewhere the registry in
    /// memory is the one that is written through, and nothing is read.
    fn sync_tenants(&self) {
        let Some(storage) = self.rls.storage() else { return };
        if !storage.is_physical_standby() {
            return;
        }
        let generation = storage.schema_generation();
        if self.tenants_generation.swap(generation, Ordering::AcqRel) == generation {
            return;
        }
        self.plan_manager.reload();
        match self.rls.load_tenants() {
            Ok(records) => {
                let loaded: HashMap<TenantId, Tenant> = records
                    .iter()
                    .filter_map(Tenant::from_record)
                    .map(|tenant| (tenant.id, tenant))
                    .collect();
                let mut tracking = self.quota_tracking.write();
                for id in loaded.keys() {
                    tracking.entry(*id).or_default();
                }
                *self.tenants.write() = loaded;
            }
            Err(e) => tracing::error!("stored tenants could not be read: {e}"),
        }
    }

    fn store_tenant(&self, tenant: &Tenant) {
        if let Err(e) = self.rls.put_tenant(&tenant.to_record()) {
            tracing::error!("tenant '{}' was not stored: {e}", tenant.name);
        }
    }

    /// Who the statement running on this thread is, for row-level security:
    /// the user of the request's token, else the session's login role; whether
    /// that role is exempt; and the tenant in force.
    pub fn rls_identity(&self) -> crate::rls::RlsIdentity {
        let (role, exempt) = match crate::privileges::request::row_user() {
            // A request with a user's token: that user's role, whatever account
            // the request came in with, and never exempt.
            Some(user) => (self.rls.token_role(&user).subject(), false),
            None => {
                let role = self.rls.effective_role();
                let exempt = match role.as_deref() {
                    None => true,
                    Some(role) => self.rls.role_is_exempt(role),
                };
                (role, exempt)
            }
        };
        let tenant = self.effective_context();
        let tenant_rls = tenant
            .as_ref()
            .and_then(|context| self.get_tenant(context.tenant_id))
            .is_some_and(|tenant| tenant.rls_enabled);
        crate::rls::RlsIdentity {
            role,
            exempt,
            tenant,
            tenant_rls,
        }
    }

    /// Returns `true` when any RLS policy or owner-rights view is active in this database.
    #[inline]
    pub fn has_rls(&self) -> bool {
        self.rls.active()
    }

    /// Is the session on this thread a role that policies can apply to, in a
    /// database that has row-level security, or can any statement hold a view
    /// that is read with its owner's rights? `false` in two atomic loads when
    /// the database has neither.
    pub fn rls_subject_session(&self) -> bool {
        if !self.rls.active() {
            return false;
        }
        // A view read with its owner's rights is filtered for its owner,
        // whoever reads it: every session takes the filtering path.
        if self.rls.has_owner_rights_views() {
            return true;
        }
        if crate::privileges::request::row_user().is_some() {
            return true;
        }
        match self.rls.effective_role() {
            None => false,
            Some(role) => !self.rls.role_is_exempt(&role),
        }
    }

    /// What `current_user` is in a policy when the statement runs for the user
    /// of a token: the role the token names, NULL when it may not name it.
    /// `None` without such a user: `current_user` is what it is elsewhere.
    pub(crate) fn policy_current_user(&self) -> Option<crate::Value> {
        let user = crate::privileges::request::row_user()?;
        Some(match self.rls.token_role(&user) {
            crate::rls::store::TokenRole::Exists(name) | crate::rls::store::TokenRole::Unknown(name) => {
                crate::Value::String(name.to_string())
            }
            crate::rls::store::TokenRole::Refused => crate::Value::Null,
        })
    }

    /// Check resource quota for tenant
    ///
    /// F3 (sprinter c837352dabef): the `"qps"` arm ROLLS the tenant's rate
    /// window first if it has expired, which is why it takes the write lock.
    /// `max_qps` is a per-window budget, and a check that never rolls the
    /// window compares against a counter that only climbs — which is exactly
    /// how `max_qps` degraded into a lifetime quota. Rolling inside the check
    /// is the normal shape for a rate limiter (see
    /// `multi_tenant::quotas::RateLimiter::check`) and it keeps the limiter
    /// correct on every path, with no background task to be starved or
    /// forgotten.
    pub fn check_quota(&self, tenant_id: TenantId, resource_type: &str) -> bool {
        let Some(tenant) = self.get_tenant(tenant_id) else {
            return false;
        };

        if resource_type == "qps" {
            let window = self.qps_window();
            let mut tracking_map = self.quota_tracking.write();
            return match tracking_map.get_mut(&tenant_id) {
                Some(tracking) => {
                    tracking.roll_qps_window_if_elapsed(window, Instant::now());
                    tracking.queries_this_window < tenant.limits.max_qps
                }
                None => false,
            };
        }

        if let Some(tracking) = self.quota_tracking.read().get(&tenant_id) {
            match resource_type {
                "connections" => {
                    // Check if adding one more connection would exceed limit
                    tracking.active_connections < tenant.limits.max_connections
                }
                "storage" => {
                    // Check if current storage is below limit
                    tracking.storage_bytes_used < tenant.limits.max_storage_bytes
                }
                _ => false,
            }
        } else {
            false
        }
    }

    /// Admit one connection against the tenant's `max_connections` budget.
    ///
    /// sprinter d03de7fc3b22: this had ZERO production callers anywhere in the
    /// tree — and so, transitively, did `check_quota(_, "connections")`, whose
    /// only caller it was. `max_connections` was configured, stored, displayed
    /// by the tenant admin surface and completely unenforced. It is now called
    /// from `EmbeddedDatabase::bind_session_tenant`, at the point a connection
    /// first becomes attributable to a tenant, and released from
    /// `EmbeddedDatabase::destroy_session`.
    ///
    /// CHECK AND INCREMENT HAPPEN UNDER ONE WRITE LOCK, for exactly the reason
    /// [`Self::record_query`] does it: with the check in `check_quota` and the
    /// increment behind a second lock, two connections arriving together both
    /// passed at `max_connections - 1` and both incremented, so the limit could
    /// be exceeded by however many handshakes were in flight — which on a
    /// connection limit is precisely the case it exists to stop. `check_quota`
    /// is not called from here (`parking_lot::RwLock` is not reentrant, and
    /// re-locking inside the guard would deadlock); it survives as the public
    /// read-only predicate, the same relationship it has to `record_query` for
    /// `"qps"`.
    pub fn add_connection(&self, tenant_id: TenantId) -> Result<(), String> {
        let Some(tenant) = self.get_tenant(tenant_id) else {
            return Err(format!("Tenant {} not found", tenant_id));
        };

        if let Some(tracking) = self.quota_tracking.write().get_mut(&tenant_id) {
            if tracking.active_connections >= tenant.limits.max_connections {
                return Err(format!("Connection limit exceeded for tenant {}", tenant_id));
            }
            tracking.active_connections += 1;

            // Update connection HWM
            if tracking.active_connections > tracking.connections_hwm {
                tracking.connections_hwm = tracking.active_connections;
            }

            // Sample for average calculation
            tracking.connections_total_samples += tracking.active_connections as u64;
            tracking.connections_sample_count += 1;

            Ok(())
        } else {
            Err(format!("Tenant {} not found", tenant_id))
        }
    }

    /// Decrement active connection count for tenant
    pub fn remove_connection(&self, tenant_id: TenantId) -> Result<(), String> {
        if let Some(tracking) = self.quota_tracking.write().get_mut(&tenant_id) {
            if tracking.active_connections > 0 {
                tracking.active_connections -= 1;
                Ok(())
            } else {
                Err("No active connections to remove".to_string())
            }
        } else {
            Err(format!("Tenant {} not found", tenant_id))
        }
    }

    /// Record storage usage for tenant
    pub fn update_storage_usage(&self, tenant_id: TenantId, bytes: u64) -> Result<(), String> {
        if let Some(tenant) = self.get_tenant(tenant_id) {
            // Check if update would exceed limit
            if bytes > tenant.limits.max_storage_bytes {
                return Err(format!(
                    "Storage quota exceeded: {} > {} bytes",
                    bytes, tenant.limits.max_storage_bytes
                ));
            }

            if let Some(tracking) = self.quota_tracking.write().get_mut(&tenant_id) {
                tracking.storage_bytes_used = bytes;
                Ok(())
            } else {
                Err(format!("Tenant {} not found", tenant_id))
            }
        } else {
            Err(format!("Tenant {} not found", tenant_id))
        }
    }

    /// Record a query execution for quota tracking (QPS)
    ///
    /// F3: roll-check-increment happens under ONE write lock. Splitting it
    /// (check_quota, then a second lock to increment) left a window in which
    /// two threads both passed the check at `max_qps - 1` and both incremented,
    /// so a tenant could exceed its budget; holding the lock across the whole
    /// operation makes the limit hold under concurrency. `check_quota` is not
    /// called from here for the same reason — `parking_lot::RwLock` is not
    /// reentrant, and re-locking inside the guard would deadlock.
    pub fn record_query(&self, tenant_id: TenantId) -> Result<(), String> {
        let Some(tenant) = self.get_tenant(tenant_id) else {
            return Err(format!("Tenant {} not found", tenant_id));
        };
        let window = self.qps_window();

        let mut tracking_map = self.quota_tracking.write();
        let Some(tracking) = tracking_map.get_mut(&tenant_id) else {
            return Err(format!("Tenant {} not found", tenant_id));
        };

        // Start a fresh budget if this query lands in a new window.
        tracking.roll_qps_window_if_elapsed(window, Instant::now());

        if tracking.queries_this_window >= tenant.limits.max_qps {
            return Err(format!("Query rate limit exceeded for tenant {}", tenant_id));
        }

        tracking.queries_this_window += 1;
        tracking.total_queries += 1;

        // Update QPS HWM
        if tracking.queries_this_window > tracking.qps_hwm {
            tracking.qps_hwm = tracking.queries_this_window;
        }
        Ok(())
    }

    /// Reset QPS quota (call periodically, e.g., per second or per minute)
    ///
    /// F3: enforcement no longer DEPENDS on this being called — the window
    /// rolls lazily on the quota path — but it stays fully supported (it is
    /// public API with doc examples, and is what `EmbeddedDatabase`'s
    /// `start_qps_reset_task` / `reset_all_qps_windows` drive). It now also
    /// restarts the monotonic window start, so an external driver and the lazy
    /// roll agree on when the current window began instead of the lazy roll
    /// firing again immediately after a manual reset.
    pub fn reset_qps_window(&self, tenant_id: TenantId) -> Result<(), String> {
        if let Some(tracking) = self.quota_tracking.write().get_mut(&tenant_id) {
            tracking.force_roll_qps_window(Instant::now());
            Ok(())
        } else {
            Err(format!("Tenant {} not found", tenant_id))
        }
    }

    /// Get current quota tracking for a tenant
    pub fn get_quota_tracking(&self, tenant_id: TenantId) -> Option<QuotaTracking> {
        self.quota_tracking.read().get(&tenant_id).cloned()
    }

    /// Set custom resource limits for a tenant
    pub fn update_resource_limits(&self, tenant_id: TenantId, limits: ResourceLimits) -> Result<(), String> {
        let changed = match self.tenants.write().get_mut(&tenant_id) {
            Some(tenant) => {
                tenant.limits = limits;
                tenant.clone()
            }
            None => return Err(format!("Tenant {} not found", tenant_id)),
        };
        self.store_tenant(&changed);
        Ok(())
    }

    /// Apply RLS to query (adds WHERE clauses for tenant isolation)
    pub fn apply_rls_to_query(&self, query: &str, table_name: &str) -> String {
        // Note: This is a text-based query rewriting approach
        // For production, consider using the logical plan-based approach
        if let Some(context) = self.effective_context() {
            if let Some(tenant) = self.get_tenant(context.tenant_id) {
                if tenant.rls_enabled {
                    let policies = self.get_rls_policies(table_name);
                    if !policies.is_empty() {
                        // Simple implementation: add tenant_id filtering for SharedSchema mode
                        if matches!(tenant.isolation_mode, IsolationMode::SharedSchema) {
                            // This would need proper query parsing to insert correctly
                            // For now, return as-is to avoid breaking valid queries
                        }
                    }
                }
            }
        }
        query.to_string()
    }

    /// Check if RLS is enabled and applicable for current context
    /// sprinter d03de7fc3b22: resolved through [`Self::effective_context`], so a
    /// WIRE connection bound to an RLS-enabled tenant is gated by that tenant's
    /// policies. Before the binding existed this asked the process-global slot,
    /// which no wire handler ever wrote — so RLS was silently inert on every
    /// connection that was not the REPL's own.
    pub fn should_apply_rls(&self, table_name: &str, cmd: &str) -> bool {
        // 5.0: "applies" is the policy store's decision for the session's role
        // and tenant. A materialized view is answered `true` for a role that
        // is subject to policies: its base tables' policies are applied where
        // the plan is rewritten, never on a path that skips the planner. A
        // decision that cannot be made (unreadable records) is `true` too, so
        // the statement reaches the rewrite and fails there.
        let Some(command) = crate::rls::PolicyCommand::from_keyword(cmd) else {
            return false;
        };
        if !self.rls.active() {
            return false;
        }
        let identity = self.rls_identity();
        match self.rls.decide(table_name, command, &identity) {
            Ok(crate::rls::Decision::Apply(_)) | Err(_) => true,
            Ok(crate::rls::Decision::Off) => {
                !identity.exempt_everywhere() && self.rls.materialized_view_behind(table_name).is_some()
            }
        }
    }

    /// Get RLS conditions for current context and table
    /// Returns a tuple of (using_expression, with_check_expression) if RLS should be applied
    ///
    /// Both elements follow PostgreSQL's policy-combination rules (ROADMAP_V5 §1.1):
    ///
    /// * **Multiple permissive policies OR together.** This used to return only
    ///   `applicable_policies.first()`, so a table carrying both an `ALL` policy and a
    ///   command-specific one silently enforced whichever happened to sit first in
    ///   `rls_policies` insertion order — under-enforcing one policy and over-enforcing
    ///   the other, on the read path as much as on the write path.
    /// * **A policy with no `WITH CHECK` reuses its own `USING` as the check.** The
    ///   fallback is applied *per policy, before* the OR: OR-ing the `USING`s and then
    ///   falling back once would drop a check-less policy's contribution whenever any
    ///   sibling policy did declare a `WITH CHECK`.
    ///
    /// The returned strings are policy expressions, not full predicates — callers parse
    /// them with [`crate::tenant::RLSExpressionEvaluator`]. `should_apply_rls` has
    /// already established that a context exists, its tenant exists, `rls_enabled` is
    /// set, and at least one policy applies to `cmd`.
    pub fn get_rls_conditions(&self, table_name: &str, cmd: &str) -> Option<(String, Option<String>)> {
        let command = crate::rls::PolicyCommand::from_keyword(cmd)?;
        let identity = self.rls_identity();
        let Ok(crate::rls::Decision::Apply(applicable)) = self.rls.decide(table_name, command, &identity) else {
            return None;
        };
        let using_of = |p: &crate::rls::PolicyRecord| p.using.clone().unwrap_or_else(|| "true".to_string());
        let check_of = |p: &crate::rls::PolicyRecord| p.with_check.clone().unwrap_or_else(|| using_of(p));

        // Permissive policies are joined WITHOUT wrapping each in parentheses:
        // `OR` is the lowest-precedence boolean operator, so `a AND b` OR-joined
        // with `c` parses as `(a AND b) OR c`, the intended grouping. One
        // policy is handed back as written. With no permissive policy nothing
        // passes; restrictive policies are AND'd around the result.
        let join = |of: &dyn Fn(&crate::rls::PolicyRecord) -> String| -> String {
            let permissive: Vec<String> = applicable.permissive.iter().map(|p| of(p)).collect();
            let mut text = if permissive.is_empty() {
                "false".to_string()
            } else {
                permissive.join(" OR ")
            };
            for policy in &applicable.restrictive {
                text = format!("({text}) AND ({})", of(policy));
            }
            text
        };
        Some((join(&using_of), Some(join(&check_of))))
    }

    // ============================================================================
    // CDC (Change Data Capture) and Tenant Migration Methods
    // ============================================================================

    /// Configure the tenant CDC retention policy (`N-W03`).
    pub fn set_cdc_retention_policy(&self, policy: CdcRetentionPolicy) {
        *self.cdc_retention.write() = policy;
    }

    /// Current tenant CDC retention policy.
    pub fn cdc_retention_policy(&self) -> CdcRetentionPolicy {
        *self.cdc_retention.read()
    }

    /// Allocate the next monotonic CDC event ID (used when staging commit-batch CDC).
    pub fn next_event_id(&self) -> u64 {
        self.event_id_counter.fetch_add(1, Ordering::SeqCst)
    }

    fn estimate_event_bytes(event: &ChangeEvent) -> u64 {
        128 + event.table_name.len() as u64
            + event.row_key.len() as u64
            + event.old_values.as_ref().map_or(0, |s| s.len() as u64)
            + event.new_values.as_ref().map_or(0, |s| s.len() as u64)
    }

    fn prune_cdc_log(
        log: &mut CDCLog,
        policy: CdcRetentionPolicy,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Vec<u64> {
        let mut deleted = Vec::new();
        if let Some(ttl) = policy.ttl_secs {
            let cutoff = now - chrono::Duration::seconds(ttl.min(i64::MAX as u64) as i64);
            while let Some(front) = log.changes.first() {
                let expired = chrono::DateTime::parse_from_rfc3339(&front.timestamp)
                    .map(|dt| dt.with_timezone(&chrono::Utc) < cutoff)
                    .unwrap_or(false);
                if !expired {
                    break;
                }
                let removed = log.changes.remove(0);
                log.size_bytes = log.size_bytes.saturating_sub(Self::estimate_event_bytes(&removed));
                deleted.push(removed.event_id);
            }
        }
        while !log.changes.is_empty()
            && (log.changes.len() > policy.max_events_per_tenant
                || (log.size_bytes > policy.max_bytes_per_tenant && log.changes.len() > 1))
        {
            let removed = log.changes.remove(0);
            log.size_bytes = log.size_bytes.saturating_sub(Self::estimate_event_bytes(&removed));
            deleted.push(removed.event_id);
        }
        deleted
    }

    fn reload_cdc_logs_from_storage(&self) {
        let blobs = match self.rls.load_tcdc_blobs() {
            Ok(b) => b,
            Err(e) => {
                tracing::error!("persisted tenant CDC logs could not be loaded: {e}");
                return;
            }
        };
        let mut grouped: HashMap<TenantId, Vec<ChangeEvent>> = HashMap::new();
        let mut max_event_id = 0u64;
        for (suffix, bytes) in blobs {
            let Some((tid_str, seq)) = crate::rls::record::split_tcdc_suffix(&suffix) else {
                continue;
            };
            let Ok(tid) = Uuid::parse_str(tid_str) else {
                continue;
            };
            match crate::rls::record::decode_tcdc::<ChangeEvent>(&bytes) {
                Ok(ev) => {
                    max_event_id = max_event_id.max(ev.event_id).max(seq);
                    grouped.entry(tid).or_default().push(ev);
                }
                Err(e) => {
                    tracing::warn!("ignoring unreadable CDC record '{suffix}': {e}");
                }
            }
        }
        if max_event_id > 0 {
            self.event_id_counter.fetch_max(max_event_id + 1, Ordering::AcqRel);
        }
        let policy = *self.cdc_retention.read();
        let now = chrono::Utc::now();
        let mut to_delete: Vec<(String, u64)> = Vec::new();
        let mut cdc_logs = self.cdc_logs.write();
        for (tid, mut events) in grouped {
            events.sort_by_key(|e| e.event_id);
            let mut log = CDCLog {
                log_id: 1,
                size_bytes: events.iter().map(Self::estimate_event_bytes).sum(),
                changes: events,
            };
            for seq in Self::prune_cdc_log(&mut log, policy, now) {
                to_delete.push((tid.to_string(), seq));
            }
            cdc_logs.insert(tid, log);
        }
        drop(cdc_logs);
        for (tid_str, seq) in to_delete {
            let _ = self.rls.delete_tcdc_key(&tid_str, seq);
        }
    }

    fn reload_migrations_from_storage(&self) {
        let records = match self.rls.load_migrations() {
            Ok(r) => r,
            Err(e) => {
                tracing::error!("persisted tenant migrations could not be loaded: {e}");
                return;
            }
        };
        let mut targets = self.replication_targets.write();
        let mut cursors = self.migration_resume_cursors.write();
        let mut hwms = self.migration_cdc_high_water.write();
        let mut max_rids = self.migration_snapshot_max_row_ids.write();
        let mut snap_done = self.migration_snapshot_complete.write();
        for rec in records {
            let (Ok(src), Ok(tgt)) = (
                Uuid::parse_str(&rec.source_tenant_id),
                Uuid::parse_str(&rec.target_tenant_id),
            ) else {
                continue;
            };
            let state = match rec.migration_state.as_str() {
                "Pending" => MigrationState::Pending,
                "Snapshotting" => MigrationState::Snapshotting,
                "Replicating" => MigrationState::Replicating,
                "Verifying" => MigrationState::Verifying,
                "Completed" => MigrationState::Completed,
                "Paused" => MigrationState::Paused,
                _ => MigrationState::Failed(rec.failure_reason.clone().unwrap_or_else(|| "Failed".to_string())),
            };
            if let (Some(tbl), Some(rid)) = (rec.resume_table, rec.resume_row_id) {
                cursors.insert((src, tgt), (tbl, rid));
            }
            if let Some(hwm) = rec.cdc_high_water {
                hwms.insert((src, tgt), hwm);
            }
            if !rec.snapshot_max_row_ids.is_empty() {
                max_rids.insert((src, tgt), rec.snapshot_max_row_ids);
            }
            if rec.snapshot_complete {
                snap_done.insert((src, tgt), true);
            }
            let target = ReplicationTarget {
                target_tenant_id: tgt,
                source_tenant_id: src,
                migration_state: state,
                changes_replicated: rec.changes_replicated,
                total_changes: rec.total_changes,
                source_checksum: rec.source_checksum,
                target_checksum: rec.target_checksum,
                last_lsn: rec.last_lsn,
                started_at: rec.started_at,
                completed_at: rec.completed_at,
            };
            let list = targets.entry(src).or_default();
            if let Some(existing) = list.iter_mut().find(|t| t.target_tenant_id == tgt) {
                *existing = target;
            } else {
                list.push(target);
            }
        }
        drop(snap_done);
        drop(max_rids);
        drop(hwms);
        drop(cursors);
        drop(targets);
        self.refresh_active_migrating_schema_tenants();
    }

    fn persist_migration_target(&self, source_id: TenantId, target_id: TenantId) {
        if self.rls.storage().is_none() {
            return;
        }
        let Some(target) = self.get_migration_status(source_id, target_id) else {
            return;
        };
        let (state_str, failure_reason) = match &target.migration_state {
            MigrationState::Pending => ("Pending", None),
            MigrationState::Snapshotting => ("Snapshotting", None),
            MigrationState::Replicating => ("Replicating", None),
            MigrationState::Verifying => ("Verifying", None),
            MigrationState::Completed => ("Completed", None),
            MigrationState::Paused => ("Paused", None),
            MigrationState::Failed(reason) => ("Failed", Some(reason.clone())),
        };
        let cursor = self.migration_resume_cursors.read().get(&(source_id, target_id)).cloned();
        let cdc_high_water = self.migration_cdc_high_water.read().get(&(source_id, target_id)).copied();
        let snapshot_max_row_ids = self
            .migration_snapshot_max_row_ids
            .read()
            .get(&(source_id, target_id))
            .cloned()
            .unwrap_or_default();
        let snapshot_complete = self
            .migration_snapshot_complete
            .read()
            .get(&(source_id, target_id))
            .copied()
            .unwrap_or(false);
        let rec = crate::rls::record::ReplicationTargetRecord {
            source_tenant_id: source_id.to_string(),
            target_tenant_id: target_id.to_string(),
            migration_state: state_str.to_string(),
            failure_reason,
            changes_replicated: target.changes_replicated,
            total_changes: target.total_changes,
            source_checksum: target.source_checksum,
            target_checksum: target.target_checksum,
            last_lsn: target.last_lsn,
            resume_table: cursor.as_ref().map(|(t, _)| t.clone()),
            resume_row_id: cursor.map(|(_, r)| r),
            cdc_high_water,
            snapshot_max_row_ids,
            snapshot_complete,
            started_at: target.started_at,
            completed_at: target.completed_at,
        };
        if let Err(e) = self.rls.put_migration(&rec) {
            tracing::error!("failed to persist migration {source_id} -> {target_id}: {e}");
        }
    }

    fn refresh_active_migrating_schema_tenants(&self) {
        let tenants = self.tenants.read();
        let targets = self.replication_targets.read();
        let mut active_schema = HashMap::new();
        let mut active_shared = HashSet::new();
        for (src_id, list) in targets.iter() {
            let has_non_terminal = list.iter().any(|t| {
                !matches!(
                    t.migration_state,
                    MigrationState::Completed | MigrationState::Failed(_)
                )
            });
            if !has_non_terminal {
                continue;
            }
            if let Some(tenant) = tenants.get(src_id) {
                match tenant.isolation_mode {
                    IsolationMode::SchemaPerTenant => {
                        active_schema.insert(format!("{}.", tenant.name), *src_id);
                    }
                    IsolationMode::SharedSchema => {
                        active_shared.insert(*src_id);
                    }
                    IsolationMode::DatabasePerTenant => {
                        active_schema.insert(format!("{}.", tenant.name), *src_id);
                        active_shared.insert(*src_id);
                    }
                }
            }
        }
        drop(targets);
        drop(tenants);
        let has_schema = !active_schema.is_empty();
        let has_shared = !active_shared.is_empty();
        *self.active_migrating_schema_tenants.write() = active_schema;
        *self.active_migrating_shared_tenants.write() = active_shared;
        self.has_active_migrating_schema.store(has_schema, Ordering::Release);
        self.has_active_migrating_shared.store(has_shared, Ordering::Release);
        self.active_migrating_shared_tables_gen
            .store(u64::MAX, Ordering::Release);
        if !has_shared {
            self.active_migrating_shared_tables.write().clear();
        }
    }

    #[inline]
    pub(crate) fn is_in_migration_apply() -> bool {
        IN_TENANT_MIGRATION_APPLY.with(Cell::get)
    }

    #[inline]
    pub(crate) fn has_active_migrating_schema_tenants(&self) -> bool {
        self.has_active_migrating_schema.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn has_active_migrating_shared_tenants(&self) -> bool {
        self.has_active_migrating_shared.load(Ordering::Acquire)
    }

    fn sync_active_migrating_shared_tables(&self) {
        if !self.has_active_migrating_shared.load(Ordering::Acquire) {
            return;
        }
        let Some(storage) = self.rls.storage() else {
            return;
        };
        let gen = storage.schema_generation();
        if self.active_migrating_shared_tables_gen.load(Ordering::Acquire) == gen {
            return;
        }
        let schema_prefixes: Vec<String> = {
            let tenants = self.tenants.read();
            tenants
                .values()
                .filter(|t| t.isolation_mode == IsolationMode::SchemaPerTenant)
                .map(|t| format!("{}.", t.name))
                .collect()
        };
        let catalog = storage.catalog();
        let mut shared_cols = HashMap::new();
        if let Ok(tables) = catalog.list_tables() {
            for table_name in tables {
                if crate::storage::internal_relations::is_internal_relation(&table_name).is_some()
                    || table_name.starts_with("__")
                    || table_name.starts_with("_hdb_")
                    || schema_prefixes.iter().any(|p| table_name.starts_with(p.as_str()))
                {
                    continue;
                }
                if let Ok(schema) = catalog.get_table_schema(&table_name) {
                    if let Some(tcol) = schema
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case("tenant_id"))
                    {
                        shared_cols.insert(table_name, tcol);
                    }
                }
            }
        }
        let mut cache = self.active_migrating_shared_tables.write();
        if self.active_migrating_shared_tables_gen.load(Ordering::Acquire) == gen {
            return;
        }
        *cache = shared_cols;
        self.active_migrating_shared_tables_gen
            .store(gen, Ordering::Release);
    }

    pub(crate) fn shared_migrating_table_tenant_col(&self, table_name: &str) -> Option<usize> {
        if !self.has_active_migrating_shared_tenants() {
            return None;
        }
        self.sync_active_migrating_shared_tables();
        self.active_migrating_shared_tables.read().get(table_name).copied()
    }

    fn extract_matching_migrating_shared_tenant(&self, val: &crate::Value) -> Option<TenantId> {
        let tid = match val {
            crate::Value::Uuid(u) => *u,
            crate::Value::String(s) => {
                let parsed = Uuid::parse_str(s).ok()?;
                if *s != parsed.to_string() {
                    return None;
                }
                parsed
            }
            _ => return None,
        };
        let active = self.active_migrating_shared_tenants.read();
        active.contains(&tid).then_some(tid)
    }

    pub(crate) fn resolve_tcdc_actions_for_row<'a>(
        &self,
        table_name: &str,
        old_tuple: Option<&'a crate::Tuple>,
        new_tuple: Option<&'a crate::Tuple>,
        is_update: bool,
    ) -> Vec<(
        TenantId,
        ChangeType,
        Option<&'a crate::Tuple>,
        Option<&'a crate::Tuple>,
    )> {
        if Self::is_in_migration_apply() {
            return Vec::new();
        }
        let mut actions = Vec::new();
        let primary_tid = self
            .effective_tenant_id()
            .or_else(|| self.active_migrating_tenant_for_table(table_name));
        if let Some(tid) = primary_tid {
            let ct = if is_update {
                ChangeType::Update
            } else if old_tuple.is_some() {
                ChangeType::Delete
            } else {
                ChangeType::Insert
            };
            actions.push((tid, ct, old_tuple, new_tuple));
        }

        if let Some(tcol) = self.shared_migrating_table_tenant_col(table_name) {
            let old_tid = old_tuple
                .and_then(|t| t.values.get(tcol))
                .and_then(|v| self.extract_matching_migrating_shared_tenant(v));
            let new_tid = new_tuple
                .and_then(|t| t.values.get(tcol))
                .and_then(|v| self.extract_matching_migrating_shared_tenant(v));
            let mut push_if_new = |tid: TenantId,
                                   ct: ChangeType,
                                   old_t: Option<&'a crate::Tuple>,
                                   new_t: Option<&'a crate::Tuple>| {
                if Some(tid) != primary_tid {
                    actions.push((tid, ct, old_t, new_t));
                }
            };
            match (old_tid, new_tid) {
                (Some(ot), Some(nt)) if ot == nt => {
                    let ct = if is_update {
                        ChangeType::Update
                    } else if new_tuple.is_some() {
                        ChangeType::Insert
                    } else {
                        ChangeType::Delete
                    };
                    push_if_new(ot, ct, old_tuple, new_tuple);
                }
                (Some(ot), Some(nt)) => {
                    push_if_new(ot, ChangeType::Delete, old_tuple, None);
                    push_if_new(nt, ChangeType::Insert, None, new_tuple);
                }
                (Some(ot), None) => {
                    push_if_new(ot, ChangeType::Delete, old_tuple, None);
                }
                (None, Some(nt)) => {
                    push_if_new(nt, ChangeType::Insert, None, new_tuple);
                }
                (None, None) => {}
            }
        }

        actions
    }

    pub(crate) fn active_migrating_tenant_for_table(&self, table_name: &str) -> Option<TenantId> {
        if !self.has_active_migrating_schema.load(Ordering::Acquire) {
            return None;
        }
        let map = self.active_migrating_schema_tenants.read();
        if map.is_empty() {
            return None;
        }
        for (prefix, tid) in map.iter() {
            if table_name.starts_with(prefix.as_str()) {
                return Some(*tid);
            }
        }
        None
    }

    #[inline]
    pub(crate) fn has_any_migration_fence(&self) -> bool {
        if Self::is_in_migration_apply() {
            return false;
        }
        self.has_migration_fences.load(Ordering::Acquire)
    }

    pub(crate) fn check_write_fence_for_table(&self, table_name: &str) -> Result<(), String> {
        if !self.has_migration_fences.load(Ordering::Acquire) || Self::is_in_migration_apply() {
            return Ok(());
        }
        let effective_tid = self.effective_tenant_id();
        {
            let fenced_tenants = self.migration_fenced_tenants.read();
            if !fenced_tenants.is_empty() {
                if let Some(tid) = effective_tid {
                    if fenced_tenants.contains(&tid) {
                        return Err(format!("Tenant {tid} is write-fenced during migration cutover"));
                    }
                }
            }
        }
        {
            let fenced_tables = self.migration_fenced_tables.read();
            if let Some(tid) = fenced_tables.get(table_name) {
                return Err(format!(
                    "Table '{table_name}' (tenant {tid}) is write-fenced during migration cutover"
                ));
            }
        }
        if effective_tid.is_none() {
            let shared_fenced = self.migration_fenced_shared_tables.read();
            if let Some(tid) = shared_fenced.get(table_name).and_then(|tids| tids.iter().next().copied()) {
                return Err(format!(
                    "Table '{table_name}' (shared tenant {tid}) is write-fenced during migration cutover"
                ));
            }
        }
        Ok(())
    }

    /// Record a change event for CDC (persists to `meta:tcdc:` when storage is attached).
    pub fn record_change_event(
        &self,
        change_type: ChangeType,
        table_name: String,
        row_key: String,
        old_values: Option<String>,
        new_values: Option<String>,
        tenant_id: TenantId,
        transaction_id: Option<u64>,
    ) -> u64 {
        let event_id = self.next_event_id();

        let event = ChangeEvent {
            event_id,
            change_type,
            table_name,
            row_key,
            old_values,
            new_values,
            tenant_id,
            timestamp: chrono::Utc::now().to_rfc3339(),
            transaction_id,
        };

        let encoded = if self.rls.storage().is_some() {
            crate::rls::record::encode_tcdc(&event).ok()
        } else {
            None
        };
        let policy = *self.cdc_retention.read();
        let now = chrono::Utc::now();
        let ev_bytes = Self::estimate_event_bytes(&event);

        let deleted = {
            let mut cdc_logs = self.cdc_logs.write();
            let log = cdc_logs.entry(tenant_id).or_insert_with(|| CDCLog {
                log_id: 1,
                changes: Vec::new(),
                size_bytes: 0,
            });
            if log.log_id == 0 {
                log.log_id = 1;
            }
            log.changes.push(event);
            log.size_bytes = log.size_bytes.saturating_add(ev_bytes);
            Self::prune_cdc_log(log, policy, now)
        };

        if let Some(payload) = encoded {
            if let Err(e) = self.rls.put_tcdc_bytes(&tenant_id.to_string(), event_id, &payload) {
                tracing::error!("failed to persist CDC event {event_id} for tenant {tenant_id}: {e}");
            }
            let tid_str = tenant_id.to_string();
            for seq in deleted {
                let _ = self.rls.delete_tcdc_key(&tid_str, seq);
            }
        }

        event_id
    }

    /// Publish committed CDC events whose `meta:tcdc:` records were already
    /// staged atomically into the transaction commit `WriteBatch`.
    pub fn commit_cdc_events(&self, tenant_id: TenantId, events: Vec<ChangeEvent>) {
        if events.is_empty() {
            return;
        }
        let policy = *self.cdc_retention.read();
        let now = chrono::Utc::now();
        let deleted = {
            let mut cdc_logs = self.cdc_logs.write();
            let log = cdc_logs.entry(tenant_id).or_insert_with(|| CDCLog {
                log_id: 1,
                changes: Vec::new(),
                size_bytes: 0,
            });
            if log.log_id == 0 {
                log.log_id = 1;
            }
            let mut needs_sort = false;
            for ev in events {
                if log.changes.last().is_some_and(|last| last.event_id > ev.event_id) {
                    needs_sort = true;
                }
                log.size_bytes = log.size_bytes.saturating_add(Self::estimate_event_bytes(&ev));
                log.changes.push(ev);
            }
            if needs_sort {
                log.changes.sort_by_key(|e| e.event_id);
            }
            Self::prune_cdc_log(log, policy, now)
        };
        if self.rls.storage().is_some() {
            let tid_str = tenant_id.to_string();
            for seq in deleted {
                let _ = self.rls.delete_tcdc_key(&tid_str, seq);
            }
        }
    }

    /// Get CDC log for tenant
    pub fn get_cdc_log(&self, tenant_id: TenantId) -> Option<CDCLog> {
        self.cdc_logs.read().get(&tenant_id).cloned()
    }

    /// Get recent change events (limit to last N)
    pub fn get_recent_changes(&self, tenant_id: TenantId, limit: usize) -> Vec<ChangeEvent> {
        if let Some(log) = self.cdc_logs.read().get(&tenant_id) {
            log.changes.iter().rev().take(limit).cloned().collect()
        } else {
            Vec::new()
        }
    }

    /// Clear CDC log for tenant (after successful replication)
    pub fn clear_cdc_log(&self, tenant_id: TenantId) -> Result<(), String> {
        let storage_deleted = self.rls.delete_tcdc_tenant(&tenant_id.to_string()).unwrap_or(0);
        let mut logs = self.cdc_logs.write();
        if let Some(prev) = logs.get(&tenant_id) {
            let next_id = prev.log_id + 1;
            let mut log = CDCLog::default();
            log.log_id = next_id;
            logs.insert(tenant_id, log);
            Ok(())
        } else if storage_deleted > 0 {
            let mut log = CDCLog::default();
            log.log_id = 1;
            logs.insert(tenant_id, log);
            Ok(())
        } else {
            Err(format!("CDC log not found for tenant {}", tenant_id))
        }
    }

    /// Start tenant migration (replication to target tenant).
    ///
    /// When `storage` is unattached (unit tests), records `MigrationState::Pending`
    /// in memory; when attached to a live `StorageEngine`, runs the 4-phase
    /// persistent migration (`Snapshotting` -> `Replicating` -> `Verifying` -> `Completed`).
    pub fn start_migration(&self, source_tenant_id: TenantId, target_tenant_id: TenantId) -> Result<(), String> {
        // Verify both tenants exist
        if !self.tenants.read().contains_key(&source_tenant_id) {
            return Err(format!("Source tenant {} not found", source_tenant_id));
        }
        if !self.tenants.read().contains_key(&target_tenant_id) {
            return Err(format!("Target tenant {} not found", target_tenant_id));
        }

        let target = ReplicationTarget {
            target_tenant_id,
            source_tenant_id,
            migration_state: MigrationState::Pending,
            changes_replicated: 0,
            total_changes: 0,
            source_checksum: None,
            target_checksum: None,
            last_lsn: None,
            started_at: chrono::Utc::now().to_rfc3339(),
            completed_at: None,
        };

        {
            let mut targets = self.replication_targets.write();
            let list = targets.entry(source_tenant_id).or_default();
            if let Some(existing) = list.iter_mut().find(|t| t.target_tenant_id == target_tenant_id) {
                *existing = target;
            } else {
                list.push(target);
            }
        }
        self.migration_resume_cursors
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.migration_cdc_high_water
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.migration_snapshot_max_row_ids
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.migration_snapshot_complete
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.refresh_active_migrating_schema_tenants();
        self.persist_migration_target(source_tenant_id, target_tenant_id);

        if let Some(storage) = self.rls.storage() {
            if source_tenant_id == target_tenant_id {
                let msg = "Source and target tenant must be distinct".to_string();
                let _ = self.update_migration_state(
                    source_tenant_id,
                    target_tenant_id,
                    MigrationState::Failed(msg.clone()),
                );
                return Err(msg);
            }
            self.execute_migration_internal(&storage, source_tenant_id, target_tenant_id, false)?;
        }

        Ok(())
    }

    fn value_matches_tenant(val: &crate::Value, tenant_id: TenantId) -> bool {
        match val {
            crate::Value::Uuid(u) => *u == tenant_id,
            crate::Value::String(s) => *s == tenant_id.to_string(),
            _ => false,
        }
    }

    fn rewrite_tenant_value(col_type: &crate::DataType, target_id: TenantId) -> crate::Value {
        if matches!(col_type, crate::DataType::Uuid) {
            crate::Value::Uuid(target_id)
        } else {
            crate::Value::String(target_id.to_string())
        }
    }

    fn build_migration_mappings(
        &self,
        storage: &crate::storage::StorageEngine,
        src: &Tenant,
        tgt: &Tenant,
    ) -> Result<Vec<(String, String, String, crate::Schema, crate::Schema, Option<usize>, Option<usize>)>, String> {
        let catalog = storage.catalog();
        let all_tables = catalog
            .list_tables()
            .map_err(|e| format!("failed to list tables for migration: {e}"))?;
        let mut mappings = Vec::new();
        let src_prefix = format!("{}.", src.name);
        let schema_prefixes: Vec<String> = {
            let tenants = self.tenants.read();
            tenants
                .values()
                .filter(|t| t.isolation_mode == IsolationMode::SchemaPerTenant)
                .map(|t| format!("{}.", t.name))
                .collect()
        };

        for table_name in all_tables {
            if crate::storage::internal_relations::is_internal_relation(&table_name).is_some()
                || table_name.starts_with("__")
                || table_name.starts_with("_hdb_")
            {
                continue;
            }
            let Ok(src_schema) = catalog.get_table_schema(&table_name) else {
                continue;
            };
            let src_tenant_col = src_schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case("tenant_id"));

            let (included, logical_name, target_table) = match src.isolation_mode {
                IsolationMode::SchemaPerTenant => {
                    if let Some(base) = table_name.strip_prefix(&src_prefix) {
                        let tgt_name = match tgt.isolation_mode {
                            IsolationMode::SchemaPerTenant => format!("{}.{}", tgt.name, base),
                            _ => base.to_string(),
                        };
                        (true, base.to_string(), tgt_name)
                    } else {
                        (false, String::new(), String::new())
                    }
                }
                IsolationMode::SharedSchema => {
                    if src_tenant_col.is_some()
                        && !schema_prefixes.iter().any(|p| table_name.starts_with(p.as_str()))
                    {
                        let base = table_name.rsplit('.').next().unwrap_or(&table_name).to_string();
                        let tgt_name = match tgt.isolation_mode {
                            IsolationMode::SchemaPerTenant => format!("{}.{}", tgt.name, base),
                            _ => table_name.clone(),
                        };
                        (true, base, tgt_name)
                    } else {
                        (false, String::new(), String::new())
                    }
                }
                IsolationMode::DatabasePerTenant => {
                    if let Some(base) = table_name.strip_prefix(&src_prefix) {
                        let tgt_name = match tgt.isolation_mode {
                            IsolationMode::SchemaPerTenant => format!("{}.{}", tgt.name, base),
                            _ => base.to_string(),
                        };
                        (true, base.to_string(), tgt_name)
                    } else if src_tenant_col.is_some()
                        && !schema_prefixes.iter().any(|p| table_name.starts_with(p.as_str()))
                    {
                        let base = table_name.rsplit('.').next().unwrap_or(&table_name).to_string();
                        let tgt_name = match tgt.isolation_mode {
                            IsolationMode::SchemaPerTenant => format!("{}.{}", tgt.name, base),
                            _ => table_name.clone(),
                        };
                        (true, base, tgt_name)
                    } else {
                        (false, String::new(), String::new())
                    }
                }
            };

            if !included {
                continue;
            }

            let mut target_schema = src_schema.clone();
            if tgt.isolation_mode == IsolationMode::SharedSchema
                && !target_schema
                    .columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case("tenant_id"))
            {
                target_schema
                    .columns
                    .push(crate::Column::new("tenant_id", crate::DataType::Text));
            }

            if !catalog.table_exists(&target_table).unwrap_or(false) {
                catalog
                    .create_table(&target_table, target_schema.clone())
                    .map_err(|e| format!("failed to create target table '{target_table}': {e}"))?;
            } else {
                target_schema = catalog
                    .get_table_schema(&target_table)
                    .map_err(|e| format!("failed to read target schema '{target_table}': {e}"))?;
            }

            let tgt_tenant_col = target_schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case("tenant_id"));
            mappings.push((
                table_name,
                target_table,
                logical_name,
                src_schema,
                target_schema,
                src_tenant_col,
                tgt_tenant_col,
            ));
        }

        if mappings.is_empty() && src.isolation_mode == IsolationMode::DatabasePerTenant {
            return Err(
                "DatabasePerTenant shares a single catalog without tenant_id columns or SchemaPerTenant table prefixes"
                    .to_string(),
            );
        }

        Ok(mappings)
    }

    fn map_migration_row_values(
        src_schema: &crate::Schema,
        tgt_schema: &crate::Schema,
        src_vals: &[crate::Value],
        src_tcol: Option<usize>,
        tgt_tcol: Option<usize>,
        target_id: TenantId,
    ) -> Vec<crate::Value> {
        let mut out_vals = Vec::with_capacity(tgt_schema.columns.len());
        let src_non_tenant_indices: Vec<usize> = (0..src_schema.columns.len())
            .filter(|i| Some(*i) != src_tcol)
            .collect();
        let mut fallback_non_tenant_pos = 0usize;

        for (tgt_idx, tgt_col) in tgt_schema.columns.iter().enumerate() {
            if Some(tgt_idx) == tgt_tcol {
                out_vals.push(Self::rewrite_tenant_value(&tgt_col.data_type, target_id));
                continue;
            }
            let by_name = src_schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&tgt_col.name))
                .filter(|i| Some(*i) != src_tcol);
            let src_idx = by_name.or_else(|| src_non_tenant_indices.get(fallback_non_tenant_pos).copied());
            fallback_non_tenant_pos += 1;
            out_vals.push(
                src_idx
                    .and_then(|i| src_vals.get(i))
                    .cloned()
                    .unwrap_or(crate::Value::Null),
            );
        }
        out_vals
    }

    fn apply_cdc_tail_event(
        storage: &crate::storage::StorageEngine,
        mappings: &[(String, String, String, crate::Schema, crate::Schema, Option<usize>, Option<usize>)],
        source_id: TenantId,
        target_id: TenantId,
        ev: &ChangeEvent,
        copied: &mut u64,
    ) {
        let Some((_, tgt_tbl, _, src_schema, tgt_schema, src_tcol, tgt_tcol)) =
            mappings.iter().find(|m| m.0 == ev.table_name)
        else {
            return;
        };
        let _guard = MigrationApplyGuard::enter();
        match ev.change_type {
            ChangeType::Insert => {
                if let Some(ref json) = ev.new_values {
                    if let Ok(vals) = serde_json::from_str::<Vec<crate::Value>>(json) {
                        if let Some(tcol) = src_tcol {
                            if !vals
                                .get(*tcol)
                                .is_some_and(|v| Self::value_matches_tenant(v, source_id))
                            {
                                return;
                            }
                        }
                        let out_vals = Self::map_migration_row_values(
                            src_schema, tgt_schema, &vals, *src_tcol, *tgt_tcol, target_id,
                        );
                        if storage.insert_tuple(tgt_tbl, crate::Tuple::new(out_vals)).is_ok() {
                            *copied += 1;
                        }
                    }
                }
            }
            ChangeType::Update => {
                if let (Some(ref old_json), Some(ref new_json)) = (&ev.old_values, &ev.new_values) {
                    if let (Ok(old_vals), Ok(new_vals)) = (
                        serde_json::from_str::<Vec<crate::Value>>(old_json),
                        serde_json::from_str::<Vec<crate::Value>>(new_json),
                    ) {
                        let (old_match, new_match) = if let Some(tcol) = src_tcol {
                            let om = old_vals
                                .get(*tcol)
                                .is_some_and(|v| Self::value_matches_tenant(v, source_id));
                            let nm = new_vals
                                .get(*tcol)
                                .is_some_and(|v| Self::value_matches_tenant(v, source_id));
                            (om, nm)
                        } else {
                            (true, true)
                        };
                        match (old_match, new_match) {
                            (false, false) => {}
                            (true, false) => {
                                let expected_old_tgt = Self::map_migration_row_values(
                                    src_schema, tgt_schema, &old_vals, *src_tcol, *tgt_tcol, target_id,
                                );
                                if let Ok(existing) = storage.scan_table_with_schema(tgt_tbl, tgt_schema) {
                                    if let Some(matched) =
                                        existing.into_iter().find(|t| t.values == expected_old_tgt)
                                    {
                                        if let Some(rid) = matched.row_id {
                                            if storage
                                                .delete_tuple_fast(tgt_tbl, rid, &matched, tgt_schema)
                                                .is_ok()
                                            {
                                                *copied += 1;
                                            }
                                        }
                                    }
                                }
                            }
                            (false, true) => {
                                let mapped_new_tgt = Self::map_migration_row_values(
                                    src_schema, tgt_schema, &new_vals, *src_tcol, *tgt_tcol, target_id,
                                );
                                if storage
                                    .insert_tuple(tgt_tbl, crate::Tuple::new(mapped_new_tgt))
                                    .is_ok()
                                {
                                    *copied += 1;
                                }
                            }
                            (true, true) => {
                                let expected_old_tgt = Self::map_migration_row_values(
                                    src_schema, tgt_schema, &old_vals, *src_tcol, *tgt_tcol, target_id,
                                );
                                let mapped_new_tgt = Self::map_migration_row_values(
                                    src_schema, tgt_schema, &new_vals, *src_tcol, *tgt_tcol, target_id,
                                );
                                if let Ok(existing) = storage.scan_table_with_schema(tgt_tbl, tgt_schema) {
                                    if let Some(matched) =
                                        existing.into_iter().find(|t| t.values == expected_old_tgt)
                                    {
                                        if let Some(rid) = matched.row_id {
                                            if storage
                                                .update_tuple_fast(
                                                    tgt_tbl,
                                                    rid,
                                                    crate::Tuple::new(mapped_new_tgt),
                                                    &matched,
                                                    tgt_schema,
                                                )
                                                .is_ok()
                                            {
                                                *copied += 1;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            ChangeType::Delete => {
                if let Some(ref old_json) = ev.old_values {
                    if let Ok(old_vals) = serde_json::from_str::<Vec<crate::Value>>(old_json) {
                        if let Some(tcol) = src_tcol {
                            if !old_vals
                                .get(*tcol)
                                .is_some_and(|v| Self::value_matches_tenant(v, source_id))
                            {
                                return;
                            }
                        }
                        let expected_old_tgt = Self::map_migration_row_values(
                            src_schema, tgt_schema, &old_vals, *src_tcol, *tgt_tcol, target_id,
                        );
                        if let Ok(existing) = storage.scan_table_with_schema(tgt_tbl, tgt_schema) {
                            if let Some(matched) = existing.into_iter().find(|t| t.values == expected_old_tgt) {
                                if let Some(rid) = matched.row_id {
                                    if storage
                                        .delete_tuple_fast(tgt_tbl, rid, &matched, tgt_schema)
                                        .is_ok()
                                    {
                                        *copied += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn compute_migration_digest(
        storage: &crate::storage::StorageEngine,
        rows_spec: &[(String, String, crate::Schema, Option<usize>)],
        filter_tenant: Option<TenantId>,
    ) -> Result<String, String> {
        use sha2::{Digest, Sha256};
        let mut canonical: Vec<String> = Vec::new();
        for (logical, table_name, schema, tenant_col) in rows_spec {
            let tuples = storage
                .scan_table_with_schema(table_name, schema)
                .map_err(|e| format!("checksum scan failed for '{table_name}': {e}"))?;
            for t in tuples {
                if let (Some(tid), Some(idx)) = (filter_tenant, tenant_col) {
                    if !t.values.get(*idx).is_some_and(|v| Self::value_matches_tenant(v, tid)) {
                        continue;
                    }
                }
                let mut named_vals: Vec<(String, serde_json::Value)> = t
                    .values
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| Some(*i) != *tenant_col)
                    .map(|(i, v)| {
                        let col_name = schema
                            .columns
                            .get(i)
                            .map_or_else(|| format!("col_{i}"), |c| c.name.to_ascii_lowercase());
                        (col_name, serde_json::to_value(v).unwrap_or(serde_json::Value::Null))
                    })
                    .collect();
                named_vals.sort_by(|a, b| a.0.cmp(&b.0));
                let cols_json: Vec<serde_json::Value> = named_vals.into_iter().map(|(_, v)| v).collect();
                canonical.push(format!("{logical}:{}", serde_json::Value::Array(cols_json)));
            }
        }
        canonical.sort();
        let mut hasher = Sha256::new();
        for item in &canonical {
            hasher.update(item.as_bytes());
            hasher.update(b"\n");
        }
        let mut hex = String::with_capacity(64);
        for byte in hasher.finalize() {
            use std::fmt::Write;
            let _ = write!(hex, "{byte:02x}");
        }
        Ok(hex)
    }

    fn execute_migration_internal(
        &self,
        storage: &crate::storage::StorageEngine,
        source_id: TenantId,
        target_id: TenantId,
        resuming: bool,
    ) -> Result<(), String> {
        let res = self.execute_migration_steps(storage, source_id, target_id, resuming);
        if let Err(ref err) = res {
            let already_failed = self
                .get_migration_status(source_id, target_id)
                .is_some_and(|st| matches!(st.migration_state, MigrationState::Failed(_)));
            if !already_failed {
                let _ = self.update_migration_state(source_id, target_id, MigrationState::Failed(err.clone()));
            }
        }
        res
    }

    fn execute_migration_steps(
        &self,
        storage: &crate::storage::StorageEngine,
        source_id: TenantId,
        target_id: TenantId,
        resuming: bool,
    ) -> Result<(), String> {
        let src_tenant = self
            .get_tenant(source_id)
            .ok_or_else(|| format!("Source tenant {source_id} not found"))?;
        let tgt_tenant = self
            .get_tenant(target_id)
            .ok_or_else(|| format!("Target tenant {target_id} not found"))?;

        let mut mappings = match self.build_migration_mappings(storage, &src_tenant, &tgt_tenant) {
            Ok(m) => m,
            Err(e) => {
                let _ = self.update_migration_state(source_id, target_id, MigrationState::Failed(e.clone()));
                return Err(e);
            }
        };
        mappings.sort_by(|a, b| a.0.cmp(&b.0));

        let src_tables: Vec<&str> = mappings.iter().map(|m| m.0.as_str()).collect();
        let src_prefix = format!("{}.", src_tenant.name);
        let mut schema_fenced_tables: Vec<String> = Vec::new();
        let mut shared_fenced_tables: Vec<String> = Vec::new();
        match src_tenant.isolation_mode {
            IsolationMode::SchemaPerTenant => {
                schema_fenced_tables = mappings.iter().map(|m| m.0.clone()).collect();
            }
            IsolationMode::SharedSchema => {
                shared_fenced_tables = mappings.iter().map(|m| m.0.clone()).collect();
            }
            IsolationMode::DatabasePerTenant => {
                for m in &mappings {
                    if m.0.starts_with(&src_prefix) {
                        schema_fenced_tables.push(m.0.clone());
                    } else {
                        shared_fenced_tables.push(m.0.clone());
                    }
                }
            }
        }

        let (mut applied_cdc_high_water, snapshot_max_row_ids, snapshot_complete, db_snapshot) = if !resuming {
            let _snap_locks = if !src_tables.is_empty() {
                Some(
                    storage
                        .lock_tables_exclusive(
                            crate::storage::table_locks::MAIN_LEVEL,
                            &src_tables,
                            "tenant migration snapshot",
                        )
                        .map_err(|e| format!("failed to lock source tables for snapshot: {e}"))?,
                )
            } else {
                None
            };
            let hwm = self
                .cdc_logs
                .read()
                .get(&source_id)
                .and_then(|l| l.changes.last().map(|ev| ev.event_id))
                .unwrap_or(0);
            let db_snap = storage.db.snapshot();
            let mut max_rids = HashMap::new();
            for (src_tbl, _, _, src_schema, _, _, _) in &mappings {
                let tuples = storage
                    .scan_table_with_schema_at_snapshot(src_tbl, src_schema, &db_snap)
                    .map_err(|e| format!("snapshot ceiling scan failed for '{src_tbl}': {e}"))?;
                let max_rid = tuples.iter().filter_map(|t| t.row_id).max().unwrap_or(0);
                max_rids.insert(src_tbl.clone(), max_rid);
            }
            self.migration_cdc_high_water
                .write()
                .insert((source_id, target_id), hwm);
            self.migration_snapshot_max_row_ids
                .write()
                .insert((source_id, target_id), max_rids.clone());
            self.migration_snapshot_complete
                .write()
                .insert((source_id, target_id), false);
            self.persist_migration_target(source_id, target_id);
            (hwm, max_rids, false, Some(db_snap))
        } else {
            let hwm = self
                .migration_cdc_high_water
                .read()
                .get(&(source_id, target_id))
                .copied()
                .unwrap_or(0);
            let max_rids = self
                .migration_snapshot_max_row_ids
                .read()
                .get(&(source_id, target_id))
                .cloned()
                .unwrap_or_default();
            let done = self
                .migration_snapshot_complete
                .read()
                .get(&(source_id, target_id))
                .copied()
                .unwrap_or(false);
            (hwm, max_rids, done, None)
        };
        let snapshot_lsn = storage.current_wal_lsn();

        let prior_replicated = self
            .get_migration_status(source_id, target_id)
            .map_or(0, |t| t.changes_replicated);
        let mut copied = prior_replicated;
        let mut total_changes = self
            .get_migration_status(source_id, target_id)
            .map_or(0, |t| t.total_changes);

        // Phase 1: Snapshot copy (bounded by `db_snapshot` on fresh start or
        // numeric `row_id` ceiling + persisted cursor on resume).
        if !snapshot_complete {
            let _ = self.update_migration_state(source_id, target_id, MigrationState::Snapshotting);
            let resume_cursor = if resuming {
                self.migration_resume_cursors
                    .read()
                    .get(&(source_id, target_id))
                    .cloned()
            } else {
                None
            };

            let mut pending_rows: Vec<(usize, u64, crate::Tuple)> = Vec::new();
            let mut past_cursor_table = resume_cursor.is_none();
            for (idx, (src_tbl, _, _, src_schema, _, src_tcol, _)) in mappings.iter().enumerate() {
                if let Some((ref cur_tbl, _)) = resume_cursor {
                    if !past_cursor_table {
                        if src_tbl == cur_tbl {
                            past_cursor_table = true;
                        } else {
                            continue;
                        }
                    }
                }
                let mut tuples = match db_snapshot.as_ref() {
                    Some(snap) => storage
                        .scan_table_with_schema_at_snapshot(src_tbl, src_schema, snap)
                        .map_err(|e| format!("snapshot scan failed for '{src_tbl}': {e}"))?,
                    None => storage
                        .scan_table_with_schema(src_tbl, src_schema)
                        .map_err(|e| format!("snapshot scan failed for '{src_tbl}': {e}"))?,
                };
                // Sort numerically by `row_id` so unpadded lexicographic `data:{tbl}:{row_id}`
                // scan ordering never breaks numeric `rid <= cur_rid` resume skips on >=10-row tables.
                tuples.sort_by_key(|t| t.row_id.unwrap_or(0));
                let max_rid_ceiling = if resuming {
                    snapshot_max_row_ids.get(src_tbl).copied()
                } else {
                    None
                };
                for t in tuples {
                    if let Some(tcol) = src_tcol {
                        if !t.values.get(*tcol).is_some_and(|v| Self::value_matches_tenant(v, source_id)) {
                            continue;
                        }
                    }
                    let rid = t.row_id.unwrap_or(0);
                    if let Some(max_rid) = max_rid_ceiling {
                        if rid > max_rid {
                            continue;
                        }
                    }
                    if let Some((ref cur_tbl, cur_rid)) = resume_cursor {
                        if src_tbl == cur_tbl && rid <= cur_rid {
                            continue;
                        }
                    }
                    pending_rows.push((idx, rid, t));
                }
            }

            total_changes = prior_replicated.saturating_add(pending_rows.len() as u64);
            let _ = self.record_replication_progress(source_id, target_id, prior_replicated, total_changes);

            for (step, (map_idx, rid, tuple)) in pending_rows.into_iter().enumerate() {
                if let Some(status) = self.get_migration_status(source_id, target_id) {
                    match status.migration_state {
                        MigrationState::Paused => {
                            if let Some(vec) = self.replication_targets.write().get_mut(&source_id) {
                                if let Some(t) = vec.iter_mut().find(|t| t.target_tenant_id == target_id) {
                                    t.changes_replicated = copied;
                                    t.total_changes = total_changes.max(copied);
                                }
                            }
                            self.persist_migration_target(source_id, target_id);
                            return Ok(());
                        }
                        MigrationState::Failed(msg) => return Err(msg),
                        _ => {}
                    }
                }
                let Some((src_tbl, tgt_tbl, _, src_schema, tgt_schema, src_tcol, tgt_tcol)) =
                    mappings.get(map_idx)
                else {
                    continue;
                };
                let out_vals = Self::map_migration_row_values(
                    src_schema,
                    tgt_schema,
                    &tuple.values,
                    *src_tcol,
                    *tgt_tcol,
                    target_id,
                );
                {
                    let _guard = MigrationApplyGuard::enter();
                    if let Err(e) = storage.insert_tuple(tgt_tbl, crate::Tuple::new(out_vals)) {
                        let msg = format!("migration insert into '{tgt_tbl}' failed: {e}");
                        let _ = self.update_migration_state(source_id, target_id, MigrationState::Failed(msg.clone()));
                        return Err(msg);
                    }
                }
                copied += 1;
                self.migration_resume_cursors
                    .write()
                    .insert((source_id, target_id), (src_tbl.clone(), rid));
                if step % 64 == 63 {
                    let _ = self.record_replication_progress(source_id, target_id, copied, total_changes);
                }
            }
            self.migration_snapshot_complete
                .write()
                .insert((source_id, target_id), true);
            self.migration_resume_cursors
                .write()
                .remove(&(source_id, target_id));
            let _ = self.record_replication_progress(source_id, target_id, copied, total_changes);
        }

        // Phase 2: Replicating (drain post-snapshot N-W03 CDC tail events).
        let _ = self.update_migration_state(source_id, target_id, MigrationState::Replicating);
        let tail_events: Vec<ChangeEvent> = self
            .cdc_logs
            .read()
            .get(&source_id)
            .map(|l| {
                l.changes
                    .iter()
                    .filter(|ev| ev.event_id > applied_cdc_high_water)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        for ev in tail_events {
            if let Some(status) = self.get_migration_status(source_id, target_id) {
                match status.migration_state {
                    MigrationState::Paused => {
                        if let Some(vec) = self.replication_targets.write().get_mut(&source_id) {
                            if let Some(t) = vec.iter_mut().find(|t| t.target_tenant_id == target_id) {
                                t.changes_replicated = copied;
                                t.total_changes = total_changes.max(copied);
                            }
                        }
                        self.persist_migration_target(source_id, target_id);
                        return Ok(());
                    }
                    MigrationState::Failed(msg) => return Err(msg),
                    _ => {}
                }
            }
            Self::apply_cdc_tail_event(storage, &mappings, source_id, target_id, &ev, &mut copied);
            applied_cdc_high_water = applied_cdc_high_water.max(ev.event_id);
            self.migration_cdc_high_water
                .write()
                .insert((source_id, target_id), applied_cdc_high_water);
        }

        // Cutover fence: reject/serialize concurrent writes across final CDC tail drain,
        // SHA-256 checksum verification, and atomic cutover to `Completed`.
        let _cutover_fence =
            CutoverFenceGuard::enter_with_shared(self, source_id, schema_fenced_tables, shared_fenced_tables);
        let _cutover_locks = if !src_tables.is_empty() {
            Some(
                storage
                    .lock_tables_exclusive(
                        crate::storage::table_locks::MAIN_LEVEL,
                        &src_tables,
                        "tenant migration cutover",
                    )
                    .map_err(|e| format!("failed to acquire cutover lock: {e}"))?,
            )
        } else {
            None
        };

        let final_tail: Vec<ChangeEvent> = self
            .cdc_logs
            .read()
            .get(&source_id)
            .map(|l| {
                l.changes
                    .iter()
                    .filter(|ev| ev.event_id > applied_cdc_high_water)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        for ev in final_tail {
            Self::apply_cdc_tail_event(storage, &mappings, source_id, target_id, &ev, &mut copied);
            applied_cdc_high_water = applied_cdc_high_water.max(ev.event_id);
            self.migration_cdc_high_water
                .write()
                .insert((source_id, target_id), applied_cdc_high_water);
        }

        {
            let mut targets = self.replication_targets.write();
            if let Some(vec) = targets.get_mut(&source_id) {
                if let Some(t) = vec.iter_mut().find(|t| t.target_tenant_id == target_id) {
                    t.changes_replicated = copied;
                    t.total_changes = total_changes.max(copied);
                    t.last_lsn = Some(snapshot_lsn.max(storage.current_wal_lsn()));
                }
            }
        }

        // Phase 3: Verifying (deterministic row-content digest under cutover fence).
        let _ = self.update_migration_state(source_id, target_id, MigrationState::Verifying);
        let src_spec: Vec<(String, String, crate::Schema, Option<usize>)> = mappings
            .iter()
            .map(|(src_tbl, _, logical, src_schema, _, src_tcol, _)| {
                (logical.clone(), src_tbl.clone(), src_schema.clone(), *src_tcol)
            })
            .collect();
        let tgt_spec: Vec<(String, String, crate::Schema, Option<usize>)> = mappings
            .iter()
            .map(|(_, tgt_tbl, logical, _, tgt_schema, _, tgt_tcol)| {
                (logical.clone(), tgt_tbl.clone(), tgt_schema.clone(), *tgt_tcol)
            })
            .collect();
        let src_digest = Self::compute_migration_digest(storage, &src_spec, Some(source_id))?;
        let tgt_digest = Self::compute_migration_digest(storage, &tgt_spec, Some(target_id))?;
        self.set_migration_checksums(source_id, target_id, src_digest.clone(), tgt_digest.clone())?;
        if src_digest != tgt_digest {
            let msg = format!("Verification checksum mismatch ({src_digest} != {tgt_digest})");
            let _ = self.update_migration_state(source_id, target_id, MigrationState::Failed(msg.clone()));
            return Err(msg);
        }

        // Phase 4: Atomic cutover to Completed.
        self.migration_resume_cursors
            .write()
            .remove(&(source_id, target_id));
        self.migration_cdc_high_water
            .write()
            .remove(&(source_id, target_id));
        self.migration_snapshot_max_row_ids
            .write()
            .remove(&(source_id, target_id));
        self.migration_snapshot_complete
            .write()
            .remove(&(source_id, target_id));
        self.update_migration_state(source_id, target_id, MigrationState::Completed)?;
        Ok(())
    }

    /// Update migration state
    pub fn update_migration_state(
        &self,
        source_tenant_id: TenantId,
        target_tenant_id: TenantId,
        state: MigrationState,
    ) -> Result<(), String> {
        let res = {
            let mut targets = self.replication_targets.write();
            if let Some(replication_vec) = targets.get_mut(&source_tenant_id) {
                if let Some(target) = replication_vec
                    .iter_mut()
                    .find(|t| t.target_tenant_id == target_tenant_id)
                {
                    target.migration_state = state;
                    if matches!(
                        target.migration_state,
                        MigrationState::Completed | MigrationState::Failed(_)
                    ) {
                        target.completed_at = Some(chrono::Utc::now().to_rfc3339());
                    }
                    Ok(())
                } else {
                    Err(format!("Migration target {} not found", target_tenant_id))
                }
            } else {
                Err(format!("No migrations found for source tenant {}", source_tenant_id))
            }
        };
        if res.is_ok() {
            self.refresh_active_migrating_schema_tenants();
            self.persist_migration_target(source_tenant_id, target_tenant_id);
        }
        res
    }

    /// Record progress on migration
    pub fn record_replication_progress(
        &self,
        source_tenant_id: TenantId,
        target_tenant_id: TenantId,
        changes_replicated: u64,
        total_changes: u64,
    ) -> Result<(), String> {
        let res = {
            let mut targets = self.replication_targets.write();
            if let Some(replication_vec) = targets.get_mut(&source_tenant_id) {
                if let Some(target) = replication_vec
                    .iter_mut()
                    .find(|t| t.target_tenant_id == target_tenant_id)
                {
                    target.changes_replicated = changes_replicated;
                    target.total_changes = total_changes;
                    Ok(())
                } else {
                    Err(format!("Migration target {} not found", target_tenant_id))
                }
            } else {
                Err(format!("No migrations found for source tenant {}", source_tenant_id))
            }
        };
        if res.is_ok() {
            self.refresh_active_migrating_schema_tenants();
            self.persist_migration_target(source_tenant_id, target_tenant_id);
        }
        res
    }

    /// Set consistency checksums for migration verification
    pub fn set_migration_checksums(
        &self,
        source_tenant_id: TenantId,
        target_tenant_id: TenantId,
        source_checksum: String,
        target_checksum: String,
    ) -> Result<(), String> {
        let res = {
            let mut targets = self.replication_targets.write();
            if let Some(replication_vec) = targets.get_mut(&source_tenant_id) {
                if let Some(target) = replication_vec
                    .iter_mut()
                    .find(|t| t.target_tenant_id == target_tenant_id)
                {
                    target.source_checksum = Some(source_checksum);
                    target.target_checksum = Some(target_checksum);
                    Ok(())
                } else {
                    Err(format!("Migration target {} not found", target_tenant_id))
                }
            } else {
                Err(format!("No migrations found for source tenant {}", source_tenant_id))
            }
        };
        if res.is_ok() {
            self.refresh_active_migrating_schema_tenants();
            self.persist_migration_target(source_tenant_id, target_tenant_id);
        }
        res
    }

    /// Get migration status for a replication target
    pub fn get_migration_status(
        &self,
        source_tenant_id: TenantId,
        target_tenant_id: TenantId,
    ) -> Option<ReplicationTarget> {
        self.replication_targets
            .read()
            .get(&source_tenant_id)
            .and_then(|targets| targets.iter().find(|t| t.target_tenant_id == target_tenant_id).cloned())
    }

    /// Get all active migrations for a source tenant
    pub fn get_active_migrations(&self, source_tenant_id: TenantId) -> Vec<ReplicationTarget> {
        self.replication_targets
            .read()
            .get(&source_tenant_id)
            .map(|targets| {
                targets
                    .iter()
                    .filter(|t| !matches!(t.migration_state, MigrationState::Completed | MigrationState::Failed(_)))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Pause migration
    pub fn pause_migration(&self, source_tenant_id: TenantId, target_tenant_id: TenantId) -> Result<(), String> {
        self.update_migration_state(source_tenant_id, target_tenant_id, MigrationState::Paused)
    }

    /// Resume migration (when storage is attached, resumes from persisted cursor)
    pub fn resume_migration(&self, source_tenant_id: TenantId, target_tenant_id: TenantId) -> Result<(), String> {
        self.update_migration_state(source_tenant_id, target_tenant_id, MigrationState::Replicating)?;
        if let Some(storage) = self.rls.storage() {
            self.execute_migration_internal(&storage, source_tenant_id, target_tenant_id, true)?;
        }
        Ok(())
    }

    /// Verify migration consistency (checksums match)
    pub fn verify_migration_consistency(
        &self,
        source_tenant_id: TenantId,
        target_tenant_id: TenantId,
    ) -> Result<bool, String> {
        if let Some(migration) = self.get_migration_status(source_tenant_id, target_tenant_id) {
            match (&migration.source_checksum, &migration.target_checksum) {
                (Some(src), Some(tgt)) => Ok(src == tgt),
                _ => Err("Checksums not set for migration".to_string()),
            }
        } else {
            Err(format!("Migration target {} not found", target_tenant_id))
        }
    }

    /// Rollback migration (undo replication)
    pub fn rollback_migration(&self, source_tenant_id: TenantId, target_tenant_id: TenantId) -> Result<(), String> {
        self.migration_resume_cursors
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.migration_cdc_high_water
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.migration_snapshot_max_row_ids
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.migration_snapshot_complete
            .write()
            .remove(&(source_tenant_id, target_tenant_id));
        self.update_migration_state(
            source_tenant_id,
            target_tenant_id,
            MigrationState::Failed("Rolled back by user".to_string()),
        )
    }

    /// Delete a tenant (removes from registry and cleans up associated data)
    pub fn delete_tenant(&self, tenant_id: TenantId) -> Result<(), String> {
        // Remove from tenant registry
        if self.tenants.write().remove(&tenant_id).is_none() {
            return Err(format!("Tenant {} not found", tenant_id));
        }

        if let Err(e) = self.rls.delete_tenant(&tenant_id.to_string()) {
            tracing::error!("tenant {tenant_id} was removed but its stored record was not: {e}");
        }
        let _ = self.rls.delete_tcdc_tenant(&tenant_id.to_string());
        let _ = self.rls.delete_migrations_for_tenant(&tenant_id.to_string());

        // Clean up quota tracking
        self.quota_tracking.write().remove(&tenant_id);

        // Clean up CDC logs
        self.cdc_logs.write().remove(&tenant_id);

        // Clean up replication targets
        self.replication_targets.write().remove(&tenant_id);
        self.migration_resume_cursors
            .write()
            .retain(|(src, tgt), _| *src != tenant_id && *tgt != tenant_id);
        self.migration_cdc_high_water
            .write()
            .retain(|(src, tgt), _| *src != tenant_id && *tgt != tenant_id);
        self.migration_snapshot_max_row_ids
            .write()
            .retain(|(src, tgt), _| *src != tenant_id && *tgt != tenant_id);
        self.migration_snapshot_complete
            .write()
            .retain(|(src, tgt), _| *src != tenant_id && *tgt != tenant_id);
        self.refresh_active_migrating_schema_tenants();

        // Clean up RLS policies for this tenant (if they're tenant-specific)
        // Note: RLS policies are per-table, not per-tenant, so we keep them
        // This is intentional as tables may be shared across tenants

        Ok(())
    }
}

impl Default for TenantManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    // ============================================================================
    // Tenant Registration Tests
    // ============================================================================

    #[test]
    fn test_register_tenant_basic() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("TestTenant".to_string(), IsolationMode::SharedSchema);

        assert_eq!(tenant.name, "TestTenant");
        assert_eq!(tenant.isolation_mode, IsolationMode::SharedSchema);
        assert!(tenant.rls_enabled);
    }

    #[test]
    fn test_register_multiple_tenants() {
        let manager = TenantManager::new();

        let tenant1 = manager.register_tenant("Tenant1".to_string(), IsolationMode::SharedSchema);
        let tenant2 = manager.register_tenant("Tenant2".to_string(), IsolationMode::DatabasePerTenant);

        assert_ne!(tenant1.id, tenant2.id);

        let tenants = manager.list_tenants();
        assert_eq!(tenants.len(), 2);
    }

    #[test]
    fn test_get_tenant_by_id() {
        let manager = TenantManager::new();
        let created = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        let retrieved = manager.get_tenant(created.id);
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().name, "Test");
    }

    #[test]
    fn test_get_nonexistent_tenant() {
        let manager = TenantManager::new();
        let fake_id = Uuid::new_v4();

        let result = manager.get_tenant(fake_id);
        assert!(result.is_none());
    }

    #[test]
    fn test_delete_tenant() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("ToDelete".to_string(), IsolationMode::SharedSchema);

        // Verify tenant exists
        assert!(manager.get_tenant(tenant.id).is_some());

        // Delete tenant
        let result = manager.delete_tenant(tenant.id);
        assert!(result.is_ok());

        // Verify tenant is gone
        assert!(manager.get_tenant(tenant.id).is_none());
    }

    #[test]
    fn test_delete_nonexistent_tenant() {
        let manager = TenantManager::new();
        let fake_id = Uuid::new_v4();

        let result = manager.delete_tenant(fake_id);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("not found"));
    }

    // ============================================================================
    // Isolation Mode Tests
    // ============================================================================

    #[test]
    fn test_shared_schema_enables_rls() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        assert!(tenant.rls_enabled);
    }

    #[test]
    fn test_db_per_tenant_disables_rls() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::DatabasePerTenant);

        assert!(!tenant.rls_enabled);
    }

    #[test]
    fn test_schema_per_tenant_disables_rls() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SchemaPerTenant);

        assert!(!tenant.rls_enabled);
    }

    // ============================================================================
    // Context Management Tests
    // ============================================================================

    #[test]
    fn test_set_and_get_context() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        let context = TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec!["admin".to_string()],
            isolation_mode: IsolationMode::SharedSchema,
        };

        manager.set_current_context(context.clone());

        let retrieved = manager.get_current_context();
        assert!(retrieved.is_some());

        let ctx = retrieved.unwrap();
        assert_eq!(ctx.tenant_id, tenant.id);
        assert_eq!(ctx.user_id, "user1");
    }

    #[test]
    fn test_clear_context() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        assert!(manager.get_current_context().is_some());

        manager.clear_current_context();

        assert!(manager.get_current_context().is_none());
    }

    // ============================================================================
    // RLS Policy Tests
    // ============================================================================

    #[test]
    fn test_create_rls_policy() {
        let manager = TenantManager::new();

        manager.create_rls_policy(
            "users".to_string(),
            "tenant_isolation".to_string(),
            "Isolate users by tenant".to_string(),
            RLSCommand::Select,
            "tenant_id = current_tenant_id()".to_string(),
            None,
        );

        let policies = manager.get_rls_policies("users");
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0].name, "tenant_isolation");
    }

    #[test]
    fn test_multiple_policies_per_table() {
        let manager = TenantManager::new();

        manager.create_rls_policy(
            "orders".to_string(),
            "policy1".to_string(),
            "Policy 1".to_string(),
            RLSCommand::Select,
            "expr1".to_string(),
            None,
        );

        manager.create_rls_policy(
            "orders".to_string(),
            "policy2".to_string(),
            "Policy 2".to_string(),
            RLSCommand::Update,
            "expr2".to_string(),
            None,
        );

        let policies = manager.get_rls_policies("orders");
        assert_eq!(policies.len(), 2);
    }

    #[test]
    fn test_rls_policy_with_check_expression() {
        let manager = TenantManager::new();

        manager.create_rls_policy(
            "orders".to_string(),
            "insert_check".to_string(),
            "Check on insert".to_string(),
            RLSCommand::Insert,
            "tenant_id = current_tenant()".to_string(),
            Some("tenant_id = current_tenant()".to_string()),
        );

        let policies = manager.get_rls_policies("orders");
        assert!(policies[0].with_check_expr.is_some());
    }

    /// PG rule: multiple permissive policies OR together. The old body returned
    /// `applicable_policies.first()` and dropped the rest (ROADMAP_V5 §1.1).
    #[test]
    fn test_get_rls_conditions_combines_policies_with_or() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        // An `ALL` policy plus an UPDATE-specific one: both apply to UPDATE.
        manager.create_rls_policy(
            "orders".to_string(),
            "all_policy".to_string(),
            "desc".to_string(),
            RLSCommand::All,
            "owner = 'alice'".to_string(),
            None,
        );
        manager.create_rls_policy(
            "orders".to_string(),
            "update_policy".to_string(),
            "desc".to_string(),
            RLSCommand::Update,
            "owner = 'bob'".to_string(),
            Some("owner = 'carol'".to_string()),
        );

        manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        let (using_expr, with_check) = manager
            .get_rls_conditions("orders", "UPDATE")
            .expect("both policies apply to UPDATE");

        assert!(
            using_expr.contains("alice"),
            "USING must keep the ALL policy: {using_expr}"
        );
        assert!(
            using_expr.contains("bob"),
            "USING must keep the UPDATE policy: {using_expr}"
        );
        assert!(using_expr.contains(" OR "), "USING must OR-combine: {using_expr}");

        let with_check = with_check.expect("UPDATE has a WITH CHECK");
        // Per-policy fallback happens BEFORE the OR: the ALL policy contributes
        // its own USING (`alice`), the UPDATE policy its explicit check (`carol`).
        assert!(
            with_check.contains("alice"),
            "check-less policy must fall back to its USING: {with_check}"
        );
        assert!(
            with_check.contains("carol"),
            "explicit WITH CHECK must be kept: {with_check}"
        );
        assert!(
            !with_check.contains("bob"),
            "the UPDATE policy declared a WITH CHECK, so its USING must not be used: {with_check}"
        );
    }

    /// PG rule: a policy with no `WITH CHECK` reuses its own `USING` as the check.
    /// The old body returned `with_check_expr.clone()` verbatim, so `None` stayed
    /// `None` and the new row was never validated at all.
    #[test]
    fn test_get_rls_conditions_with_check_falls_back_to_using() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.create_rls_policy(
            "orders".to_string(),
            "no_check".to_string(),
            "desc".to_string(),
            RLSCommand::All,
            "owner = 'alice'".to_string(),
            None,
        );

        manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        let (using_expr, with_check) = manager
            .get_rls_conditions("orders", "INSERT")
            .expect("the ALL policy applies to INSERT");
        assert_eq!(
            with_check.as_deref(),
            Some(using_expr.as_str()),
            "a policy with no WITH CHECK must reuse its USING"
        );
    }

    #[test]
    fn test_should_apply_rls_no_context() {
        let manager = TenantManager::new();

        let should_apply = manager.should_apply_rls("users", "SELECT");
        assert!(!should_apply);
    }

    #[test]
    fn test_should_apply_rls_with_policy() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.create_rls_policy(
            "users".to_string(),
            "policy".to_string(),
            "desc".to_string(),
            RLSCommand::Select,
            "expr".to_string(),
            None,
        );

        manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        assert!(manager.should_apply_rls("users", "SELECT"));
    }

    #[test]
    fn test_rls_command_matching() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        // Create SELECT-only policy
        manager.create_rls_policy(
            "users".to_string(),
            "select_policy".to_string(),
            "desc".to_string(),
            RLSCommand::Select,
            "expr".to_string(),
            None,
        );

        manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        // Should apply to SELECT
        assert!(manager.should_apply_rls("users", "SELECT"));

        // Should NOT apply to UPDATE
        assert!(!manager.should_apply_rls("users", "UPDATE"));
    }

    #[test]
    fn test_rls_all_command() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        // Create ALL command policy
        manager.create_rls_policy(
            "users".to_string(),
            "all_policy".to_string(),
            "desc".to_string(),
            RLSCommand::All,
            "expr".to_string(),
            None,
        );

        manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "user1".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        // Should apply to all commands
        assert!(manager.should_apply_rls("users", "SELECT"));
        assert!(manager.should_apply_rls("users", "INSERT"));
        assert!(manager.should_apply_rls("users", "UPDATE"));
        assert!(manager.should_apply_rls("users", "DELETE"));
    }

    // ============================================================================
    // Quota Management Tests
    // ============================================================================

    #[test]
    fn test_connection_quota_enforcement() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager
            .update_resource_limits(
                tenant.id,
                ResourceLimits {
                    max_storage_bytes: 100_000_000,
                    max_connections: 2,
                    max_qps: 100,
                },
            )
            .unwrap();

        // Add connections up to limit
        assert!(manager.add_connection(tenant.id).is_ok());
        assert!(manager.add_connection(tenant.id).is_ok());

        // Exceed limit
        assert!(manager.add_connection(tenant.id).is_err());
    }

    #[test]
    fn test_storage_quota_enforcement() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager
            .update_resource_limits(
                tenant.id,
                ResourceLimits {
                    max_storage_bytes: 1000,
                    max_connections: 10,
                    max_qps: 100,
                },
            )
            .unwrap();

        // Within limit
        assert!(manager.update_storage_usage(tenant.id, 500).is_ok());

        // Exceed limit
        assert!(manager.update_storage_usage(tenant.id, 2000).is_err());
    }

    #[test]
    fn test_qps_quota_enforcement() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager
            .update_resource_limits(
                tenant.id,
                ResourceLimits {
                    max_storage_bytes: 100_000_000,
                    max_connections: 10,
                    max_qps: 3,
                },
            )
            .unwrap();

        // Record queries up to limit
        assert!(manager.record_query(tenant.id).is_ok());
        assert!(manager.record_query(tenant.id).is_ok());
        assert!(manager.record_query(tenant.id).is_ok());

        // Exceed limit
        assert!(manager.record_query(tenant.id).is_err());
    }

    #[test]
    fn test_qps_window_reset() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager
            .update_resource_limits(
                tenant.id,
                ResourceLimits {
                    max_storage_bytes: 100_000_000,
                    max_connections: 10,
                    max_qps: 2,
                },
            )
            .unwrap();

        // Hit limit
        manager.record_query(tenant.id).unwrap();
        manager.record_query(tenant.id).unwrap();
        assert!(manager.record_query(tenant.id).is_err());

        // Reset window
        manager.reset_qps_window(tenant.id).unwrap();

        // Should work again
        assert!(manager.record_query(tenant.id).is_ok());
    }

    #[test]
    fn test_remove_connection() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.add_connection(tenant.id).unwrap();
        manager.add_connection(tenant.id).unwrap();

        let tracking = manager.get_quota_tracking(tenant.id).unwrap();
        assert_eq!(tracking.active_connections, 2);

        manager.remove_connection(tenant.id).unwrap();

        let tracking = manager.get_quota_tracking(tenant.id).unwrap();
        assert_eq!(tracking.active_connections, 1);
    }

    #[test]
    fn test_quota_tracking_initialized() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        let tracking = manager.get_quota_tracking(tenant.id);
        assert!(tracking.is_some());

        let t = tracking.unwrap();
        assert_eq!(t.active_connections, 0);
        assert_eq!(t.storage_bytes_used, 0);
        assert_eq!(t.queries_this_window, 0);
    }

    // ============================================================================
    // CDC Tests
    // ============================================================================

    #[test]
    fn test_record_insert_event() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        let event_id = manager.record_change_event(
            ChangeType::Insert,
            "users".to_string(),
            "user_123".to_string(),
            None,
            Some(r#"{"name": "Alice"}"#.to_string()),
            tenant.id,
            Some(1),
        );

        assert!(event_id > 0);

        let log = manager.get_cdc_log(tenant.id);
        assert!(log.is_some());
        assert_eq!(log.unwrap().changes.len(), 1);
    }

    #[test]
    fn test_record_update_event() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.record_change_event(
            ChangeType::Update,
            "users".to_string(),
            "user_123".to_string(),
            Some(r#"{"name": "Alice"}"#.to_string()),
            Some(r#"{"name": "Alice Smith"}"#.to_string()),
            tenant.id,
            Some(2),
        );

        let changes = manager.get_recent_changes(tenant.id, 10);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].change_type, ChangeType::Update);
        assert!(changes[0].old_values.is_some());
        assert!(changes[0].new_values.is_some());
    }

    #[test]
    fn test_record_delete_event() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.record_change_event(
            ChangeType::Delete,
            "users".to_string(),
            "user_123".to_string(),
            Some(r#"{"name": "Alice"}"#.to_string()),
            None,
            tenant.id,
            Some(3),
        );

        let changes = manager.get_recent_changes(tenant.id, 10);
        assert_eq!(changes[0].change_type, ChangeType::Delete);
        assert!(changes[0].old_values.is_some());
        assert!(changes[0].new_values.is_none());
    }

    #[test]
    fn test_get_recent_changes_limit() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        // Record 10 events
        for i in 0..10 {
            manager.record_change_event(
                ChangeType::Insert,
                "users".to_string(),
                format!("user_{}", i),
                None,
                Some(format!(r#"{{"id": {}}}"#, i)),
                tenant.id,
                Some(i),
            );
        }

        // Get last 5
        let changes = manager.get_recent_changes(tenant.id, 5);
        assert_eq!(changes.len(), 5);

        // Verify they're the most recent (9, 8, 7, 6, 5)
        assert_eq!(changes[0].row_key, "user_9");
        assert_eq!(changes[4].row_key, "user_5");
    }

    #[test]
    fn test_clear_cdc_log() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        manager.record_change_event(
            ChangeType::Insert,
            "users".to_string(),
            "user_1".to_string(),
            None,
            Some(r#"{"id": 1}"#.to_string()),
            tenant.id,
            Some(1),
        );

        let log_before = manager.get_cdc_log(tenant.id).unwrap();
        assert_eq!(log_before.changes.len(), 1);

        manager.clear_cdc_log(tenant.id).unwrap();

        let log_after = manager.get_cdc_log(tenant.id).unwrap();
        assert_eq!(log_after.changes.len(), 0);
    }

    // ============================================================================
    // Migration Tests
    // ============================================================================

    #[test]
    fn test_start_migration() {
        let manager = TenantManager::new();
        let source = manager.register_tenant("Source".to_string(), IsolationMode::SharedSchema);
        let target = manager.register_tenant("Target".to_string(), IsolationMode::SharedSchema);

        let result = manager.start_migration(source.id, target.id);
        assert!(result.is_ok());

        let status = manager.get_migration_status(source.id, target.id);
        assert!(status.is_some());
        assert_eq!(status.unwrap().migration_state, MigrationState::Pending);
    }

    #[test]
    fn test_update_migration_state() {
        let manager = TenantManager::new();
        let source = manager.register_tenant("Source".to_string(), IsolationMode::SharedSchema);
        let target = manager.register_tenant("Target".to_string(), IsolationMode::SharedSchema);

        manager.start_migration(source.id, target.id).unwrap();

        manager
            .update_migration_state(source.id, target.id, MigrationState::Replicating)
            .unwrap();

        let status = manager.get_migration_status(source.id, target.id).unwrap();
        assert_eq!(status.migration_state, MigrationState::Replicating);
    }

    #[test]
    fn test_record_migration_progress() {
        let manager = TenantManager::new();
        let source = manager.register_tenant("Source".to_string(), IsolationMode::SharedSchema);
        let target = manager.register_tenant("Target".to_string(), IsolationMode::SharedSchema);

        manager.start_migration(source.id, target.id).unwrap();

        manager
            .record_replication_progress(source.id, target.id, 50, 100)
            .unwrap();

        let status = manager.get_migration_status(source.id, target.id).unwrap();
        assert_eq!(status.changes_replicated, 50);
        assert_eq!(status.total_changes, 100);
    }

    #[test]
    fn test_verify_migration_consistency() {
        let manager = TenantManager::new();
        let source = manager.register_tenant("Source".to_string(), IsolationMode::SharedSchema);
        let target = manager.register_tenant("Target".to_string(), IsolationMode::SharedSchema);

        manager.start_migration(source.id, target.id).unwrap();

        manager
            .set_migration_checksums(source.id, target.id, "abc123".to_string(), "abc123".to_string())
            .unwrap();

        let consistent = manager.verify_migration_consistency(source.id, target.id).unwrap();
        assert!(consistent);
    }

    #[test]
    fn test_pause_resume_migration() {
        let manager = TenantManager::new();
        let source = manager.register_tenant("Source".to_string(), IsolationMode::SharedSchema);
        let target = manager.register_tenant("Target".to_string(), IsolationMode::SharedSchema);

        manager.start_migration(source.id, target.id).unwrap();

        manager.pause_migration(source.id, target.id).unwrap();
        let status = manager.get_migration_status(source.id, target.id).unwrap();
        assert_eq!(status.migration_state, MigrationState::Paused);

        manager.resume_migration(source.id, target.id).unwrap();
        let status = manager.get_migration_status(source.id, target.id).unwrap();
        assert_eq!(status.migration_state, MigrationState::Replicating);
    }

    #[test]
    fn test_rollback_migration() {
        let manager = TenantManager::new();
        let source = manager.register_tenant("Source".to_string(), IsolationMode::SharedSchema);
        let target = manager.register_tenant("Target".to_string(), IsolationMode::SharedSchema);

        manager.start_migration(source.id, target.id).unwrap();
        manager.rollback_migration(source.id, target.id).unwrap();

        let status = manager.get_migration_status(source.id, target.id).unwrap();
        match status.migration_state {
            MigrationState::Failed(msg) => {
                assert!(msg.contains("Rolled back"));
            }
            _ => panic!("Expected Failed state"),
        }
    }

    // ============================================================================
    // Resource Limits Tests
    // ============================================================================

    #[test]
    fn test_update_resource_limits() {
        let manager = TenantManager::new();
        let tenant = manager.register_tenant("Test".to_string(), IsolationMode::SharedSchema);

        let new_limits = ResourceLimits {
            max_storage_bytes: 500_000_000,
            max_connections: 200,
            max_qps: 5000,
        };

        manager.update_resource_limits(tenant.id, new_limits.clone()).unwrap();

        let updated = manager.get_tenant(tenant.id).unwrap();
        assert_eq!(updated.limits.max_storage_bytes, 500_000_000);
        assert_eq!(updated.limits.max_connections, 200);
        assert_eq!(updated.limits.max_qps, 5000);
    }

    #[test]
    fn test_default_resource_limits() {
        let limits = ResourceLimits::default();

        assert_eq!(limits.max_storage_bytes, 100 * 1024 * 1024 * 1024); // 100 GB
        assert_eq!(limits.max_connections, 50);
        assert_eq!(limits.max_qps, 1000);
    }

    #[test]
    fn test_cutover_fence_guard_blocks_source_writes_and_allows_migration_apply() {
        let manager = TenantManager::new();
        let src = manager.register_tenant("fenced_src".to_string(), IsolationMode::SchemaPerTenant);
        let other = manager.register_tenant("other_tenant".to_string(), IsolationMode::SharedSchema);

        assert!(manager.check_write_fence_for_table("fenced_src.items").is_ok());
        {
            let _fence = CutoverFenceGuard::enter(&manager, src.id, vec!["fenced_src.items".to_string()]);
            assert!(manager.has_any_migration_fence());
            let table_err = manager.check_write_fence_for_table("fenced_src.items").unwrap_err();
            assert!(table_err.contains("write-fenced"), "{table_err}");

            // Active tenant context matching fenced tenant also rejects shared tables.
            manager.set_current_context(TenantContext {
                tenant_id: src.id,
                user_id: "u".to_string(),
                roles: Vec::new(),
                isolation_mode: IsolationMode::SharedSchema,
            });
            let tenant_err = manager.check_write_fence_for_table("shared_tbl").unwrap_err();
            assert!(tenant_err.contains("write-fenced"), "{tenant_err}");

            // MigrationApplyGuard allows internal migration writes to target tables.
            {
                let _apply = MigrationApplyGuard::enter();
                assert!(manager.check_write_fence_for_table("shared_tbl").is_ok());
                assert!(manager.check_write_fence_for_table("fenced_src.items").is_ok());
            }

            // Other tenants remain unfenced on shared tables.
            manager.set_current_context(TenantContext {
                tenant_id: other.id,
                user_id: "u2".to_string(),
                roles: Vec::new(),
                isolation_mode: IsolationMode::SharedSchema,
            });
            assert!(manager.check_write_fence_for_table("shared_tbl").is_ok());
            manager.clear_current_context();
        }
        assert!(!manager.has_any_migration_fence());
        assert!(manager.check_write_fence_for_table("fenced_src.items").is_ok());
    }

    #[test]
    fn test_cutover_fence_guard_blocks_fast_engine_and_sql_paths() {
        let db = crate::EmbeddedDatabase::new_in_memory().unwrap();
        let src = db
            .tenant_manager
            .register_tenant("fenced_fast".to_string(), IsolationMode::SchemaPerTenant);
        db.execute("CREATE SCHEMA IF NOT EXISTS fenced_fast").unwrap();
        db.execute("CREATE TABLE fenced_fast.items (id INT PRIMARY KEY, label TEXT)")
            .unwrap();
        db.execute("INSERT INTO fenced_fast.items VALUES (1, 'one')")
            .unwrap();

        let schema = db.storage.catalog().get_table_schema("fenced_fast.items").unwrap();
        let pk_key = crate::storage::art_manager::ArtIndexManager::encode_key(&[crate::Value::Int4(1)]);
        let row_id = db
            .storage
            .art_indexes()
            .pk_index_lookup("fenced_fast.items", &pk_key)
            .expect("pk row_id");
        let old_tuple = crate::Tuple::new(vec![crate::Value::Int4(1), crate::Value::String("one".into())]);

        {
            let _fence = CutoverFenceGuard::enter(
                &db.tenant_manager,
                src.id,
                vec!["fenced_fast.items".to_string()],
            );

            let e1 = db
                .storage
                .insert_tuple_fast(
                    "fenced_fast.items",
                    crate::Tuple::new(vec![crate::Value::Int4(2), crate::Value::String("two".into())]),
                    &schema,
                )
                .unwrap_err();
            assert!(e1.to_string().contains("write-fenced"), "{e1}");

            let e2 = db
                .storage
                .update_tuple_fast_no_index_locked_with_raw(
                    "fenced_fast.items",
                    row_id,
                    crate::Tuple::new(vec![crate::Value::Int4(1), crate::Value::String("upd".into())]),
                    &schema,
                    None,
                    None,
                )
                .unwrap_err();
            assert!(e2.to_string().contains("write-fenced"), "{e2}");

            let e3 = db
                .storage
                .delete_tuple_fast("fenced_fast.items", row_id, &old_tuple, &schema)
                .unwrap_err();
            assert!(e3.to_string().contains("write-fenced"), "{e3}");

            let e4 = db
                .storage
                .delete_tuple_fast_pk_only("fenced_fast.items", row_id, &pk_key, &crate::Value::Int4(1))
                .unwrap_err();
            assert!(e4.to_string().contains("write-fenced"), "{e4}");

            let e5 = db
                .execute_params(
                    "INSERT INTO fenced_fast.items VALUES ($1, $2)",
                    &[crate::Value::Int4(3), crate::Value::String("three".into())],
                )
                .unwrap_err();
            assert!(e5.to_string().contains("write-fenced"), "{e5}");

            let e6 = db
                .execute_params(
                    "UPDATE fenced_fast.items SET label = $1 WHERE id = $2",
                    &[crate::Value::String("upd2".into()), crate::Value::Int4(1)],
                )
                .unwrap_err();
            assert!(e6.to_string().contains("write-fenced"), "{e6}");
        }

        // Fence dropped -> writes succeed again.
        db.execute("INSERT INTO fenced_fast.items VALUES (4, 'four')")
            .unwrap();
    }

    #[test]
    fn test_cutover_fence_guard_shared_schema_uncontextualized_and_fast_paths() {
        let db = crate::EmbeddedDatabase::new_in_memory().unwrap();
        let src = db
            .tenant_manager
            .register_tenant("shared_fence_src".to_string(), IsolationMode::SharedSchema);
        let other = db
            .tenant_manager
            .register_tenant("shared_fence_other".to_string(), IsolationMode::SharedSchema);
        db.execute("CREATE TABLE events (id INT PRIMARY KEY, tenant_id TEXT, payload TEXT)")
            .unwrap();
        db.execute(&format!(
            "INSERT INTO events VALUES (1, '{}', 'one'), (2, '{}', 'two')",
            src.id, other.id
        ))
        .unwrap();

        let schema = db.storage.catalog().get_table_schema("events").unwrap();
        let pk_key = crate::storage::art_manager::ArtIndexManager::encode_key(&[crate::Value::Int4(1)]);
        let row_id = db
            .storage
            .art_indexes()
            .pk_index_lookup("events", &pk_key)
            .expect("pk row_id");
        let old_tuple = crate::Tuple::new(vec![
            crate::Value::Int4(1),
            crate::Value::String(src.id.to_string()),
            crate::Value::String("one".into()),
        ]);

        db.tenant_manager.clear_current_context();
        {
            let _fence = CutoverFenceGuard::enter_with_shared(
                &db.tenant_manager,
                src.id,
                Vec::new(),
                vec!["events".to_string()],
            );
            assert!(db.tenant_manager.has_any_migration_fence());
            let fence_err = db.tenant_manager.check_write_fence_for_table("events").unwrap_err();
            assert!(fence_err.contains("write-fenced"), "{fence_err}");

            let e1 = db
                .storage
                .insert_tuple_fast(
                    "events",
                    crate::Tuple::new(vec![
                        crate::Value::Int4(3),
                        crate::Value::String(src.id.to_string()),
                        crate::Value::String("three".into()),
                    ]),
                    &schema,
                )
                .unwrap_err();
            assert!(e1.to_string().contains("write-fenced"), "{e1}");

            let e2 = db
                .storage
                .update_tuple_fast_no_index_locked_with_raw(
                    "events",
                    row_id,
                    crate::Tuple::new(vec![
                        crate::Value::Int4(1),
                        crate::Value::String(src.id.to_string()),
                        crate::Value::String("upd".into()),
                    ]),
                    &schema,
                    None,
                    None,
                )
                .unwrap_err();
            assert!(e2.to_string().contains("write-fenced"), "{e2}");

            let e3 = db
                .storage
                .delete_tuple_fast("events", row_id, &old_tuple, &schema)
                .unwrap_err();
            assert!(e3.to_string().contains("write-fenced"), "{e3}");

            let e4 = db
                .storage
                .delete_tuple_fast_pk_only("events", row_id, &pk_key, &crate::Value::Int4(1))
                .unwrap_err();
            assert!(e4.to_string().contains("write-fenced"), "{e4}");

            let e5 = db
                .execute_params(
                    "INSERT INTO events VALUES ($1, $2, $3)",
                    &[
                        crate::Value::Int4(4),
                        crate::Value::String(src.id.to_string()),
                        crate::Value::String("four".into()),
                    ],
                )
                .unwrap_err();
            assert!(e5.to_string().contains("write-fenced"), "{e5}");

            let e6 = db
                .execute_params(
                    "UPDATE events SET payload = $1 WHERE id = $2",
                    &[crate::Value::String("upd2".into()), crate::Value::Int4(1)],
                )
                .unwrap_err();
            assert!(e6.to_string().contains("write-fenced"), "{e6}");

            let e7 = db
                .execute_params("DELETE FROM events WHERE id = $1", &[crate::Value::Int4(1)])
                .unwrap_err();
            assert!(e7.to_string().contains("write-fenced"), "{e7}");

            {
                let _apply = MigrationApplyGuard::enter();
                assert!(db.tenant_manager.check_write_fence_for_table("events").is_ok());
            }

            db.tenant_manager.set_current_context(TenantContext {
                tenant_id: other.id,
                user_id: "u_other".to_string(),
                roles: Vec::new(),
                isolation_mode: IsolationMode::SharedSchema,
            });
            assert!(db.tenant_manager.check_write_fence_for_table("events").is_ok());

            db.tenant_manager.set_current_context(TenantContext {
                tenant_id: src.id,
                user_id: "u_src".to_string(),
                roles: Vec::new(),
                isolation_mode: IsolationMode::SharedSchema,
            });
            let src_err = db.tenant_manager.check_write_fence_for_table("events").unwrap_err();
            assert!(src_err.contains("write-fenced"), "{src_err}");
            db.tenant_manager.clear_current_context();
        }

        assert!(!db.tenant_manager.has_any_migration_fence());
        db.execute(&format!("INSERT INTO events VALUES (5, '{}', 'five')", src.id))
            .unwrap();
    }

    #[test]
    fn test_execute_migration_internal_error_marks_failed_and_clears_active_tenants() {
        let db = crate::EmbeddedDatabase::new_in_memory().unwrap();
        let src = db
            .tenant_manager
            .register_tenant("err_src".to_string(), IsolationMode::SchemaPerTenant);
        let missing_tgt_id = Uuid::new_v4();
        {
            let mut targets = db.tenant_manager.replication_targets.write();
            targets.entry(src.id).or_default().push(ReplicationTarget {
                target_tenant_id: missing_tgt_id,
                source_tenant_id: src.id,
                migration_state: MigrationState::Pending,
                changes_replicated: 0,
                total_changes: 0,
                source_checksum: None,
                target_checksum: None,
                last_lsn: None,
                started_at: chrono::Utc::now().to_rfc3339(),
                completed_at: None,
            });
        }
        db.tenant_manager.refresh_active_migrating_schema_tenants();
        assert!(db.tenant_manager.has_active_migrating_schema_tenants());

        let err = db
            .tenant_manager
            .execute_migration_internal(&db.storage, src.id, missing_tgt_id, false)
            .unwrap_err();
        assert!(err.contains("Target tenant"), "{err}");

        let status = db
            .tenant_manager
            .get_migration_status(src.id, missing_tgt_id)
            .unwrap();
        assert!(
            matches!(status.migration_state, MigrationState::Failed(ref msg) if msg == &err),
            "expected Failed({err}), got {:?}",
            status.migration_state
        );
        assert!(
            !db.tenant_manager.has_active_migrating_schema_tenants(),
            "failed migration must clear active_migrating_schema_tenants"
        );
    }
}
