#![forbid(unsafe_code)]
//! Route definitions for the OADS catalog and Wave 1–3 endpoints (`/v1/*`).

use axum::{
    routing::{delete, get, post},
    Router,
};

use crate::api::{handlers::oads_handler, server::AppState};

pub fn mount_v1(router: Router<AppState>) -> Router<AppState> {
    router
        // Catalog
        .route("/oads/standards", get(oads_handler::get_standards))
        // N-L11 Tags
        .route("/tags", post(oads_handler::tag_create).get(oads_handler::tag_list))
        .route("/tags/:name", delete(oads_handler::tag_delete))
        // OADS-003 TrustTags
        .route("/trusttags/policies", post(oads_handler::tt_create_policy).get(oads_handler::tt_list_policies))
        .route("/trusttags/check", post(oads_handler::tt_check))
        .route("/trusttags/tag", post(oads_handler::tt_tag_row))
        .route("/trusttags/envelope", post(oads_handler::tt_envelope))
        // OADS-004 CtxQL
        .route("/context/compile", post(oads_handler::ctxql_compile))
        // OADS-005 OCB (.mind)
        .route("/mind/export", post(oads_handler::ocb_export))
        .route("/mind/hibernate", post(oads_handler::ocb_hibernate))
        .route("/mind/wake", post(oads_handler::ocb_wake))
        .route("/mind/archive", post(oads_handler::ocb_archive))
        .route("/mind/import", post(oads_handler::ocb_import))
        .route("/mind/:name", get(oads_handler::ocb_get))
        // OADS-006 PolySpec
        .route("/polyspec/validate", post(oads_handler::polyspec_validate))
        .route("/polyspec/validate-yaml", post(oads_handler::polyspec_validate_yaml))
        .route("/polyspec/stacks", get(oads_handler::polyspec_list))
        // OADS-007 ToolDDL
        .route("/toolddl/tools", post(oads_handler::toolddl_create).get(oads_handler::toolddl_list))
        .route("/toolddl/tools/:name", delete(oads_handler::toolddl_delete))
        .route("/toolddl/tools/:name/invoke", post(oads_handler::toolddl_invoke))
        .route("/toolddl/skills.md", get(oads_handler::toolddl_skills_md))
        .route("/tools", get(oads_handler::toolddl_list))
        // OADS-008 LiveBind
        .route("/livebind/bindings", post(oads_handler::livebind_create).get(oads_handler::livebind_list))
        .route("/livebind/bindings/:name/poll", post(oads_handler::livebind_poll))
        .route("/livebind/bindings/:name/events", get(oads_handler::livebind_events))
        // OADS-009 GhostBranch
        .route("/ghostbranch/branches", post(oads_handler::ghost_create).get(oads_handler::ghost_list))
        .route("/ghostbranch/branches/:name/query", post(oads_handler::ghost_query))
        .route("/ghostbranch/branches/:name/export", post(oads_handler::ghost_export))
        // OADS-010 AgentWASM
        .route("/agentwasm/functions", post(oads_handler::wasm_register).get(oads_handler::wasm_list))
        .route("/agentwasm/functions/:name/exec", post(oads_handler::wasm_exec))
        // OADS-011 SemCacheWire
        .route("/semcache/put", post(oads_handler::semcache_put))
        .route("/semcache/get", post(oads_handler::semcache_get))
        .route("/semcache/invalidate", post(oads_handler::semcache_invalidate))
        // OADS-012 ContractSQL
        .route("/contractsql/contracts", post(oads_handler::contract_create).get(oads_handler::contract_list))
        .route("/contractsql/validate", post(oads_handler::contract_validate))
        // OADS-013 DataLease
        .route("/datalease/leases", post(oads_handler::lease_create).get(oads_handler::lease_list))
        .route("/datalease/check", post(oads_handler::lease_check))
        .route("/datalease/leases/:id/execute", post(oads_handler::lease_execute))
        .route("/datalease/leases/:id/revoke", post(oads_handler::lease_revoke))
        // OADS-014 AWP
        .route("/awp/worlds", post(oads_handler::awp_create_world).get(oads_handler::awp_list_worlds))
        .route("/awp/worlds/:id/join", post(oads_handler::awp_join_world))
        .route("/awp/worlds/:id/hibernate", post(oads_handler::awp_hibernate_world))
        .route("/awp/worlds/:id/wake", post(oads_handler::awp_wake_world))
        .route(
            "/awp/worlds/:id/blackboard",
            post(oads_handler::awp_blackboard_post).get(oads_handler::awp_blackboard_get),
        )
        // OADS-015 KVSQL
        .route("/kvsql/blocks", post(oads_handler::kvsql_put))
        .route("/kvsql/blocks/:namespace/:prefix_hash", get(oads_handler::kvsql_list_prefix))
        .route(
            "/kvsql/blocks/:namespace/:prefix_hash/:layer_index",
            get(oads_handler::kvsql_get).delete(oads_handler::kvsql_delete),
        )
        // OADS-016 CausalTrace
        .route("/causaltrace/record", post(oads_handler::trace_record))
        .route("/causaltrace/verify", get(oads_handler::trace_verify))
        .route("/causaltrace", get(oads_handler::trace_list))
        .route("/causaltrace/:id/replay", post(oads_handler::trace_replay))
        .route("/causaltrace/:id", get(oads_handler::trace_get))
        // OADS-017 BudgetSQL
        .route("/budgetsql/evaluate", post(oads_handler::budget_evaluate))
        // OADS-018 SemanticSQL
        .route("/semanticsql/constraints", post(oads_handler::semconst_create).get(oads_handler::semconst_list))
        .route("/semanticsql/check", post(oads_handler::semconst_check))
        .route("/semanticsql/validate-row", post(oads_handler::semconst_validate_row))
        // OADS-019 MeshSync
        .route("/meshsync/deltas", post(oads_handler::mesh_post_delta).get(oads_handler::mesh_list_deltas))
        .route("/meshsync/export-branch", post(oads_handler::mesh_export_branch))
        // OADS-020 ShadowCut
        .route("/shadowcut/cuts", post(oads_handler::shadow_create).get(oads_handler::shadow_list))
        .route("/shadowcut/cuts/:id/compare", post(oads_handler::shadow_compare))
        .route("/shadowcut/cuts/:id/promote", post(oads_handler::shadow_promote))
}
