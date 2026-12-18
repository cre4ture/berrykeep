#![cfg(test)]

mod cli_latency_test;
mod cli_managed_rendezvous_latency_test;
mod client_sdk_test;
mod cluster_test;
mod config_app_test;
mod framework;
mod global_rendezvous_system_test;
mod host_retirement_test;
mod managed_cluster_test_support;
mod relay_security_e2e_test;
mod rendezvous_contact_failover_test;
mod s3_test;
mod shared_ca_test;
#[path = "web-ui-backend_test.rs"]
mod web_ui_backend_test;

#[cfg(windows)]
mod framework_win;

#[cfg(windows)]
mod cfapi_monitor_test;

#[cfg(windows)]
mod windows_cluster_workload_support;

#[cfg(windows)]
mod windows_cfapi_cluster_workload_support;

#[cfg(windows)]
mod windows_cfapi_cluster_workload_test;

#[cfg(windows)]
mod windows_folder_agent_cluster_workload_support;

#[cfg(windows)]
mod windows_folder_agent_cluster_workload_test;

#[cfg(target_os = "linux")]
#[path = "adapter-linux-fuse_test.rs"]
mod adapter_linux_fuse_test;

#[path = "folder_agent_test.rs"]
mod folder_agent_test;
