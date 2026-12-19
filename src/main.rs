//! Command line entry point for the storage platform components.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Arg, ArgAction, ArgMatches, Command};
use kubernetes_storage::agent::service::{AgentService, serve_agent};
use kubernetes_storage::cli::autopilot::{ExecuteOptions, render_overview, render_rules};
use kubernetes_storage::controlplane::api::ControlApi;
use kubernetes_storage::controlplane::server::{ControlPlaneService, serve_controlplane};
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig, GrpcControlClient};
use kubernetes_storage::core::config::{AppConfig, DataPath};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::csi::node::GrpcLeaseValidator;
use kubernetes_storage::csi::{
    CsiController, CsiIdentity, CsiNode, LinuxMountBackend, MountBackend,
    serve_csi_controller_with_shutdown, serve_csi_with_shutdown,
};
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::nbd::{
    BlockExporter, GrpcRouteSource, LinuxNbdDeviceBackend, NbdExporter, NbdExporterConfig,
    RouteCache,
};
use kubernetes_storage::observability::http::{HttpProvider, names};
use kubernetes_storage::observability::{HealthState, Metrics};
use kubernetes_storage::operator::Operator;
use kubernetes_storage::proto::ksp::control_plane_client::ControlPlaneClient;
use kubernetes_storage::proto::ksp::{HeartbeatRequest, RegisterNodeRequest, ReplicaHealth};
use kubernetes_storage::replication::{GrpcLeaseProvider, LeaseProvider};
use kubernetes_storage::storage::discovery::Inventory;
use kubernetes_storage::storage::filesystem::MountInfoScanner;

type DynError = Box<dyn std::error::Error + Send + Sync>;

fn main() -> Result<(), DynError> {
    let matches = Command::new("ksp")
        .version(kubernetes_storage::VERSION)
        .about("Kubernetes distributed storage platform")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(Command::new("version"))
        .subcommand(Command::new("discover"))
        .subcommand(config_command("agent"))
        .subcommand(config_command("controller"))
        .subcommand(
            config_command("csi")
                .arg(Arg::new("socket").long("socket").value_name("PATH"))
                .arg(
                    Arg::new("controller-only")
                        .long("controller-only")
                        .action(ArgAction::SetTrue),
                ),
        )
        .subcommand(
            config_command("operator").arg(
                Arg::new("namespace")
                    .long("namespace")
                    .default_value("default"),
            ),
        )
        .subcommand(cli_command("status").arg(json_flag()))
        .subcommand(
            cli_command("metrics")
                .arg(Arg::new("metric").long("metric").value_name("NAME"))
                .arg(
                    Arg::new("resource-type")
                        .long("resource-type")
                        .value_name("TYPE"),
                )
                .arg(Arg::new("resource-id").long("resource-id").value_name("ID"))
                .arg(Arg::new("node").long("node").value_name("NODE"))
                .arg(
                    Arg::new("node-metrics")
                        .long("node-metrics")
                        .value_name("NODE"),
                )
                .arg(json_flag()),
        )
        .subcommand(
            cli_command("autopilot")
                .arg(
                    Arg::new("limit")
                        .long("limit")
                        .value_name("N")
                        .default_value("20"),
                )
                .arg(json_flag())
                .subcommand(
                    Command::new("rules")
                        .arg(Arg::new("endpoint").long("endpoint").value_name("ADDR"))
                        .arg(Arg::new("token").long("token").value_name("TOKEN"))
                        .arg(json_flag()),
                )
                .subcommand(
                    Command::new("history")
                        .arg(Arg::new("endpoint").long("endpoint").value_name("ADDR"))
                        .arg(Arg::new("token").long("token").value_name("TOKEN"))
                        .arg(
                            Arg::new("limit")
                                .long("limit")
                                .value_name("N")
                                .default_value("20"),
                        )
                        .arg(Arg::new("rule").long("rule").value_name("NAME"))
                        .arg(json_flag()),
                )
                .subcommand(
                    Command::new("execute")
                        .arg(Arg::new("endpoint").long("endpoint").value_name("ADDR"))
                        .arg(Arg::new("token").long("token").value_name("TOKEN"))
                        .arg(
                            Arg::new("action")
                                .long("action")
                                .value_name("TYPE")
                                .required(true),
                        )
                        .arg(
                            Arg::new("target-type")
                                .long("target-type")
                                .value_name("TYPE")
                                .required(true),
                        )
                        .arg(
                            Arg::new("target-id")
                                .long("target-id")
                                .value_name("ID")
                                .required(true),
                        )
                        .arg(Arg::new("rule").long("rule").value_name("NAME"))
                        .arg(Arg::new("action-id").long("action-id").value_name("ID"))
                        .arg(
                            Arg::new("param")
                                .long("param")
                                .value_name("KEY=VALUE")
                                .action(ArgAction::Append),
                        )
                        .arg(
                            Arg::new("dry-run")
                                .long("dry-run")
                                .action(ArgAction::SetTrue),
                        )
                        .arg(
                            Arg::new("approval-required")
                                .long("approval-required")
                                .action(ArgAction::SetTrue),
                        )
                        .arg(
                            Arg::new("approved")
                                .long("approved")
                                .action(ArgAction::SetTrue),
                        )
                        .arg(json_flag()),
                ),
        )
        .get_matches();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        match matches.subcommand() {
            Some(("version", _)) => {
                println!("kubernetes-storage {}", kubernetes_storage::VERSION);
                Ok(())
            }
            Some(("discover", _)) => run_discover(),
            Some(("agent", sub)) => run_agent(sub).await,
            Some(("controller", sub)) => run_controller(sub).await,
            Some(("csi", sub)) => run_csi(sub).await,
            Some(("operator", sub)) => run_operator(sub).await,
            Some(("status", sub)) => run_status_command(sub).await,
            Some(("metrics", sub)) => run_metrics_command(sub).await,
            Some(("autopilot", sub)) => run_autopilot_command(sub).await,
            _ => Ok(()),
        }
    })
}

fn json_flag() -> Arg {
    Arg::new("json").long("json").action(ArgAction::SetTrue)
}

fn cli_command(name: &'static str) -> Command {
    Command::new(name)
        .arg(Arg::new("endpoint").long("endpoint").value_name("ADDR"))
        .arg(Arg::new("token").long("token").value_name("TOKEN"))
}

fn cli_matches<'a>(matches: &'a ArgMatches, sub: Option<&'a ArgMatches>) -> &'a ArgMatches {
    sub.unwrap_or(matches)
}

fn cli_client(matches: &ArgMatches) -> GrpcControlClient {
    let endpoint = matches
        .get_one::<String>("endpoint")
        .cloned()
        .or_else(|| std::env::var("KSP_CONTROL_PLANE_ENDPOINT").ok())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "127.0.0.1:7000".to_string());
    let token = matches
        .get_one::<String>("token")
        .cloned()
        .or_else(|| std::env::var("KSP_AUTH_TOKEN").ok())
        .filter(|value| !value.is_empty());
    GrpcControlClient::new(normalize_endpoint(&endpoint), token)
}

fn print_output<T: std::fmt::Display>(output: T) -> Result<(), DynError> {
    print!("{output}");
    Ok(())
}

async fn run_status_command(matches: &ArgMatches) -> Result<(), DynError> {
    let client = cli_client(matches);
    let json = matches.get_flag("json");
    let output = kubernetes_storage::cli::status::render_status(&client, json).await?;
    print_output(output)
}

async fn run_metrics_command(matches: &ArgMatches) -> Result<(), DynError> {
    let client = cli_client(matches);
    let options = kubernetes_storage::cli::metrics::MetricsOptions {
        metric: matches.get_one::<String>("metric").cloned(),
        resource_type: matches.get_one::<String>("resource-type").cloned(),
        resource_id: matches.get_one::<String>("resource-id").cloned(),
        node_name: matches.get_one::<String>("node").cloned(),
        node_metrics: matches.get_one::<String>("node-metrics").cloned(),
        json: matches.get_flag("json"),
    };
    let output = kubernetes_storage::cli::metrics::render_metrics(&client, &options).await?;
    print_output(output)
}

async fn run_autopilot_command(matches: &ArgMatches) -> Result<(), DynError> {
    let sub = matches.subcommand();
    let active = cli_matches(matches, sub.map(|(_, sub_matches)| sub_matches));
    let client = cli_client(active);
    let output = match sub {
        Some(("rules", _)) => render_rules(&client, active.get_flag("json")).await?,
        Some(("history", _)) => {
            let limit: u32 = active
                .get_one::<String>("limit")
                .and_then(|value| value.parse().ok())
                .unwrap_or(20);
            let rule = active.get_one::<String>("rule").map(String::as_str);
            kubernetes_storage::cli::autopilot::render_history(
                &client,
                limit,
                rule,
                active.get_flag("json"),
            )
            .await?
        }
        Some(("execute", _)) => {
            let params: Vec<String> = active
                .get_many::<String>("param")
                .map(|values| values.cloned().collect())
                .unwrap_or_default();
            let options = ExecuteOptions {
                action_id: active.get_one::<String>("action-id").cloned(),
                action_type: active
                    .get_one::<String>("action")
                    .cloned()
                    .unwrap_or_default(),
                target_type: active
                    .get_one::<String>("target-type")
                    .cloned()
                    .unwrap_or_default(),
                target_id: active
                    .get_one::<String>("target-id")
                    .cloned()
                    .unwrap_or_default(),
                rule_name: active.get_one::<String>("rule").cloned(),
                parameters: kubernetes_storage::cli::parse_parameters(&params)?,
                dry_run: active.get_flag("dry-run"),
                approval_required: active.get_flag("approval-required"),
                approved: active.get_flag("approved"),
                json: active.get_flag("json"),
            };
            kubernetes_storage::cli::autopilot::execute_action(&client, &options).await?
        }
        _ => {
            let limit: u32 = active
                .get_one::<String>("limit")
                .and_then(|value| value.parse().ok())
                .unwrap_or(20);
            render_overview(&client, limit, active.get_flag("json")).await?
        }
    };
    print_output(output)
}

fn config_command(name: &'static str) -> Command {
    Command::new(name)
        .arg(Arg::new("config").long("config").value_name("PATH"))
        .arg(
            Arg::new("metrics-bind")
                .long("metrics-bind")
                .value_name("ADDR"),
        )
}

fn config_from(matches: &ArgMatches) -> Result<AppConfig, AppError> {
    let path = matches.get_one::<String>("config").map(String::as_str);
    AppConfig::load(path)
}

fn override_metrics_bind(config: &mut AppConfig, matches: &ArgMatches) {
    if let Some(bind) = matches.get_one::<String>("metrics-bind") {
        config.metrics_bind = bind.clone();
    }
}

fn normalize_endpoint(endpoint: &str) -> String {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    }
}

fn open_or_create_pool(config: &AppConfig) -> Result<PoolEngine, AppError> {
    let pool_dir = PathBuf::from(&config.pool_root);
    if pool_dir.join("pool.json").exists() {
        PoolEngine::open_lvm(&pool_dir)
    } else {
        let options = PoolOptions {
            pool_id: format!("pool-{}", config.node_name),
            node_name: config.node_name.clone(),
            capacity_bytes: config.default_pool_size_bytes,
            extent_size_bytes: 4 * 1024 * 1024,
        };
        PoolEngine::create_lvm(&pool_dir, options, config.lvm_config())
    }
}

fn spawn_metrics(bind: &str, metrics: Arc<Metrics>, service: &'static str) -> Result<(), AppError> {
    spawn_metrics_with_provider(bind, metrics, service, None)
}

fn spawn_metrics_with_provider(
    bind: &str,
    metrics: Arc<Metrics>,
    service: &'static str,
    provider: Option<Arc<dyn HttpProvider>>,
) -> Result<(), AppError> {
    let health = HealthState::new();
    health.set_ready(true);
    let bind = bind.to_string();
    tokio::spawn(async move {
        if let Err(error) = kubernetes_storage::observability::http::serve_with_provider(
            &bind, metrics, health, service, provider,
        )
        .await
        {
            tracing::error!(error = %error, service, "metrics server stopped");
        }
    });
    Ok(())
}

fn run_discover() -> Result<(), DynError> {
    let mounts = MountInfoScanner::scan()?;
    let inventory = Inventory::collect(std::path::Path::new("/sys"), &mounts)?;
    println!(
        "devices: {} (collected at {} ms)",
        inventory.devices.len(),
        inventory.collected_at_ms
    );
    for device in &inventory.devices {
        let usability = match device.eligibility() {
            Ok(()) => "usable".to_string(),
            Err(reason) => format!("not usable: {reason}"),
        };
        println!(
            "{} dev={} size={} kind={} {}",
            device.name,
            device.dev_path,
            device.size_bytes,
            device.kind.as_str(),
            usability
        );
    }
    Ok(())
}

async fn run_agent(matches: &ArgMatches) -> Result<(), DynError> {
    let mut config = config_from(matches)?;
    override_metrics_bind(&mut config, matches);
    kubernetes_storage::observability::init_logging(&config.log_level);
    let metrics = Arc::new(Metrics::new());
    let engine = Arc::new(open_or_create_pool(&config)?);
    let service = AgentService::new(
        &config,
        &config.pool_root,
        Arc::clone(&engine),
        Arc::clone(&metrics),
    );

    spawn_metrics(&config.metrics_bind, Arc::clone(&metrics), "agent")?;
    metrics.gauge_set(
        names::POOL_CAPACITY_BYTES,
        &[("node", &config.node_name)],
        config.default_pool_size_bytes as f64,
    );

    // Periodic reference-count scrub when data services are enabled.
    if config.enable_snapshots {
        let scrub_engine = Arc::clone(&engine);
        let scrub_metrics = Arc::clone(&metrics);
        let interval_ms = config.snapshot_scrub_interval_ms.max(1_000);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));
            loop {
                interval.tick().await;
                match kubernetes_storage::engine::scrub::scrub_pool_refcounts(&scrub_engine) {
                    Ok(report) if report.mismatched_extents > 0 => {
                        scrub_metrics.counter_add(
                            names::REFCOUNT_ANOMALIES_TOTAL,
                            &[],
                            report.mismatched_extents,
                        );
                        tracing::warn!(
                            mismatched = report.mismatched_extents,
                            "snapshot reference count scrub found anomalies"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!(error = %error, "snapshot scrub failed"),
                }
            }
        });
    }

    // Heartbeat and registration loop.
    let heartbeat_service = service.clone();
    let heartbeat_config = config.clone();
    tokio::spawn(async move {
        heartbeat_loop(heartbeat_service, heartbeat_config).await;
    });

    serve_agent(service, &config.agent_bind).await?;
    Ok(())
}

async fn heartbeat_loop(service: AgentService, config: AppConfig) {
    let endpoint = normalize_endpoint(&config.control_plane_endpoint);
    let interval = Duration::from_millis(config.heartbeat_interval_ms.max(500));
    let mut registered = false;
    loop {
        let result = if !registered {
            register_with_control_plane(&service, &config, &endpoint).await
        } else {
            send_heartbeat(&service, &config, &endpoint).await
        };
        match result {
            Ok(()) => registered = true,
            Err(error) => {
                tracing::warn!(error = %error, "node agent registration/heartbeat failed");
                registered = false;
            }
        }
        tokio::time::sleep(interval).await;
    }
}

async fn connect_control(
    endpoint: &str,
) -> Result<ControlPlaneClient<tonic::transport::Channel>, AppError> {
    let channel = tonic::transport::Channel::from_shared(endpoint.to_string())
        .map_err(|error| {
            AppError::Configuration(format!("invalid control plane endpoint: {error}"))
        })?
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await
        .map_err(|error| {
            AppError::Unavailable(format!("cannot connect to control plane: {error}"))
        })?;
    Ok(ControlPlaneClient::new(channel))
}

async fn register_with_control_plane(
    service: &AgentService,
    config: &AppConfig,
    endpoint: &str,
) -> Result<(), AppError> {
    let mut client = connect_control(endpoint).await?;
    let inventory = service.do_get_inventory().ok();
    let stats = service.engine().stats()?;
    let mut request = tonic::Request::new(RegisterNodeRequest {
        node_name: config.node_name.clone(),
        address: config.agent_bind.clone(),
        inventory,
        storage_capacity_bytes: stats.capacity_bytes,
        pool_dir: config.pool_root.clone(),
        host: config.node_host.clone(),
        rack: config.node_rack.clone(),
        availability_zone: config.node_availability_zone.clone(),
    });
    attach_token(&mut request, &config.auth_token);
    client.register_node(request).await.map_err(|status| {
        AppError::Unavailable(format!("register failed: {}", status.message()))
    })?;
    Ok(())
}

async fn send_heartbeat(
    service: &AgentService,
    config: &AppConfig,
    endpoint: &str,
) -> Result<(), AppError> {
    let mut client = connect_control(endpoint).await?;
    let replicas = heartbeat_replicas(service.engine().list_volumes()?);
    let mut request = tonic::Request::new(HeartbeatRequest {
        node_name: config.node_name.clone(),
        observed_epoch: 0,
        replicas,
    });
    attach_token(&mut request, &config.auth_token);
    let response = client
        .heartbeat(request)
        .await
        .map_err(|status| AppError::Unavailable(format!("heartbeat failed: {}", status.message())))?
        .into_inner();
    if !response.accepted {
        return Err(AppError::Unavailable(format!(
            "heartbeat rejected: {}",
            response.message
        )));
    }
    Ok(())
}

fn heartbeat_replicas(
    volumes: Vec<kubernetes_storage::engine::EngineVolumeInfo>,
) -> Vec<ReplicaHealth> {
    volumes
        .into_iter()
        .map(|info| ReplicaHealth {
            volume_id: info.volume_id.clone(),
            replica_id: info.volume_id,
            status: "Healthy".to_string(),
            epoch: info.epoch,
            // Report thin-provisioned extent usage, matching node metrics,
            // instead of the logical volume size.
            used_bytes: info.allocated_bytes.min(info.size_bytes),
            error: String::new(),
        })
        .collect()
}

fn attach_token<T>(request: &mut tonic::Request<T>, token: &Option<String>) {
    if let Some(token) = token
        && let Ok(value) = tonic::metadata::MetadataValue::try_from(token.as_str())
    {
        request
            .metadata_mut()
            .insert(kubernetes_storage::agent::api::TOKEN_HEADER, value);
    }
}

async fn run_controller(matches: &ArgMatches) -> Result<(), DynError> {
    let mut config = config_from(matches)?;
    override_metrics_bind(&mut config, matches);
    kubernetes_storage::observability::init_logging(&config.log_level);
    let metrics = Arc::new(Metrics::new());
    let state_path = PathBuf::from(&config.data_dir).join("controlplane-state.bin");
    let control = Arc::new(ControlPlane::new(
        Some(state_path),
        ControlPlaneConfig {
            node_timeout_ms: config.node_timeout_ms,
            default_replication_factor: 1,
            default_storage_class: "standard".to_string(),
            heartbeat_interval_ms: config.heartbeat_interval_ms,
            auth_token: config.auth_token.clone(),
            lease_ttl_ms: config.lease_ttl_ms,
            enable_snapshots: config.enable_snapshots,
            enable_autopilot: config.enable_autopilot,
            autopilot_dry_run: config.autopilot_dry_run,
            autopilot_approval_required: config.autopilot_approval_required,
            autopilot_evaluation_interval_ms: config.autopilot_evaluation_interval_ms,
            autopilot_max_expand_bytes: config.autopilot_max_expand_bytes,
            autopilot_max_pool_bytes: config.autopilot_max_pool_bytes,
            autopilot_max_replication_factor: config.autopilot_max_replication_factor,
            autopilot_retry_attempts: config.autopilot_retry_attempts,
            autopilot_retry_backoff_ms: config.autopilot_retry_backoff_ms,
            autopilot_failure_alert_threshold: config.autopilot_failure_alert_threshold,
        },
        Arc::clone(&metrics),
    )?);

    // Register gRPC transports for all known nodes from the persisted state.
    for node in control.list_nodes().await? {
        control.register_agent(
            node.id.clone(),
            Arc::new(kubernetes_storage::agent::api::GrpcAgentClient::new(
                normalize_endpoint(&node.address),
                config.auth_token.clone(),
            )),
        );
    }

    let http_provider: Arc<dyn HttpProvider> = Arc::clone(&control) as Arc<dyn HttpProvider>;
    spawn_metrics_with_provider(
        &config.metrics_bind,
        Arc::clone(&metrics),
        "controller",
        Some(http_provider),
    )?;

    let reconcile_control = Arc::clone(&control);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(
            reconcile_control.config().heartbeat_interval_ms.max(500),
        ));
        loop {
            interval.tick().await;
            match reconcile_control.reconcile().await {
                Ok(report) if report.changed() => {
                    tracing::info!(?report, "control plane reconciled");
                }
                Ok(_) => {}
                Err(error) => tracing::warn!(error = %error, "reconcile failed"),
            }
        }
    });

    if config.enable_autopilot {
        let autopilot_control = Arc::clone(&control);
        let interval_ms = config.autopilot_evaluation_interval_ms.max(100);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));
            interval.tick().await;
            loop {
                interval.tick().await;
                match autopilot_control.evaluate_autopilot().await {
                    Ok(report)
                        if report.actions_executed > 0
                            || report.actions_dry_run > 0
                            || report.actions_pending_approval > 0
                            || report.actions_failed > 0 =>
                    {
                        tracing::info!(
                            rules = report.rules_evaluated,
                            executed = report.actions_executed,
                            dry_run = report.actions_dry_run,
                            pending = report.actions_pending_approval,
                            failed = report.actions_failed,
                            "autopilot evaluation completed"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!(error = %error, "autopilot evaluation failed"),
                }
            }
        });
    }

    let service = ControlPlaneService::new(control, config.auth_token.clone());
    serve_controlplane(service, &config.control_plane_bind).await?;
    Ok(())
}

async fn run_csi(matches: &ArgMatches) -> Result<(), DynError> {
    let mut config = config_from(matches)?;
    override_metrics_bind(&mut config, matches);
    kubernetes_storage::observability::init_logging(&config.log_level);
    let metrics = Arc::new(Metrics::new());
    let socket = matches
        .get_one::<String>("socket")
        .cloned()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(&config.data_dir).join("csi.sock"));
    let control: Arc<dyn ControlApi> = Arc::new(GrpcControlClient::new(
        normalize_endpoint(&config.control_plane_endpoint),
        config.auth_token.clone(),
    ));
    let identity = CsiIdentity::new(true);

    if matches.get_flag("controller-only") {
        tracing::info!("CSI controller-only mode: no local storage pool is opened");
        let controller = CsiController::new(control, Arc::clone(&metrics));
        spawn_metrics(&config.metrics_bind, Arc::clone(&metrics), "csi")?;
        serve_csi_controller_with_shutdown(&socket, identity, controller, shutdown_signal())
            .await?;
        return Ok(());
    }

    let engine = Arc::new(open_or_create_pool(&config)?);
    let agent = Arc::new(AgentService::new(
        &config,
        &config.pool_root,
        engine,
        Arc::clone(&metrics),
    ));
    let backend: Arc<dyn MountBackend> = Arc::new(LinuxMountBackend::new());
    let mut node = CsiNode::new(
        config.node_name.clone(),
        Arc::clone(&agent),
        backend,
        Arc::clone(&metrics),
    );
    if let Some(lvm) = agent.engine().lvm_config() {
        tracing::info!(vg = %lvm.vg, thin_pool = %lvm.thin_pool, "CSI node stages LVM logical volumes");
        node = node.with_lvm(lvm.clone());
    }

    let exporter = match config.data_path {
        DataPath::Loop => {
            tracing::info!("CSI data path: local LVM device (unreplicated)");
            None
        }
        DataPath::Nbd => {
            tracing::info!("CSI data path: replicated NBD export");
            let routes = Arc::new(RouteCache::new(
                Arc::new(GrpcRouteSource::new(
                    normalize_endpoint(&config.control_plane_endpoint),
                    config.auth_token.clone(),
                )),
                config.nbd_route_cache_ttl(),
                config.nbd_route_fetch_timeout(),
                Arc::clone(&metrics),
            ));
            let devices = Arc::new(LinuxNbdDeviceBackend::new()?);
            let lease_provider: Arc<dyn LeaseProvider> = Arc::new(GrpcLeaseProvider::new(
                normalize_endpoint(&config.control_plane_endpoint),
                config.auth_token.clone(),
            ));
            let exporter = Arc::new(
                NbdExporter::new(
                    NbdExporterConfig {
                        quorum_timeout: config.quorum_timeout(),
                        request_timeout: config.nbd_effective_request_timeout(),
                        route_fetch_timeout: config.nbd_route_fetch_timeout(),
                        shutdown_grace: config.nbd_shutdown_grace(),
                        device_timeout_secs: config.nbd_device_timeout_secs,
                        max_request_bytes: config.nbd_max_request_bytes,
                    },
                    routes,
                    devices,
                    Arc::clone(&metrics),
                )
                .with_leases(
                    lease_provider,
                    config.node_name.clone(),
                    config.lease_renew_interval(),
                ),
            );
            node = node
                .with_exporter(Arc::clone(&exporter) as Arc<dyn BlockExporter>)
                .with_lease_validator(Arc::new(GrpcLeaseValidator::new(
                    normalize_endpoint(&config.control_plane_endpoint),
                    config.auth_token.clone(),
                )));
            Some(exporter)
        }
    };

    let controller = CsiController::new(control, Arc::clone(&metrics));
    spawn_metrics(&config.metrics_bind, Arc::clone(&metrics), "csi")?;
    let result =
        serve_csi_with_shutdown(&socket, identity, controller, node, shutdown_signal()).await;
    if let Some(exporter) = &exporter {
        exporter.shutdown_all().await;
    }
    result?;
    Ok(())
}

/// Resolves on SIGINT or SIGTERM so CSI stops accepting calls before NBD
/// exports are drained.
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(%error, "cannot listen for SIGINT");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

async fn run_operator(matches: &ArgMatches) -> Result<(), DynError> {
    let mut config = config_from(matches)?;
    override_metrics_bind(&mut config, matches);
    kubernetes_storage::observability::init_logging(&config.log_level);
    let namespace = matches
        .get_one::<String>("namespace")
        .cloned()
        .unwrap_or_else(|| "default".to_string());
    let control: Arc<dyn ControlApi> = Arc::new(GrpcControlClient::new(
        normalize_endpoint(&config.control_plane_endpoint),
        config.auth_token.clone(),
    ));
    let client = kube::Client::try_default()
        .await
        .map_err(|error| AppError::Internal(format!("cannot connect to Kubernetes: {error}")))?;
    let metrics = Arc::new(Metrics::new());
    spawn_metrics(&config.metrics_bind, Arc::clone(&metrics), "operator")?;
    let operator = Operator::new(control, client, namespace, Duration::from_secs(5));
    operator.run_forever().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn volume_info(
        volume_id: &str,
        size_bytes: u64,
        allocated_bytes: u64,
    ) -> kubernetes_storage::engine::EngineVolumeInfo {
        kubernetes_storage::engine::EngineVolumeInfo {
            volume_id: volume_id.to_string(),
            size_bytes,
            allocated_bytes,
            allocated_extents: 1,
            epoch: 7,
        }
    }

    #[test]
    fn heartbeat_reports_allocated_usage_not_logical_size() {
        let replicas = heartbeat_replicas(vec![
            volume_info("vol-thin", 8 * 1024 * 1024, 4 * 1024 * 1024),
            volume_info("vol-clamped", 2 * 1024 * 1024, 4 * 1024 * 1024),
        ]);
        assert_eq!(replicas.len(), 2);
        assert_eq!(replicas[0].used_bytes, 4 * 1024 * 1024);
        assert_eq!(replicas[1].used_bytes, 2 * 1024 * 1024);
        assert!(replicas.iter().all(|replica| replica.epoch == 7));
        assert_eq!(replicas[0].replica_id, "vol-thin");
        assert_eq!(replicas[0].volume_id, "vol-thin");
    }
}
