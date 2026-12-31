use crate::config::{AgentConfigFile, BatchingSection, DataType};
use crate::platforms::os::methods::arguments::{GlobalContext, RequestBodyOptions};
use crate::platforms::os::methods::metrics::processes::{
    TryCollectProcessesArgs, try_collect_process_list_metrics,
};
use crate::platforms::os::methods::{
    build_request_body, collect_metrics_as_line_protocol, send_request,
};
use core::time;
use std::cmp::Ordering;

use crate::platforms::os::methods::metrics::components::try_collect_components_metrics;
use crate::platforms::os::methods::metrics::cpu::try_collect_cpu_metrics;
use crate::platforms::os::methods::metrics::disk::try_collect_disk_metrics;
use crate::platforms::os::methods::metrics::memory::try_collect_memory_metrics;
use crate::platforms::os::methods::metrics::network::try_collect_network_metrics;
use crate::platforms::os::methods::metrics::system::try_collect_system_metrics;
use persona_exporter_types::metrics::line_protocol::GlobalTags;
use persona_exporter_types::metrics::server::ServerMetrics;
use persona_exporter_types::metrics::structs::processes::ProcessInfo;
use smol::stream::StreamExt;
use std::time::{Duration, SystemTime};
use tracing::info;
use ureq::AsSendBody;

pub async fn collect_metrics_for_os(
    config: &AgentConfigFile,
    global_context: &mut GlobalContext<
        '_,
        impl Fn(&ProcessInfo, &ProcessInfo) -> Ordering + Send + Sync + Clone,
    >,
) {
    // TODO LIST:
    // Добавить массив url и send_interval - чтобы один экспортер мой слать
    // метрики на разные url с разной переодичностью. Как это будет выглядеть:
    // ...
    //  targets:
    //      - urls: ["https://example.com/" "https://example2.com"]
    //        send_interval: 10s timeout: 30s
    // ...

    // Specific objects for the push model
    let additional_headers = &config.server.push.http_headers;
    let url_params = &config.server.push.url_params;
    let target_url = &config.server.push.url;
    let await_seconds = config.server.push.send_interval;
    let mut interval = smol::Timer::interval(Duration::from_secs(await_seconds));
    let mut current_batch: u16 = 0;

    let http_client_config = ureq::Agent::config_builder()
        .timeout_global(Some(time::Duration::from_secs(64)))
        .http_status_as_error(false)
        .build();

    let request_options = RequestBodyOptions {
        config: &http_client_config,
        url: target_url,
        get_params: url_params,
        headers: additional_headers,
    };
    let mut process_update_context = TryCollectProcessesArgs {
        include_exporter_metrics: config.metrics.processes.include_exporter_metrics,
        sort_by: global_context.variables.sort_by.clone(),
        process_limit: global_context.variables.process_limit,
        remove_dead_processes: config.metrics.processes.remove_dead_processes,
        refresh_kind: None,
    };

    // Main
    while interval.next().await.is_some() {
        info!("Next metrics created after {} seconds", await_seconds);

        collect_metrics_and_send_per_tick(
            &mut process_update_context,
            global_context,
            config,
            &mut current_batch,
            &request_options,
        )
        .await;
    }
}

async fn collect_metrics_and_send_per_tick<F>(
    process_update_context: &mut TryCollectProcessesArgs<F>,
    global_context: &mut GlobalContext<'_, F>,
    config: &AgentConfigFile,
    current_batch: &mut u16,
    request_options: &RequestBodyOptions<'_>,
) where
    F: Fn(&ProcessInfo, &ProcessInfo) -> Ordering + Send + Sync + Clone,
{
    // Метрики требующиe [`sysinfo::System`]
    if let Some(sys_context) = &mut global_context.snapshots.system_context {
        let s = &mut sys_context.snapshot;
        let metrics_buf = &mut global_context.buffers.metrics;
        process_update_context.refresh_kind = sys_context.refresh_kinds.process_refresh_kind;

        // Здесь не нужна проверка, включена ли та или иная секция метрик в
        // конфиге. Так как если выключена То buffers.metrics.memory будет
        // равнятся None. Такое поведение заложено ещё в инициализации
        // структуры ServerMetrics
        try_collect_memory_metrics(s, &mut metrics_buf.memory);
        try_collect_cpu_metrics(
            s,
            &mut metrics_buf.cpu,
            global_context.variables.physical_core_count,
        );
        try_collect_system_metrics(&mut metrics_buf.system);

        try_collect_process_list_metrics(
            s,
            &mut global_context.buffers.metrics.process_list,
            process_update_context,
        );
    }

    try_collect_disk_metrics(
        &mut global_context.snapshots.disks,
        &mut global_context.buffers.metrics.disk,
    );
    try_collect_network_metrics(
        &mut global_context.snapshots.networks,
        &mut global_context.buffers.metrics.network,
    );
    try_collect_components_metrics(
        &mut global_context.snapshots.components,
        &mut global_context.buffers.metrics.components,
    );

    global_context.buffers.metrics.time = get_timestamp();

    match config.agent.data_type {
        DataType::LineProtocol => {
            let line_buffer = &mut global_context.buffers.line_protocol_buffer;
            build_body_as_line_protocol(
                &global_context.buffers.metrics,
                line_buffer,
                global_context.variables.global_tags,
            );
            if try_and_prepare_send_request(
                current_batch,
                &config.server.push.batching,
                || Some(&*line_buffer),
                request_options,
            )
            .await
            {
                tracing::debug!("{:#?}", String::from_utf8(line_buffer.clone()));
                line_buffer.clear();
            }
        }
        DataType::Json => {
            let json_buffer = &mut global_context.buffers.json_buffer;

            if json_buffer.is_empty() {
                json_buffer.push(b'[');
            } else {
                json_buffer.push(b',');
            }

            let _ = sonic_rs::to_writer(&mut *json_buffer, &global_context.buffers.metrics);

            if try_and_prepare_send_request(
                current_batch,
                &config.server.push.batching,
                || {
                    json_buffer.push(b']');
                    Some(json_buffer.as_slice())
                },
                request_options,
            )
            .await
            {
                tracing::debug!("{:#?}", json_buffer);
                json_buffer.clear();
            }
        }
    }
}

async fn try_and_prepare_send_request<T, F>(
    current_batch_size: &mut u16,
    batch_config: &BatchingSection,
    data_build: F,
    request_body_options: &RequestBodyOptions<'_>,
) -> bool
where
    T: AsSendBody + AsRef<[u8]>,
    F: FnOnce() -> Option<T>,
{
    *current_batch_size += 1;
    if *current_batch_size >= batch_config.size || !batch_config.enabled {
        *current_batch_size = 0;
        let request = build_request_body(request_body_options);
        let Some(data) = data_build() else {
            return false;
        };
        send_request(request, data).await;
        return true;
    }
    false
}
// pub fn build_body_as_json(metrics: &ServerMetrics, buffer: &mut
// Vec<ServerMetrics>) {     buffer.push(metrics);
// }

pub fn build_body_as_line_protocol(
    metrics: &ServerMetrics,
    buffer: &mut Vec<u8>,
    global_tags: &GlobalTags,
) {
    collect_metrics_as_line_protocol(metrics, buffer, global_tags);
    // debug!("{:#?}", String::from_utf8(buffer.clone()));
}

#[must_use]
pub fn get_timestamp() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    )
    .unwrap_or_default()
}
