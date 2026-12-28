//! Neojet Core M1 终端实测工具
//! 用法:
//!   cargo run -p neojet-core --example cli_download -- <URL> [保存目录] [线程数]
//! 按 Ctrl+C 可随时安全中断并保存 SQLite 断点，再次运行相同 URL 自动断点续传。

use anyhow::Result;
use neojet_core::{
    CreateTaskReq, DownloadManager, EngineEvent, ManagerConfig, Segment, SegmentStatus, Storage,
    TaskStatus, UiCommand,
};
use std::io::Write;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let Some(url) = args.next() else {
        eprintln!("用法: cargo run -p neojet-core --example cli_download -- <URL> [保存目录] [线程数]");
        std::process::exit(1);
    };

    let save_dir = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./downloads"));
    let threads: u8 = args
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);

    std::fs::create_dir_all(&save_dir)?;
    let db_path = save_dir.join(".neojet_cli.db");
    let storage = Storage::open(&db_path)?;

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            global_speed_limit_bps: None,
            default_save_dir: Some(save_dir.clone()),
            ..Default::default()
        },
    )?;

    // 检查历史数据库中是否已有同一 URL 的未完成断点任务
    let existing = engine
        .list_tasks()
        .await?
        .into_iter()
        .find(|t| t.url == url && t.status != TaskStatus::Completed);

    let task_id = if let Some(t) = existing {
        println!(
            "发现未完成断点任务: {} (已下载 {} / {:?} 字节)，正在恢复续传...",
            t.file_name, t.downloaded_size, t.total_size
        );
        let id = t.id;
        engine.send(UiCommand::ResumeTask(id))?;
        id
    } else {
        let mut req = CreateTaskReq::new(&url);
        req.save_dir = Some(save_dir);
        req.max_threads = Some(threads);
        let task = engine.create_task(req).await?;
        println!("已创建下载任务 [{}] -> {:?}", task.id, task.target_path());
        task.id
    };

    let engine_for_ctrlc = engine.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("\n收到 Ctrl+C，正在保存各分片断点到 SQLite...");
            let _ = engine_for_ctrlc.send(UiCommand::Shutdown);
        }
    });

    while let Some(ev) = events.recv().await {
        match ev {
            EngineEvent::WorkerLog {
                task_id: tid,
                worker_id,
                message,
                ..
            } if tid == task_id => {
                println!("\r\x1b[2K[线程 #{worker_id:02}] {message}");
            }
            EngineEvent::TickSnapshot { tasks, .. } => {
                if let Some(snap) = tasks.iter().find(|t| t.task_id == task_id) {
                    let bar = render_classic_block_bar(snap.total_size, &snap.segments, 36);
                    let pct = match snap.total_size {
                        Some(total) if total > 0 => {
                            format!("{:5.1}%", snap.downloaded_size as f64 * 100.0 / total as f64)
                        }
                        _ => "  -- %".to_string(),
                    };
                    let speed = format_bytes(snap.speed_bps);
                    let eta = snap
                        .eta_seconds
                        .map(|s| format!("{:02}:{:02}", s / 60, s % 60))
                        .unwrap_or_else(|| "--:--".into());

                    print!(
                        "\r[{bar}] {pct} | {}/s | 剩余 {eta} | 分片数 {}",
                        speed,
                        snap.segments.len()
                    );
                    let _ = std::io::stdout().flush();
                }
            }
            EngineEvent::TaskUpdated(t) if t.id == task_id => match t.status {
                TaskStatus::Completed => {
                    println!(
                        "\n下载完成！文件已保存至: {:?} ({})",
                        t.target_path(),
                        format_bytes(t.downloaded_size)
                    );
                    let _ = engine.send(UiCommand::Shutdown);
                    break;
                }
                TaskStatus::Failed => {
                    eprintln!(
                        "\n下载失败: {}",
                        t.error_message.unwrap_or_else(|| "未知错误".into())
                    );
                    let _ = engine.send(UiCommand::Shutdown);
                    break;
                }
                TaskStatus::Paused => {
                    println!("\n任务已暂停并保存断点 ({} 字节)。", t.downloaded_size);
                    break;
                }
                _ => {}
            },
            _ => {}
        }
    }

    Ok(())
}

/// 在终端还原经典 FlashGet 分块区块图：█ 已完成 | ▓ 活跃线程正在写入 | ░ 未下载
fn render_classic_block_bar(total_size: Option<u64>, segments: &[Segment], cells: usize) -> String {
    let Some(total) = total_size.filter(|&t| t > 0) else {
        return "░".repeat(cells);
    };

    let mut grid = vec!['░'; cells];
    let cell_span = (total as f64 / cells as f64).max(1.0);

    for seg in segments {
        if seg.current_byte > seg.start_byte {
            let first_cell = ((seg.start_byte as f64 / cell_span).floor() as usize).min(cells - 1);
            let done_end = seg.current_byte - 1;
            let last_cell = ((done_end as f64 / cell_span).floor() as usize).min(cells - 1);
            for slot in &mut grid[first_cell..=last_cell] {
                *slot = '█';
            }
        }
        if seg.status == SegmentStatus::Active && seg.current_byte <= seg.end_byte {
            let head_cell =
                ((seg.current_byte as f64 / cell_span).floor() as usize).min(cells - 1);
            grid[head_cell] = '▓';
        }
    }

    grid.into_iter().collect()
}

fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}
