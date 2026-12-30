#[cfg(windows)]
const TORRENT_PROG_ID: &str = "Neojet.Torrent";
#[cfg(windows)]
const BACKUP_VALUE_NAME: &str = "NeojetBackupProgId";

#[cfg(windows)]
fn io_reg_err(err: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(err.to_string())
}

#[cfg(windows)]
fn sync_torrent_association_in_root(
    root: &windows_registry::Key,
    classes_rel: &str,
    capabilities_rel: &str,
    reg_apps_rel: &str,
    exe_path: &std::path::Path,
    enable: bool,
) -> std::io::Result<()> {
    let exe_str = exe_path
        .to_string_lossy()
        .trim_start_matches(r"\\?\")
        .to_string();
    let icon_val = format!("\"{exe_str}\",0");
    let open_cmd = format!("\"{exe_str}\" \"%1\"");

    let prog_id_path = format!(r"{classes_rel}\{TORRENT_PROG_ID}");
    let ext_path = format!(r"{classes_rel}\.torrent");
    let open_with_path = format!(r"{ext_path}\OpenWithProgids");
    let app_path = format!(r"{classes_rel}\Applications\neojet-app.exe");

    if enable {
        let prog_key = root.create(&prog_id_path).map_err(io_reg_err)?;
        prog_key
            .set_string("", "BitTorrent 种子文件")
            .map_err(io_reg_err)?;
        prog_key
            .set_string("FriendlyTypeName", "Neojet BitTorrent 种子文件")
            .map_err(io_reg_err)?;
        let default_icon_key = prog_key.create("DefaultIcon").map_err(io_reg_err)?;
        default_icon_key
            .set_string("", &icon_val)
            .map_err(io_reg_err)?;
        let open_key = prog_key.create(r"shell\open").map_err(io_reg_err)?;
        open_key
            .set_string("", "使用 Neojet 下载")
            .map_err(io_reg_err)?;
        open_key.set_string("Icon", &icon_val).map_err(io_reg_err)?;
        let cmd_key = open_key.create("command").map_err(io_reg_err)?;
        cmd_key.set_string("", &open_cmd).map_err(io_reg_err)?;

        let ext_key = root.create(&ext_path).map_err(io_reg_err)?;
        if let Ok(prev) = ext_key.get_string("") {
            let trimmed = prev.trim();
            if !trimmed.is_empty() && trimmed != TORRENT_PROG_ID {
                ext_key
                    .set_string(BACKUP_VALUE_NAME, trimmed)
                    .map_err(io_reg_err)?;
            }
        }
        ext_key
            .set_string("", TORRENT_PROG_ID)
            .map_err(io_reg_err)?;
        ext_key
            .set_string("Content Type", "application/x-bittorrent")
            .map_err(io_reg_err)?;
        let open_with_key = ext_key.create("OpenWithProgids").map_err(io_reg_err)?;
        open_with_key
            .set_string(TORRENT_PROG_ID, "")
            .map_err(io_reg_err)?;

        let app_key = root.create(&app_path).map_err(io_reg_err)?;
        app_key
            .set_string("FriendlyAppName", "Neojet 多线程下载器")
            .map_err(io_reg_err)?;
        let app_icon_key = app_key.create("DefaultIcon").map_err(io_reg_err)?;
        app_icon_key.set_string("", &icon_val).map_err(io_reg_err)?;
        let supported_key = app_key.create("SupportedTypes").map_err(io_reg_err)?;
        supported_key.set_string(".torrent", "").map_err(io_reg_err)?;
        let app_cmd_key = app_key
            .create(r"shell\open\command")
            .map_err(io_reg_err)?;
        app_cmd_key.set_string("", &open_cmd).map_err(io_reg_err)?;

        let cap_key = root.create(capabilities_rel).map_err(io_reg_err)?;
        cap_key
            .set_string("ApplicationName", "Neojet")
            .map_err(io_reg_err)?;
        cap_key
            .set_string("ApplicationDescription", "Neojet 多线程与 BT 下载器")
            .map_err(io_reg_err)?;
        let assoc_key = cap_key.create("FileAssociations").map_err(io_reg_err)?;
        assoc_key
            .set_string(".torrent", TORRENT_PROG_ID)
            .map_err(io_reg_err)?;

        let reg_apps_key = root.create(reg_apps_rel).map_err(io_reg_err)?;
        reg_apps_key
            .set_string("Neojet", capabilities_rel)
            .map_err(io_reg_err)?;
    } else {
        if let Ok(ext_key) = root.options().read().write().open(&ext_path) {
            let backup = ext_key.get_string(BACKUP_VALUE_NAME).ok();
            if let Ok(cur) = ext_key.get_string("") {
                if cur == TORRENT_PROG_ID {
                    if let Some(prev) =
                        backup.filter(|s| !s.trim().is_empty() && s.trim() != TORRENT_PROG_ID)
                    {
                        let _ = ext_key.set_string("", prev.trim());
                    } else {
                        let _ = ext_key.remove_value("");
                    }
                }
            }
            let _ = ext_key.remove_value(BACKUP_VALUE_NAME);
        }

        if let Ok(open_with_key) = root.options().read().write().open(&open_with_path) {
            let _ = open_with_key.remove_value(TORRENT_PROG_ID);
        }

        let _ = root.remove_tree(&prog_id_path);
        let _ = root.remove_tree(&app_path);
        let _ = root.remove_tree(capabilities_rel);

        if let Ok(reg_apps_key) = root.options().read().write().open(reg_apps_rel) {
            let _ = reg_apps_key.remove_value("Neojet");
        }
    }

    Ok(())
}

/// 同步本机 `.torrent` 种子文件关联状态（仅写入当前用户 `HKCU`，无需管理员权限）
pub fn sync_torrent_file_association(enable: bool) -> std::io::Result<String> {
    #[cfg(windows)]
    {
        let exe_path = std::env::current_exe()?;
        sync_torrent_association_in_root(
            windows_registry::CURRENT_USER,
            r"Software\Classes",
            r"Software\Neojet\Capabilities",
            r"Software\RegisteredApplications",
            &exe_path,
            enable,
        )?;

        unsafe {
            windows::Win32::UI::Shell::SHChangeNotify(
                windows::Win32::UI::Shell::SHCNE_ASSOCCHANGED,
                windows::Win32::UI::Shell::SHCNF_IDLIST,
                None,
                None,
            );
        }

        if enable {
            let locked_by_other = windows_registry::CURRENT_USER
                .open(r"Software\Microsoft\Windows\CurrentVersion\Explorer\FileExts\.torrent\UserChoice")
                .and_then(|k| k.get_string("ProgId"))
                .ok()
                .filter(|id| {
                    let lower = id.to_ascii_lowercase();
                    !lower.is_empty()
                        && !id.eq_ignore_ascii_case(TORRENT_PROG_ID)
                        && !lower.contains("neojet-app.exe")
                });
            if locked_by_other.is_some() {
                return Ok(
                    "✓ 已注册本机 .torrent 种子关联（检测到 Windows 曾锁定其他默认程序，若双击仍启动旧软件，请右键种子选择「打开方式 -> 选择其他应用 -> 始终使用 Neojet」）"
                        .into(),
                );
            }
            return Ok("✓ 已关联本机 .torrent 种子文件".into());
        }
        Ok("已取消本机 .torrent 种子文件关联".into())
    }

    #[cfg(not(windows))]
    {
        let _ = enable;
        Ok("当前系统暂无需注册表文件关联".into())
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::path::Path;

    struct TempRegTreeGuard {
        path: String,
    }

    impl Drop for TempRegTreeGuard {
        fn drop(&mut self) {
            let _ = windows_registry::CURRENT_USER.remove_tree(&self.path);
        }
    }

    #[test]
    fn test_torrent_file_association_backup_register_and_restore() {
        let base = format!(r"Software\Neojet_UnitTest_Assoc_{}", std::process::id());
        let _guard = TempRegTreeGuard { path: base.clone() };
        let classes_rel = format!(r"{base}\Classes");
        let caps_rel = format!(r"{base}\Capabilities");
        let reg_apps_rel = format!(r"{base}\RegisteredApplications");

        let root = windows_registry::CURRENT_USER;
        let _ = root.remove_tree(&base);

        // 预设已有第三方关联 ProgID
        let ext_key = root
            .create(format!(r"{classes_rel}\.torrent"))
            .expect("seed .torrent");
        ext_key
            .set_string("", "OldClient.Torrent")
            .expect("seed prior progid");

        let fake_exe = Path::new(r"C:\Apps\Neojet\neojet-app.exe");
        sync_torrent_association_in_root(
            root,
            &classes_rel,
            &caps_rel,
            &reg_apps_rel,
            fake_exe,
            true,
        )
        .expect("enable association");

        assert_eq!(ext_key.get_string("").unwrap(), TORRENT_PROG_ID);
        assert_eq!(
            ext_key.get_string(BACKUP_VALUE_NAME).unwrap(),
            "OldClient.Torrent"
        );
        let cmd_key = root
            .open(format!(r"{classes_rel}\{TORRENT_PROG_ID}\shell\open\command"))
            .expect("open command key");
        assert_eq!(
            cmd_key.get_string("").unwrap(),
            r#""C:\Apps\Neojet\neojet-app.exe" "%1""#
        );

        let reg_apps_key = root.open(&reg_apps_rel).expect("reg apps key");
        assert_eq!(reg_apps_key.get_string("Neojet").unwrap(), caps_rel);

        // 取消关联应恢复原有 ProgID 并清理 Neojet 注册项
        sync_torrent_association_in_root(
            root,
            &classes_rel,
            &caps_rel,
            &reg_apps_rel,
            fake_exe,
            false,
        )
        .expect("disable association");

        assert_eq!(ext_key.get_string("").unwrap(), "OldClient.Torrent");
        assert!(ext_key.get_string(BACKUP_VALUE_NAME).is_err());
        assert!(root.open(format!(r"{classes_rel}\{TORRENT_PROG_ID}")).is_err());
        assert!(root.open(&caps_rel).is_err());
        assert!(reg_apps_key.get_string("Neojet").is_err());
    }
}
