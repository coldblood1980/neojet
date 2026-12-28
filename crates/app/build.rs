fn main() {
    println!("cargo:rerun-if-changed=assets/app.rc");
    println!("cargo:rerun-if-changed=assets/neojet.ico");

    #[cfg(windows)]
    {
        if std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
            // Windows MSVC 默认主线程栈仅 1 MB，Debug 模式下未优化的 GPUI 视图树渲染栈帧会超过 1 MB 导致闪退
            println!("cargo:rustc-link-arg-bins=/STACK:16777216");
        }

        embed_resource::compile("assets/app.rc", embed_resource::NONE)
            .manifest_optional()
            .expect("failed to compile Windows icon resource");
    }
}
