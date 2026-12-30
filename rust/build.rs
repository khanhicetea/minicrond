use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=MINICROND_VERSION");
    println!("cargo:rerun-if-env-changed=MINICROND_COMMIT");
    println!("cargo:rerun-if-changed=../.git/HEAD");
    println!("cargo:rerun-if-changed=../cmd/minicrond/minicrond.schema.json");
    println!("cargo:rerun-if-changed=../cmd/minicrond/openapi.json");
    println!("cargo:rerun-if-changed=../internal/api/assets/index.html");
    println!("cargo:rerun-if-changed=../internal/api/assets/app-CSnE2LGD.js");
    println!("cargo:rerun-if-changed=../internal/api/assets/style-DdS6WqDP.css");

    let version = std::env::var("MINICROND_VERSION").unwrap_or_else(|_| {
        Command::new("git")
            .args(["describe", "--tags", "--always", "--dirty"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string())
    });

    let commit = std::env::var("MINICROND_COMMIT").unwrap_or_else(|_| {
        Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown".to_string())
    });

    println!("cargo:rustc-env=MINICROND_BUILD_VERSION={version}");
    println!("cargo:rustc-env=MINICROND_BUILD_COMMIT={commit}");
}
