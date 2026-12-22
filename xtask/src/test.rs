use std::path::Path;
use std::process;

use cargo_metadata::MetadataCommand;
use clap::Parser;

use crate::cargo;
use crate::run_command;

#[derive(Parser)]
pub struct CommandTest {
    #[arg(long, help = "Do not capture test output.")]
    no_capture: bool,
}

impl CommandTest {
    pub fn run(self) {
        for pkg in [
            "baggage",
            "observe",
            "observe-log",
            "observe-otel",
            "observe-snapshot",
            "observe-tracing",
            "observe-w3c",
        ] {
            run_command(make_package_no_default_test_cmd(pkg, self.no_capture));
        }
        run_command(make_all_features_test_cmd(self.no_capture));
        for example in example_names() {
            run_command(make_example_cmd(&example));
        }
    }
}

fn make_package_no_default_test_cmd(package: &str, no_capture: bool) -> process::Command {
    let mut cmd = cargo();
    cmd.args(["test", "--package", package, "--no-default-features"]);
    if no_capture {
        cmd.args(["--", "--nocapture"]);
    }
    cmd
}

fn make_all_features_test_cmd(no_capture: bool) -> process::Command {
    let mut cmd = cargo();
    cmd.args(["test", "--workspace", "--exclude", "x", "--all-features"]);
    if no_capture {
        cmd.args(["--", "--nocapture"]);
    }
    cmd
}

fn example_names() -> Vec<String> {
    let manifest = Path::new(env!("CARGO_WORKSPACE_DIR")).join("Cargo.toml");
    let metadata = MetadataCommand::new()
        .manifest_path(manifest)
        .no_deps()
        .exec()
        .expect("failed to get cargo metadata");

    let mut names = Vec::new();
    for package in metadata.workspace_packages() {
        if package.name != "examples" {
            continue;
        }
        for target in &package.targets {
            if target.is_example() {
                names.push(target.name.clone());
            }
        }
    }
    names.sort();
    names
}

fn make_example_cmd(example: &str) -> process::Command {
    let mut cmd = cargo();
    cmd.args(["run", "--package", "examples", "--example", example]);
    cmd
}
