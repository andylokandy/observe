// Copyright 2026 andylokandy
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
            "observe-macros",
            "observe-otel",
            "observe-snapshot",
            "observe-tracing",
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
