use std::process;

use clap::Parser;

use crate::cargo;
use crate::ensure_installed;
use crate::find_command;
use crate::run_command;

#[derive(Parser)]
pub struct CommandLint {
    #[arg(long, help = "Automatically apply lint and formatting suggestions.")]
    fix: bool,
}

impl CommandLint {
    pub fn run(self) {
        run_command(make_clippy_cmd(self.fix));
        run_command(make_format_cmd(self.fix));
        run_command(make_taplo_cmd(self.fix));
        run_command(make_typos_cmd());
    }
}

fn make_format_cmd(fix: bool) -> process::Command {
    let mut cmd = cargo();
    cmd.args(["+nightly", "fmt", "--all"]);
    if !fix {
        cmd.arg("--check");
    }
    cmd
}

fn make_clippy_cmd(fix: bool) -> process::Command {
    let mut cmd = cargo();
    cmd.args([
        "+nightly",
        "clippy",
        "--workspace",
        "--all-targets",
        "--all-features",
    ]);
    if fix {
        cmd.args(["--allow-staged", "--allow-dirty", "--fix"]);
    } else {
        cmd.args(["--", "-D", "warnings"]);
    }
    cmd
}

fn make_typos_cmd() -> process::Command {
    ensure_installed("typos", "typos-cli");
    find_command("typos")
}

fn make_taplo_cmd(fix: bool) -> process::Command {
    ensure_installed("taplo", "taplo-cli");
    let mut cmd = find_command("taplo");
    if fix {
        cmd.arg("format");
    } else {
        cmd.args(["format", "--check"]);
    }
    cmd
}
