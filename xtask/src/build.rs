use std::process;

use clap::Parser;

use crate::cargo;
use crate::run_command;

#[derive(Parser)]
pub struct CommandBuild {
    #[arg(long, help = "Assert that `Cargo.lock` will remain unchanged.")]
    locked: bool,
}

impl CommandBuild {
    pub fn run(self) {
        run_command(make_build_cmd(self.locked));
    }
}

fn make_build_cmd(locked: bool) -> process::Command {
    let mut cmd = cargo();
    cmd.args([
        "build",
        "--workspace",
        "--exclude",
        "x",
        "--all-targets",
        "--all-features",
    ]);
    if locked {
        cmd.arg("--locked");
    }
    cmd
}
