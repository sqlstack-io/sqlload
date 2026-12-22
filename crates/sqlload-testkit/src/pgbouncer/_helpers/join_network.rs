//! Join a container to a Docker network.

/// Join container `id` to Docker network `network` as `alias`.
pub(crate) fn join_network(network: &str, id: &str, alias: &str) -> Result<(), String> {
    let output = std::process::Command::new("docker")
        .args(["network", "connect", "--alias", alias, network, id])
        .output()
        .map_err(|error| format!("cannot run docker: {error}"))?;
    match output.status.success() {
        true => Ok(()),
        false => Err(format!(
            "cannot join {id} to {network}: {}",
            String::from_utf8_lossy(&output.stderr)
        )),
    }
}
