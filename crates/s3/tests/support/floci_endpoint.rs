pub fn validate(endpoint: &str) -> Result<(), &'static str> {
    let invalid = "expected an ephemeral loopback Floci endpoint";
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0 && *port != 4566)
        .ok_or(invalid)?;
    if endpoint != format!("http://127.0.0.1:{port}") {
        return Err(invalid);
    }
    Ok(())
}
