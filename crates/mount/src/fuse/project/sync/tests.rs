use super::{Duration, RETRY_CEILING, next_delay};

#[test]
fn spec_reconnect_002_backoff() {
    let interval = Duration::from_millis(100);
    let mut delay = interval;
    for millis in [200, 400, 800, 1600, 3200, 5000, 5000] {
        delay = next_delay(interval, delay, false);
        assert_eq!(delay, Duration::from_millis(millis));
    }
    assert_eq!(delay, RETRY_CEILING);
    assert_eq!(next_delay(interval, delay, true), interval);
    let long_interval = Duration::from_secs(60);
    assert_eq!(
        next_delay(long_interval, long_interval, false),
        long_interval
    );
}
