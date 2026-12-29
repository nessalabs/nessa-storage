# Profile Linux FUSE requests

Run `just profile-fuse < capture.trace` as an ordinary user with a saved
tracefs `trace` snapshot on stdin. The report groups complete send/end pairs by
numeric FUSE opcode and includes counts, nonzero reply error counts, exact
elapsed totals and extrema, and p50, p95 and p99 bucket upper bounds. A partial,
duplicate, or overwritten capture fails without a report. Use short captures
of at most 500,000 requests. Test the parser with `just test fuse-profile`.

## Capture one connection

Use a disposable Linux mount and a privileged shell for the tracefs steps.
Identify the mount's connection ID. For a conventional Linux FUSE mount, check
that `findmnt -n -o MAJ:MIN --target "$mountpoint"` reports `0:<minor>` and
that the corresponding directory exists under `/sys/fs/fuse/connections`.
Set `connection` to that decimal minor and `capture` to a private output file
outside the mounted filesystem. Check that the tracefs instance exposes both
events and that each event's `format` has a `connection` field.

Create an instance in the privileged shell. The exit trap removes that
instance. The `mono` clock makes timestamps comparable across CPUs.

```sh
set -eu
umask 077
instance="/sys/kernel/tracing/instances/nessa-fuse-$$"
mkdir "$instance"
trap 'printf "0\n" > "$instance/tracing_on"; rmdir "$instance"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf '0\n' > "$instance/tracing_on"
printf 'mono\n' > "$instance/trace_clock"
for event in fuse_request_send fuse_request_end; do
    directory="$instance/events/fuse/$event"
    printf 'connection == %s\n' "$connection" > "$directory/filter"
    printf '1\n' > "$directory/enable"
done
: > "$instance/trace"
test "$(cat "/sys/fs/fuse/connections/$connection/waiting")" = 0
printf '1\n' > "$instance/tracing_on"
```

Run the workload in another shell as the mount owner. Keep unrelated activity
off the mount. After the workload has finished and the connection has drained,
stop recording, save the snapshot and exit the privileged shell.

```sh
test "$(cat "/sys/fs/fuse/connections/$connection/waiting")" = 0
printf '0\n' > "$instance/tracing_on"
cat "$instance/trace" > "$capture"
exit
```

Transfer the snapshot to the unprivileged analyst with restricted permissions.
If the parser rejects the trace for overwritten entries, shorten the run or
increase the instance's `buffer_size_kb` before recording. That setting
allocates space per CPU. An empty report means the capture contains no matching
requests. Check the connection filter and whether the workload reached FUSE.

## Read the results

Each elapsed sample spans the kernel send and end tracepoints. It can include
kernel queueing, userspace scheduling, mount and coordinator work, transport,
and object storage latency. It excludes work that never reaches the send
tracepoint, such as a kernel cache hit. A syscall can generate several FUSE
requests. Overlapping requests contribute their full durations, so the total may
exceed the workload's wall time.

Use scheduler or syscall traces to attribute CPU and wait time, and measure S3
traffic separately to attribute store latency. Request counts and elapsed times
alone do not identify those causes. Trace clock resolution and tracing overhead
can affect short measurements.
