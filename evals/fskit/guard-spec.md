# Managed export for the isolated Blender lab

Run `just eval fskit recovery` for the offline check. For a live trial,
supply the external mount, meter and fixture first. Run `python3 guarded.py`
from the private trial directory with the dedicated `mnt-guard`
mounted, the meter running online, and exclusive use of the meter and mount.
Use an absent or empty `guard-output`. The job locks the meter log against
other instances of this guard. Other applications and lab jobs must stay off
this mount and meter while the guard owns them.

1. Start Blender with the factory settings and auto-execution disabled. Warm
   frame 1, save the 24-frame cut, and record its SHA-256. Make the saved
   project read-only. Create this job's outage flag exclusively, then render
   only frame 1153 as a still. This bounds the work even when the transport
   retries. Require the project checkpoint, the target frame marker and one
   or more fresh, ranged 503 responses for the movie after the fault cursor.
   A still left by this phase is evidence. It cannot become the export.
2. Remove only this job's outage flag and require the saved project to match
   its checkpoint. Record the meter byte cursor and Unix time before launching
   a separate Blender process to open the same project, check its source and
   export settings, and stage the 24-frame movie.
3. Require the clean process to finish with an explicit completion marker and
   no reported errors. Check every content row recorded after the rerender
   cursor for failures, including rows from requests already in flight. At
   least one successful movie range must also have started after the rerender
   timestamp. During the run require unique request IDs, the pinned movie
   SHA-256 on every content row, and exact successful range lengths. Require
   the mount and source identity,
   original meter log, and project identity and SHA-256 to hold until
   publication. Reject missing, truncated, or malformed evidence and any
   subprocess timeout.
4. Probe the staged file for one 640×360 video stream with 24 decoded frames at
   24 fps, and fully decode its video with fatal error handling. Require the
   pinned decoded video SHA-256 from a known-good online render. Keep
   that render as a control for an independent comparison.
5. Publish `accepted.mp4` atomically and without overwriting a result by
   linking the verified staging file. Every check precedes publication.
   Logs and candidates stay in the private output directory for diagnosis.
   The guard removes its outage flag on ordinary failure, timeout, SIGINT,
   SIGTERM or SIGHUP. A hard kill requires manual cleanup before a fresh run.

`test_guard.py` exercises the authorization to publish with mocked Blender
and media commands. A live run supplies the isolated mount and meter evidence;
compare its accepted decoded digest with the online control.
