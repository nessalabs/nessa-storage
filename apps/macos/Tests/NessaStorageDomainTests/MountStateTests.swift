import NessaStorageDomain
import XCTest

final class MountStateTests: XCTestCase {
    func testStartWaitsForRegistration() {
        let idle = MountState()
        let starting = idle.applying(.launched).state

        XCTAssertEqual(idle.phase, .idle)
        XCTAssertEqual(starting.phase, .mounting)
        XCTAssertEqual(starting.applying(.observed(mounted: false, process: .running)).state, starting)

        let ready = starting.applying(.observed(mounted: true, process: .running))
        XCTAssertEqual(ready.state.phase, .mounted)
        XCTAssertEqual(ready.state.status, .mounted)
        XCTAssertNil(ready.action)
    }

    func testStartFailureReleasesSessionAndAllowsAnotherLaunch() {
        let starting = MountState().applying(.launched).state
        let failed = starting.applying(.observed(mounted: false, process: .exited(success: false)))

        XCTAssertEqual(failed.state.phase, .failed)
        XCTAssertEqual(failed.state.status, .mountFailed)
        XCTAssertEqual(failed.action, .releaseSession)
        XCTAssertEqual(failed.state.applying(.launched).state, starting)
    }

    func testBusyUnmountRestoresMountedStatusAndCanBeRetried() {
        let starting = MountState().applying(.launched).state
        let ready = starting.applying(.observed(mounted: true, process: .running)).state
        let requested = ready.applying(.unmountRequested).state

        XCTAssertEqual(requested.phase, .unmounting)
        XCTAssertEqual(requested.applying(.observed(mounted: true, process: .running)).action, .startUnmount)

        let busy = requested.applying(.unmountBusy)
        XCTAssertEqual(busy.state.phase, .mounted)
        XCTAssertEqual(busy.state.status, .unmountBusy)
        XCTAssertNil(busy.action)

        let retried = busy.state.applying(.unmountRequested).state
        XCTAssertEqual(retried.applying(.observed(mounted: false, process: .running)).action, .stopMountProcess)

        let finished = retried.applying(.observed(mounted: false, process: .exited(success: true)))
        XCTAssertEqual(finished.state.phase, .idle)
        XCTAssertEqual(finished.state.status, .unmounted)
        XCTAssertEqual(finished.action, .releaseSession)
    }
}
