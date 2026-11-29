package mr

//
// Unit tests for the transport helper in rpc.go.
//

import (
	"os"
	"testing"
)

// TestCoordinatorAddr: with MR_COORDINATOR unset (or empty) the coordinator
// uses the UNIX socket, as in the basic part; when it is set, TCP at that
// address.
func TestCoordinatorAddr(t *testing.T) {
	t.Setenv("MR_COORDINATOR", "") // restored when the test ends
	os.Unsetenv("MR_COORDINATOR")
	if n, a := coordinatorAddr(); n != "unix" || a != coordinatorSock() {
		t.Errorf("unset: got (%q, %q), want (\"unix\", %q)", n, a, coordinatorSock())
	}

	os.Setenv("MR_COORDINATOR", "")
	if n, a := coordinatorAddr(); n != "unix" || a != coordinatorSock() {
		t.Errorf("empty: got (%q, %q), want (\"unix\", %q)", n, a, coordinatorSock())
	}

	os.Setenv("MR_COORDINATOR", "10.0.0.5:7000")
	if n, a := coordinatorAddr(); n != "tcp" || a != "10.0.0.5:7000" {
		t.Errorf("set: got (%q, %q), want (\"tcp\", \"10.0.0.5:7000\")", n, a)
	}
}
