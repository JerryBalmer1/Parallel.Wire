// Package ctest holds tests that need a real, running container (docker or
// podman) with the linux wire binary in it. They are behind the build tag
// containertest and are run by `Invoke-Build TestContainer`, not by `go test ./...`:
//
//	WIRE_TEST_CONTAINER=<name> WIRE_TEST_RUNTIME=docker|podman [WIRE_TEST_WIREPATH=/wire] \
//	  go test -tags containertest -count=1 ./internal/ctest/...
//
// With the tag set and the environment missing the tests FAIL (never skip).
package ctest
