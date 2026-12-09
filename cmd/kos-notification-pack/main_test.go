package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// withControllerImage sets the package's controller image for one case and
// restores it afterwards.
func withControllerImage(t *testing.T, value string) {
	t.Helper()
	previous := notification.ControllerImage
	notification.ControllerImage = value
	t.Cleanup(func() { notification.ControllerImage = previous })
}

// TestRun__writes_the_package_and_prints_its_digest verifies the command's
// success path exits 0, writes the archive to the named path and prints the
// digest (KOSD-C-17).
func TestRun__writes_the_package_and_prints_its_digest(t *testing.T) {
	withControllerImage(t, "registry.example.test/kos-notification@sha256:"+strings.Repeat("a", 64))
	out := filepath.Join(t.TempDir(), "dist", "kos-notification.tar.gz")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-out", out}, &stdout, &stderr); code != 0 {
		t.Fatalf("run exited %d, want 0: %s", code, stderr.String())
	}
	archive, err := os.ReadFile(out)
	if err != nil || len(archive) == 0 {
		t.Fatalf("the archive was not written: %v", err)
	}
	if !strings.Contains(stdout.String(), "package: "+out) {
		t.Errorf("stdout does not name the archive: %s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "digest: sha256:") {
		t.Errorf("stdout does not print the digest: %s", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Errorf("a complete package reported %q", stderr.String())
	}
}

// TestRun__warns_and_writes_when_no_controller_image_is_named verifies a
// package without a controller runtime is still produced, exits 0 and reports
// the omission (KOSD-C-18).
func TestRun__warns_and_writes_when_no_controller_image_is_named(t *testing.T) {
	withControllerImage(t, "")
	out := filepath.Join(t.TempDir(), "kos-notification.tar.gz")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-out", out}, &stdout, &stderr); code != 0 {
		t.Fatalf("run exited %d, want 0: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "warning: no --controller-image") {
		t.Errorf("stderr does not warn about the missing controller image: %s", stderr.String())
	}
	if _, err := os.Stat(out); err != nil {
		t.Errorf("the archive was not written: %v", err)
	}
}

// TestRun__exits_zero_for_requested_help verifies -h keeps the baseline
// behaviour: usage is printed and the exit code is 0.
func TestRun__exits_zero_for_requested_help(t *testing.T) {
	withControllerImage(t, "")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("run -h exited %d, want 0", code)
	}
	if !strings.Contains(stderr.String(), "Usage") {
		t.Errorf("run -h printed no usage: %q", stderr.String())
	}
}

// TestRun__exits_two_for_an_unknown_flag verifies an unusable invocation keeps
// the flag package's exit code 2 and writes no archive.
func TestRun__exits_two_for_an_unknown_flag(t *testing.T) {
	withControllerImage(t, "")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-unknown"}, &stdout, &stderr); code != 2 {
		t.Fatalf("run exited %d, want 2", code)
	}
	if stdout.Len() != 0 {
		t.Errorf("a rejected invocation printed %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "flag provided but not defined") {
		t.Errorf("stderr does not report the unknown flag: %q", stderr.String())
	}
}

// TestRun__exits_one_for_an_output_path_it_cannot_create verifies a write
// failure is a runtime failure (exit 1), not a usage error.
func TestRun__exits_one_for_an_output_path_it_cannot_create(t *testing.T) {
	withControllerImage(t, "")
	blocked := filepath.Join(t.TempDir(), "blocked")
	if err := os.WriteFile(blocked, []byte("x"), 0o644); err != nil {
		t.Fatalf("create the blocking file: %v", err)
	}
	var stdout, stderr bytes.Buffer
	code := run([]string{"-out", filepath.Join(blocked, "package.tar.gz")}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if stdout.Len() != 0 {
		t.Errorf("a failed pack printed %q", stdout.String())
	}
}
