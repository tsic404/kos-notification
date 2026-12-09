// Command kos-notification-pack writes the extension package through the SDK's
// one packing path (SDK-C-4) and prints the digest an install request names.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/tsic404/kos-notification/pkg/notification"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run packs one artifact and prints its path and digest. It returns the process
// exit code: 0 for success or a requested help, 2 for an unusable invocation
// (as the flag package does), and 1 for a packing failure.
func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("kos-notification-pack", flag.ContinueOnError)
	flags.SetOutput(stderr)
	out := flags.String("out",
		filepath.Join("dist", notification.Identifier+"-"+notification.Version+".tar.gz"),
		"package artifact path")
	controllerImage := flags.String("controller-image", notification.ControllerImage,
		"digest-pinned image the installation runs for the delivery controller; required for a release package")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	notification.ControllerImage = *controllerImage
	if notification.ControllerImage == "" {
		fmt.Fprintln(stderr, "warning: no --controller-image; the package declares no controller runtime")
	}

	pkg, archive, err := notification.Artifact()
	if err != nil {
		fmt.Fprintf(stderr, "pack %s: %v\n", notification.Identifier, err)
		return 1
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		fmt.Fprintf(stderr, "create %s: %v\n", filepath.Dir(*out), err)
		return 1
	}
	if err := os.WriteFile(*out, archive, 0o644); err != nil {
		fmt.Fprintf(stderr, "write %s: %v\n", *out, err)
		return 1
	}
	fmt.Fprintf(stdout, "package: %s\n", *out)
	fmt.Fprintf(stdout, "digest: %s\n", pkg.Digest)
	return 0
}
