// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/manager"
)

// Controller-runtime reserves controller names for the life of a process.
// Run the second seed's controller in a separate copy of the race-enabled
// test binary. Send only the Helm account's connection details over stdin.
const runSeedController = "run-restoring-seed-controller"

type seedController struct {
	Options manager.Options
	Host    string
	CA      []byte
	Token   string
}

func TestMain(m *testing.M) {
	if len(os.Args) != 2 || os.Args[1] != runSeedController {
		os.Exit(m.Run())
	}
	if err := serveSeed(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func serveSeed() error {
	log.SetLogger(logr.Discard())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var s seedController
	if err := json.NewDecoder(os.Stdin).Decode(&s); err != nil {
		return errors.New("invalid controller input")
	}
	return s.Options.Run(ctx, &rest.Config{Host: s.Host, BearerToken: s.Token, TLSClientConfig: rest.TLSClientConfig{CAData: s.CA}})
}

func runTargetExtension(home string) extensionRunner {
	return func(opts manager.Options, ctx context.Context, config *rest.Config) error {
		path, err := os.Executable()
		if err != nil {
			return err
		}
		input, err := json.Marshal(seedController{Options: opts, Host: config.Host, CA: config.CAData, Token: config.BearerToken})
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, path, runSeedController)
		cmd.Env = []string{"HOME=" + home, "TMPDIR=" + home}
		cmd.Stdin = bytes.NewReader(input)
		cmd.Stderr = os.Stderr
		cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
		// Leave time for the parent to collect the exit status before its deadline.
		cmd.WaitDelay = 7 * time.Second
		err = cmd.Run()
		if err == nil && ctx.Err() == nil {
			return errors.New("target seed controller exited before shutdown")
		}
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil
		}
		return err
	}
}
