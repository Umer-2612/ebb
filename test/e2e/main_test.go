//go:build e2e

// Package e2e runs ebb against a real kind cluster: it installs the
// controller and the example chat app, holds open WebSocket sessions through
// a rollout or a spot interruption notice, and checks that every session
// ended with a clean close.
package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/envfuncs"
	"sigs.k8s.io/e2e-framework/support/kind"
)

const (
	controllerImage = "ghcr.io/umer-2612/ebb:dev"
	chatImage       = "ghcr.io/umer-2612/ebb-chat:dev"
)

var (
	testenv  env.Environment
	repoRoot = filepath.Join("..", "..")
)

func TestMain(m *testing.M) {
	cfg := envconf.New()
	testenv = env.NewWithConfig(cfg)

	cluster := os.Getenv("E2E_KIND_CLUSTER")
	keep := cluster != ""
	if cluster == "" {
		cluster = envconf.RandomName("ebb-e2e", 16)
	}
	// Three workers, so one can be interrupted while the others serve.
	kindConfig := filepath.Join(repoRoot, "hack", "kind-spot-config.yaml")

	testenv.Setup(
		envfuncs.CreateClusterWithConfig(kind.NewProvider(), cluster, kindConfig),
		envfuncs.LoadImageToCluster(cluster, controllerImage),
		envfuncs.LoadImageToCluster(cluster, chatImage),
		kubectlApply(filepath.Join(repoRoot, "config", "default")),
		kubectl("-n", "ebb-system", "rollout", "status", "deploy/ebb-controller", "--timeout=180s"),
	)
	if !keep {
		testenv.Finish(envfuncs.DestroyCluster(cluster))
	}
	os.Exit(testenv.Run(m))
}

// kubectl runs kubectl against the test cluster.
func kubectl(args ...string) env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		return ctx, runKubectl(cfg, args...)
	}
}

func kubectlApply(kustomizeDir string) env.Func {
	return kubectl("apply", "-k", kustomizeDir)
}

func runKubectl(cfg *envconf.Config, args ...string) error {
	full := append([]string{"--kubeconfig", cfg.KubeconfigFile()}, args...)
	out, err := exec.Command("kubectl", full...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("kubectl %v: %w\n%s", args, err, out)
	}
	return nil
}
