package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

const clusterPollInterval = 10 * time.Second

// runningCluster is one watchIngresses goroutine and the kubeconfig content
// it was started with.
type runningCluster struct {
	cancel  context.CancelFunc
	done    chan struct{} // closed once its registry entries are removed
	content []byte
}

// clusterManager watches a directory of kubeconfig files and starts/stops
// one watchIngresses goroutine per file found. It is single-goroutine: all
// methods are called from run(), so no locking is needed on its maps.
type clusterManager struct {
	dir          string
	registry     *ServiceRegistry
	pollInterval time.Duration
	ingressIP    string // fallback IP for ingresses with no LB IP
	running      map[string]*runningCluster
	lastFailed   map[string]bool
}

func newClusterManager(dir string, registry *ServiceRegistry) *clusterManager {
	return &clusterManager{
		dir:          dir,
		registry:     registry,
		pollInterval: clusterPollInterval,
		running:      make(map[string]*runningCluster),
		lastFailed:   make(map[string]bool),
	}
}

// run polls the directory immediately, then on every pollInterval tick,
// until ctx is cancelled.
func (m *clusterManager) run(ctx context.Context) {
	m.poll(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(m.pollInterval):
			m.poll(ctx)
		}
	}
}

// poll reads the directory once, stopping clusters whose file disappeared,
// then starting new files and restarting any whose content changed.
func (m *clusterManager) poll(ctx context.Context) {
	entries, err := os.ReadDir(m.dir)
	if err != nil {
		log.Printf("failed to read kubeconfig dir %s: %v", m.dir, err)
		return
	}

	var paths []string
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		path := filepath.Join(m.dir, entry.Name())
		paths = append(paths, path)
		seen[path] = true
	}

	// Stop before starting, so a renamed file can reuse its label and hostnames.
	for path := range m.running {
		if !seen[path] {
			m.stopCluster(path)
			log.Printf("kubeconfig removed, stopped watching cluster %s (%s)", clusterLabel(path), path)
		}
	}
	for path := range m.lastFailed {
		if !seen[path] {
			delete(m.lastFailed, path)
		}
	}

	for _, path := range paths {
		if err := m.syncCluster(ctx, path); err != nil {
			if !m.lastFailed[path] {
				log.Printf("failed to load kubeconfig %s: %v", path, err)
				m.lastFailed[path] = true
			}
			continue
		}
		delete(m.lastFailed, path)
	}
}

// syncCluster makes the watcher for path match the file's current content.
// On error, a watcher already running for path is left alone.
func (m *clusterManager) syncCluster(ctx context.Context, path string) error {
	// Read before loading: if the file changes in between, the next poll
	// sees different content and reloads.
	content, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	old, isRunning := m.running[path]
	if isRunning && bytes.Equal(old.content, content) {
		return nil
	}

	label := clusterLabel(path)
	for other := range m.running {
		if other != path && clusterLabel(other) == label {
			return fmt.Errorf("cluster name %q already used by %s", label, other)
		}
	}

	config, err := clientcmd.BuildConfigFromFlags("", path)
	if err != nil {
		return err
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}

	if isRunning {
		log.Printf("kubeconfig changed, restarting cluster %s (%s)", label, path)
		m.stopCluster(path)
	} else {
		log.Printf("watching new cluster %s (%s)", label, path)
	}

	clusterCtx, cancel := context.WithCancel(ctx)
	c := &runningCluster{cancel: cancel, done: make(chan struct{}), content: content}
	m.running[path] = c
	go func() {
		defer close(c.done)
		watchIngresses(clusterCtx, clientset, m.registry, label, m.ingressIP)
		m.registry.removeCluster(label)
	}()
	return nil
}

// stopCluster cancels the watcher for path and waits until its mDNS entries
// are gone, so its cleanup can't wipe entries of a successor with the same label.
// ponytail: a slow LB hostname lookup in the watcher delays polling of other
// clusters; pass ctx to the lookup if that ever matters.
func (m *clusterManager) stopCluster(path string) {
	c := m.running[path]
	c.cancel()
	<-c.done
	delete(m.running, path)
}

// clusterLabel derives a cluster's registry/log label from its kubeconfig
// file name, e.g. "prod.yaml" -> "prod".
func clusterLabel(path string) string {
	base := filepath.Base(path)
	return strings.TrimSuffix(base, filepath.Ext(base))
}
