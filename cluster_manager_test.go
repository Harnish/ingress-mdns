package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testKubeconfig = `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:1
    insecure-skip-tls-verify: true
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user: {}
`

func writeTestFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("failed to write %s: %v", path, err)
	}
	return path
}

func TestClusterManagerPollStartsAndStopsClusters(t *testing.T) {
	dir := t.TempDir()
	prodPath := writeTestFile(t, dir, "prod.yaml", testKubeconfig)

	registry := newServiceRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := newClusterManager(dir, registry)
	m.poll(ctx)

	if _, ok := m.running[prodPath]; !ok {
		t.Fatalf("expected %s to be running after first poll", prodPath)
	}
	if len(m.running) != 1 {
		t.Fatalf("expected 1 running cluster, got %d", len(m.running))
	}

	stagingPath := writeTestFile(t, dir, "staging.yaml", testKubeconfig)
	m.poll(ctx)

	if _, ok := m.running[stagingPath]; !ok {
		t.Fatalf("expected %s to be running after second poll", stagingPath)
	}
	if len(m.running) != 2 {
		t.Fatalf("expected 2 running clusters, got %d", len(m.running))
	}

	if err := os.Remove(prodPath); err != nil {
		t.Fatalf("failed to remove %s: %v", prodPath, err)
	}
	m.poll(ctx)

	if _, ok := m.running[prodPath]; ok {
		t.Fatalf("expected %s to be stopped after removal", prodPath)
	}
	if len(m.running) != 1 {
		t.Fatalf("expected 1 running cluster after removal, got %d", len(m.running))
	}
}

func TestClusterManagerPollSkipsInvalidKubeconfig(t *testing.T) {
	dir := t.TempDir()
	badPath := writeTestFile(t, dir, "bad.yaml", "not: [valid kubeconfig")

	registry := newServiceRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := newClusterManager(dir, registry)
	m.poll(ctx)

	if _, ok := m.running[badPath]; ok {
		t.Fatal("expected invalid kubeconfig to not be started")
	}
	if !m.lastFailed[badPath] {
		t.Fatal("expected invalid kubeconfig to be tracked as failed")
	}
}

func TestClusterManagerPollClearsLastFailedOnRemoval(t *testing.T) {
	dir := t.TempDir()
	badPath := writeTestFile(t, dir, "bad.yaml", "not: [valid kubeconfig")

	registry := newServiceRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := newClusterManager(dir, registry)
	m.poll(ctx)

	if !m.lastFailed[badPath] {
		t.Fatal("expected invalid kubeconfig to be tracked as failed")
	}

	if err := os.Remove(badPath); err != nil {
		t.Fatalf("failed to remove %s: %v", badPath, err)
	}
	m.poll(ctx)

	if m.lastFailed[badPath] {
		t.Fatalf("expected %s to be cleared from lastFailed after removal", badPath)
	}
}

func TestClusterLabel(t *testing.T) {
	got := clusterLabel("/etc/kubeconfigs/prod.yaml")
	want := "prod"
	if got != want {
		t.Fatalf("clusterLabel() = %q, want %q", got, want)
	}
}

func TestClusterManagerRunReturnsWhenContextCancelled(t *testing.T) {
	dir := t.TempDir()
	registry := newServiceRegistry()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before run() starts

	m := newClusterManager(dir, registry)

	done := make(chan struct{})
	go func() {
		m.run(ctx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected run() to return promptly when ctx is already cancelled")
	}
}

// fakeAPI serves an empty ingress list, holds watches open, and reports each
// request as "list <id>" or "watch <id>", where id is the kubeconfig's server
// path prefix (client-go drops tokens over plain HTTP, so they can't identify it).
func fakeAPI(t *testing.T) (url string, requests <-chan string) {
	t.Helper()
	ch := make(chan string, 100)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.Split(r.URL.Path, "/")[1]
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") != "" {
			w.(http.Flusher).Flush()
			ch <- "watch " + id
			<-r.Context().Done()
			return
		}
		ch <- "list " + id
		fmt.Fprint(w, `{"kind":"IngressList","apiVersion":"networking.k8s.io/v1","metadata":{"resourceVersion":"1"},"items":[]}`)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv.URL, ch
}

func kubeconfigFor(url, id string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- {name: test, cluster: {server: "%s/%s"}}
contexts:
- {name: test, context: {cluster: test, user: test}}
current-context: test
users:
- {name: test, user: {}}
`, url, id)
}

func waitRequest(t *testing.T, requests <-chan string, want string) {
	t.Helper()
	timeout := time.After(3 * time.Second)
	for {
		select {
		case got := <-requests:
			if got == want {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for request %q", want)
		}
	}
}

func TestClusterManagerPollReloadsChangedKubeconfig(t *testing.T) {
	dir := t.TempDir()
	url, requests := fakeAPI(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	registry := newServiceRegistry()
	m := newClusterManager(dir, registry)
	writeTestFile(t, dir, "prod.yaml", kubeconfigFor(url, "old"))
	m.poll(ctx)
	waitRequest(t, requests, "watch old")

	// Unchanged file: no restart.
	m.poll(ctx)
	select {
	case got := <-requests:
		t.Fatalf("unchanged kubeconfig caused request %q", got)
	case <-time.After(100 * time.Millisecond):
	}

	// Broken edit: the working watcher and its entries stay.
	registry.mu.Lock()
	registry.services["prod/ns/app"] = &entry{hosts: []string{"app.local"}}
	registry.mu.Unlock()
	path := writeTestFile(t, dir, "prod.yaml", "not: [valid kubeconfig")
	m.poll(ctx)
	registry.mu.Lock()
	_, kept := registry.services["prod/ns/app"]
	registry.mu.Unlock()
	if !kept || len(m.running) != 1 || !m.lastFailed[path] {
		t.Fatal("expected old watcher to keep running after a broken edit")
	}

	// Valid edit: new config is used.
	writeTestFile(t, dir, "prod.yaml", kubeconfigFor(url, "new"))
	m.poll(ctx)
	waitRequest(t, requests, "watch new")
	if len(m.running) != 1 || m.lastFailed[path] {
		t.Fatal("expected one healthy cluster after reload")
	}
}

// A renamed kubeconfig keeps its label, so the old watcher's cleanup must
// finish before the new watcher starts or it would wipe the new entries.
func TestClusterManagerPollRenameCleansUpBeforeStart(t *testing.T) {
	dir := t.TempDir()
	url, requests := fakeAPI(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	registry := newServiceRegistry()
	m := newClusterManager(dir, registry)
	oldPath := writeTestFile(t, dir, "prod.yaml", kubeconfigFor(url, "old"))
	m.poll(ctx)
	waitRequest(t, requests, "watch old")

	if err := os.Remove(oldPath); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, dir, "prod.yml", kubeconfigFor(url, "new"))

	registry.mu.Lock() // hold up the old watcher's cleanup
	polled := make(chan struct{})
	go func() {
		m.poll(ctx)
		close(polled)
	}()
	select {
	case got := <-requests:
		registry.mu.Unlock()
		<-polled
		t.Fatalf("new watcher sent %q before old one was cleaned up", got)
	case <-time.After(200 * time.Millisecond):
	}
	registry.mu.Unlock()
	<-polled
	waitRequest(t, requests, "watch new")
}

func TestClusterManagerPollRefusesDuplicateLabel(t *testing.T) {
	dir := t.TempDir()
	first := writeTestFile(t, dir, "prod.yaml", testKubeconfig)
	second := writeTestFile(t, dir, "prod.yml", testKubeconfig)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := newClusterManager(dir, newServiceRegistry())
	m.poll(ctx)
	if _, ok := m.running[first]; !ok || len(m.running) != 1 {
		t.Fatalf("expected only %s to run, got %d clusters", first, len(m.running))
	}

	if err := os.Remove(first); err != nil {
		t.Fatal(err)
	}
	m.poll(ctx)
	if _, ok := m.running[second]; !ok || len(m.running) != 1 {
		t.Fatalf("expected %s to take over the label", second)
	}
}
