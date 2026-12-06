package pluginmgr

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/lostproperty/othello/internal/config"
	_ "github.com/lostproperty/othello/internal/subscriber" // Register built-ins for InitFromConfig.
)

func makeTarGz(t *testing.T, filename string, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	if err := tw.WriteHeader(&tar.Header{
		Name: filename,
		Mode: 0o755,
		Size: int64(len(content)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatal(err)
	}
	_ = tw.Close()
	_ = gw.Close()
	return buf.Bytes()
}

func TestInstall_RegistryAndChecksumVerification(t *testing.T) {
	binContent := []byte("#!/bin/sh\necho '{\"ok\":true}'\n")
	archive := makeTarGz(t, "othello-sink-sns", binContent)
	goodSHA := sha256Hex(archive)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/othello-sink-sns.tar.gz":
			_, _ = w.Write(archive)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	platform := runtime.GOOS + "/" + runtime.GOARCH
	reg := Registry{
		SchemaVersion: 1,
		Plugins: map[string]RegistryEntry{
			"sns": {
				Name:     "sns",
				Official: true,
				Latest:   "v0.1.0",
				Versions: map[string]map[string]AssetTarget{
					"v0.1.0": {
						platform: {URL: srv.URL + "/othello-sink-sns.tar.gz", SHA256: goodSHA},
					},
				},
			},
		},
	}
	regFile := filepath.Join(t.TempDir(), "registry.json")
	regBytes, _ := json.Marshal(reg)
	_ = os.WriteFile(regFile, regBytes, 0o644)

	installDir := t.TempDir()

	// 1. Valid registry install + checksum verification.
	res, err := Install(context.Background(), InstallOptions{
		Spec:        "sns@v0.1.0",
		InstallDir:  installDir,
		RegistryRef: regFile,
	})
	if err != nil {
		t.Fatalf("Install from registry failed: %v", err)
	}
	if res.Name != "sns" || res.SHA256 != goodSHA {
		t.Fatalf("unexpected InstallResult: %+v", res)
	}
	gotBin, err := os.ReadFile(res.BinaryPath)
	if err != nil || !bytes.Equal(gotBin, binContent) {
		t.Fatalf("extracted binary mismatch: got=%q err=%v", string(gotBin), err)
	}

	// 2. Bad checksum must be rejected.
	_, err = Install(context.Background(), InstallOptions{
		Spec:        "sns@v0.1.0",
		SHA256:      "0000000000000000000000000000000000000000000000000000000000000000",
		InstallDir:  installDir,
		RegistryRef: regFile,
	})
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch error, got %v", err)
	}

	// 3. ListInstalled & Remove.
	list := ListInstalled([]string{installDir})
	if len(list) != 1 || list[0].Name != "sns" {
		t.Fatalf("unexpected ListInstalled: %+v", list)
	}
	if _, err := Remove("sns", installDir); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
	if len(ListInstalled([]string{installDir})) != 0 {
		t.Fatal("expected 0 installed plugins after Remove")
	}
}

func TestInstall_GitHubReleaseAndLocalScriptAndInit(t *testing.T) {
	// Mock GitHub Releases API + asset server.
	binBytes := []byte("#!/bin/sh\necho '{\"ok\":true}'\n")
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/acme/othello-sink-kafka/releases/latest":
			assetName := fmt.Sprintf("othello-sink-kafka_%s_%s", runtime.GOOS, runtime.GOARCH)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v1.0.0",
				"assets": []map[string]any{
					{"name": assetName, "browser_download_url": srvURL + "/download/" + assetName},
				},
			})
		default:
			if strings.HasPrefix(r.URL.Path, "/download/") {
				_, _ = w.Write(binBytes)
				return
			}
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	installDir := t.TempDir()

	// 1. Install from GitHub repo.
	res, err := Install(context.Background(), InstallOptions{
		Spec:       "acme/othello-sink-kafka",
		InstallDir: installDir,
		GitHubAPI:  srv.URL,
	})
	if err != nil {
		t.Fatalf("GitHub install failed: %v", err)
	}
	if res.Name != "kafka" {
		t.Fatalf("expected inferred name 'kafka', got %q", res.Name)
	}

	// 2. Test `othello init` installing a local script plugin declared in othello.yaml.
	localScript := filepath.Join(t.TempDir(), "my_sink.py")
	_ = os.WriteFile(localScript, []byte("#!/usr/bin/env python3\nprint('{\"ok\":true}')\n"), 0o644)

	yamlCfg := fmt.Sprintf(`
version: 1
plugins:
  custom_py:
    source: %q
subscribers:
  - name: "builtin-out"
    type: "stdout"
  - name: "py-sink"
    type: "custom_py"
`, localScript)

	cfg, _, err := config.LoadBytes([]byte(yamlCfg))
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}

	initResults, err := InitFromConfig(context.Background(), cfg, installDir, "", false, nil)
	if err != nil {
		t.Fatalf("InitFromConfig failed: %v", err)
	}
	if len(initResults) != 1 || initResults[0].Name != "custom_py" || initResults[0].Status != "installed" {
		t.Fatalf("unexpected InitFromConfig results: %+v", initResults)
	}

	// Second init run should report already_installed.
	initResults2, err := InitFromConfig(context.Background(), cfg, installDir, "", false, nil)
	if err != nil {
		t.Fatalf("second InitFromConfig failed: %v", err)
	}
	if initResults2[0].Status != "already_installed" {
		t.Fatalf("expected already_installed, got %+v", initResults2[0])
	}
}
