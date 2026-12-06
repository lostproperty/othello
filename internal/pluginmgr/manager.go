// Package pluginmgr manages installation, verification, discovery, and config-driven
// initialization (`othello init`) of external Terraform-style Othello sink plugins
// (`othello-sink-<type>`).
package pluginmgr

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/plugin"
)

// DefaultRegistryURL points to Othello's official static plugin manifest.
// Override via OTHELLO_PLUGIN_REGISTRY or --registry (supports https:// URLs or local file paths).
const DefaultRegistryURL = "https://raw.githubusercontent.com/lostproperty/othello/main/plugins/registry.json"

// Registry represents the official or private JSON plugin manifest.
type Registry struct {
	SchemaVersion int                      `json:"schema_version"`
	Repository    string                   `json:"repository,omitempty"`
	Plugins       map[string]RegistryEntry `json:"plugins"`
}

// RegistryEntry describes one plugin in the registry manifest.
type RegistryEntry struct {
	Name        string                            `json:"name"`
	Description string                            `json:"description"`
	Official    bool                              `json:"official"`
	Repo        string                            `json:"repo,omitempty"`
	Latest      string                            `json:"latest,omitempty"`
	Versions    map[string]map[string]AssetTarget `json:"versions,omitempty"` // version -> "os/arch" -> AssetTarget
}

// AssetTarget points to a downloadable binary or .tar.gz archive plus its SHA-256 checksum.
type AssetTarget struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256,omitempty"`
}

// InstalledPlugin describes an external `othello-sink-*` plugin found on disk.
type InstalledPlugin struct {
	Name string
	Path string
}

// InstallOptions controls how a plugin is resolved, verified, and installed.
type InstallOptions struct {
	Spec        string // Official name ("sns", "sns@v0.1.0"), GitHub repo ("owner/repo@v1.0.0"), https:// URL, or local path
	Name        string // Optional explicit plugin type name (required for arbitrary URLs if not inferrable)
	Version     string // Optional version override
	SHA256      string // Optional expected SHA-256 hex digest
	InstallDir  string // Destination directory (defaults to ~/.othello/plugins or ./plugins)
	RegistryRef string // Optional registry URL or local JSON file path
	HTTPClient  *http.Client
	GitHubAPI   string // Overridable for testing (defaults to https://api.github.com)
}

// InstallResult summarizes a completed plugin installation.
type InstallResult struct {
	Name       string
	BinaryPath string
	Source     string
	SHA256     string
}

// InitResult summarizes one plugin checked/installed during `othello init`.
type InitResult struct {
	Name   string
	Status string // "installed" | "already_installed" | "builtin"
	Path   string
}

// DefaultInstallDir returns `./plugins` if local is true, otherwise `~/.othello/plugins`.
func DefaultInstallDir(local bool) (string, error) {
	if local {
		return filepath.Abs("./plugins")
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".othello", "plugins"), nil
}

// ListInstalled scans dirs (or defaults: ./plugins and ~/.othello/plugins) for `othello-sink-*` executables.
func ListInstalled(dirs []string) []InstalledPlugin {
	if len(dirs) == 0 {
		dirs = []string{"./plugins"}
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dirs = append(dirs, filepath.Join(home, ".othello", "plugins"))
		}
	}
	seen := map[string]bool{}
	var out []InstalledPlugin
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasPrefix(ent.Name(), "othello-sink-") {
				continue
			}
			full := filepath.Join(dir, ent.Name())
			info, err := os.Stat(full)
			if err != nil || info.Mode()&0o111 == 0 {
				continue
			}
			name := strings.TrimPrefix(ent.Name(), "othello-sink-")
			if !seen[name] {
				seen[name] = true
				out = append(out, InstalledPlugin{Name: name, Path: full})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Remove deletes an installed `othello-sink-<name>` binary from installDir.
func Remove(name, installDir string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("plugin name is required")
	}
	if installDir == "" {
		var err error
		installDir, err = DefaultInstallDir(false)
		if err != nil {
			return "", err
		}
	}
	target := filepath.Join(installDir, "othello-sink-"+name)
	if _, err := os.Stat(target); err != nil {
		return "", fmt.Errorf("plugin %q not found in %s", name, installDir)
	}
	if err := os.Remove(target); err != nil {
		return "", err
	}
	return target, nil
}

// LoadRegistry loads a plugin registry JSON manifest from an HTTP(S) URL or local file path.
func LoadRegistry(ctx context.Context, ref string, client *http.Client) (*Registry, error) {
	if ref == "" {
		if env := os.Getenv("OTHELLO_PLUGIN_REGISTRY"); env != "" {
			ref = env
		} else {
			ref = DefaultRegistryURL
		}
	}
	var raw []byte
	var err error
	if strings.HasPrefix(ref, "http://") || strings.HasPrefix(ref, "https://") {
		raw, err = fetchBytes(ctx, client, ref, nil)
	} else {
		raw, err = os.ReadFile(ref)
	}
	if err != nil {
		return nil, fmt.Errorf("load plugin registry %q: %w", ref, err)
	}
	var reg Registry
	if err := json.Unmarshal(raw, &reg); err != nil {
		return nil, fmt.Errorf("parse plugin registry %q: %w", ref, err)
	}
	return &reg, nil
}

// Install resolves, verifies, and installs an Othello sink plugin from:
//  1. Local script, binary, or Go package directory (`./path`, `/path`, `~/path`)
//  2. Direct HTTP(S) URL (`https://...`)
//  3. Any GitHub repository (`github.com/owner/repo[@ver]` or `owner/repo[@ver]`)
//  4. Official registry short name (`sns`, `snowflake@v0.1.0`)
func Install(ctx context.Context, opts InstallOptions) (*InstallResult, error) {
	if opts.Spec == "" {
		return nil, fmt.Errorf("plugin source/name is required")
	}
	if opts.InstallDir == "" {
		var err error
		opts.InstallDir, err = DefaultInstallDir(false)
		if err != nil {
			return nil, err
		}
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	if opts.GitHubAPI == "" {
		opts.GitHubAPI = "https://api.github.com"
	}

	spec := strings.TrimSpace(opts.Spec)

	// 1. Direct HTTP(S) URL
	if strings.HasPrefix(spec, "http://") || strings.HasPrefix(spec, "https://") {
		name := opts.Name
		if name == "" {
			name = inferNameFromURL(spec)
		}
		if name == "" {
			return nil, fmt.Errorf("cannot infer plugin name from URL %q; pass --name <type>", spec)
		}
		return installFromURL(ctx, opts.HTTPClient, name, spec, opts.SHA256, opts.InstallDir)
	}

	// 2. Local file or directory (script, binary, or Go package dir)
	if isLocalPath(spec) {
		return installFromLocal(ctx, spec, opts.Name, opts.InstallDir)
	}

	// Split optional @version suffix.
	base, ver := splitVersion(spec)
	if opts.Version != "" {
		ver = opts.Version
	}

	// 3. GitHub repo (`github.com/owner/repo` or `owner/repo`)
	if strings.HasPrefix(base, "github.com/") || strings.Count(base, "/") == 1 {
		repo := strings.TrimPrefix(base, "github.com/")
		name := opts.Name
		if name == "" {
			name = inferNameFromRepo(repo)
		}
		return installFromGitHub(ctx, opts.HTTPClient, opts.GitHubAPI, repo, ver, name, opts.SHA256, opts.InstallDir)
	}

	// 4. Official Registry short name (e.g. "sns", "snowflake@v0.1.0")
	name := base
	if opts.Name != "" {
		name = opts.Name
	}
	return installFromRegistry(ctx, opts.HTTPClient, opts.RegistryRef, base, ver, name, opts.SHA256, opts.InstallDir)
}

// InitFromConfig reads a parsed Othello config (`plugins:` + non-built-in `subscribers[].type`)
// and installs any missing external plugins (Terraform-style `othello init`).
func InitFromConfig(ctx context.Context, cfg *config.Config, installDir, registryRef string, upgrade bool, client *http.Client) ([]InitResult, error) {
	if installDir == "" {
		var err error
		installDir, err = DefaultInstallDir(false)
		if err != nil {
			return nil, err
		}
	}

	// Build desired plugin map: explicit `plugins:` declarations + any referenced subscriber types.
	desired := map[string]config.PluginDecl{}
	for name, decl := range cfg.Plugins {
		desired[name] = decl
	}
	for _, s := range cfg.Subscribers {
		if _, isBuiltIn := plugin.LookupSink(s.Type); isBuiltIn {
			continue
		}
		if _, exists := desired[s.Type]; !exists {
			desired[s.Type] = config.PluginDecl{}
		}
	}

	names := make([]string, 0, len(desired))
	for k := range desired {
		names = append(names, k)
	}
	sort.Strings(names)

	installed := map[string]string{}
	for _, p := range ListInstalled([]string{installDir}) {
		installed[p.Name] = p.Path
	}

	var results []InitResult
	for _, name := range names {
		if _, isBuiltIn := plugin.LookupSink(name); isBuiltIn {
			results = append(results, InitResult{Name: name, Status: "builtin"})
			continue
		}
		if existingPath, ok := installed[name]; ok && !upgrade {
			results = append(results, InitResult{Name: name, Status: "already_installed", Path: existingPath})
			continue
		}

		decl := desired[name]
		spec := decl.Source
		if spec == "" {
			spec = name
		}
		res, err := Install(ctx, InstallOptions{
			Spec:        spec,
			Name:        name,
			Version:     decl.Version,
			SHA256:      decl.SHA256,
			InstallDir:  installDir,
			RegistryRef: registryRef,
			HTTPClient:  client,
		})
		if err != nil {
			return results, fmt.Errorf("install plugin %q: %w", name, err)
		}
		results = append(results, InitResult{Name: name, Status: "installed", Path: res.BinaryPath})
	}
	return results, nil
}

func installFromRegistry(ctx context.Context, client *http.Client, registryRef, pluginKey, version, destName, overrideSHA, installDir string) (*InstallResult, error) {
	reg, err := LoadRegistry(ctx, registryRef, client)
	if err != nil {
		return nil, err
	}
	entry, ok := reg.Plugins[pluginKey]
	if !ok {
		return nil, fmt.Errorf("plugin %q not found in registry (you can also install from a GitHub repo `owner/repo`, HTTPS URL, or local path)", pluginKey)
	}
	if version == "" || version == "latest" {
		version = entry.Latest
	}
	platform := runtime.GOOS + "/" + runtime.GOARCH
	verMap, ok := entry.Versions[version]
	if !ok {
		return nil, fmt.Errorf("plugin %q version %q has no published binaries in registry yet (available versions: %d)", pluginKey, version, len(entry.Versions))
	}
	target, ok := verMap[platform]
	if !ok {
		return nil, fmt.Errorf("plugin %q@%s has no binary for %s", pluginKey, version, platform)
	}
	expectedSHA := target.SHA256
	if overrideSHA != "" {
		expectedSHA = overrideSHA
	}
	return installFromURL(ctx, client, destName, target.URL, expectedSHA, installDir)
}

func installFromGitHub(ctx context.Context, client *http.Client, apiBase, repo, version, destName, expectedSHA, installDir string) (*InstallResult, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/releases/latest", strings.TrimRight(apiBase, "/"), repo)
	if version != "" && version != "latest" {
		endpoint = fmt.Sprintf("%s/repos/%s/releases/tags/%s", strings.TrimRight(apiBase, "/"), repo, version)
	}
	headers := map[string]string{
		"Accept":     "application/vnd.github+json",
		"User-Agent": "othello-plugin-installer/1",
	}
	if tok := os.Getenv("GITHUB_TOKEN"); tok != "" {
		headers["Authorization"] = "Bearer " + tok
	}

	raw, err := fetchBytes(ctx, client, endpoint, headers)
	if err != nil {
		return nil, fmt.Errorf("query GitHub release %s: %w", repo, err)
	}
	var release struct {
		TagName string `json:"tag_name"`
		Assets  []struct {
			Name               string `json:"name"`
			BrowserDownloadURL string `json:"browser_download_url"`
		} `json:"assets"`
	}
	if err := json.Unmarshal(raw, &release); err != nil {
		return nil, fmt.Errorf("parse GitHub release JSON: %w", err)
	}

	goos := strings.ToLower(runtime.GOOS)
	goarch := strings.ToLower(runtime.GOARCH)
	var downloadURL string
	for _, a := range release.Assets {
		lower := strings.ToLower(a.Name)
		if strings.Contains(lower, goos) && strings.Contains(lower, goarch) {
			downloadURL = a.BrowserDownloadURL
			break
		}
	}
	if downloadURL == "" {
		return nil, fmt.Errorf("no release asset matching %s/%s found in %s (%s)", goos, goarch, repo, release.TagName)
	}
	return installFromURL(ctx, client, destName, downloadURL, expectedSHA, installDir)
}

func installFromURL(ctx context.Context, client *http.Client, destName, rawURL, expectedSHA, installDir string) (*InstallResult, error) {
	headers := map[string]string{"User-Agent": "othello-plugin-installer/1"}
	if tok := os.Getenv("GITHUB_TOKEN"); tok != "" && strings.Contains(rawURL, "github.com") {
		headers["Authorization"] = "Bearer " + tok
	}
	data, err := fetchBytes(ctx, client, rawURL, headers)
	if err != nil {
		return nil, err
	}

	actualSHA := sha256Hex(data)
	if expectedSHA != "" && !strings.EqualFold(strings.TrimSpace(expectedSHA), actualSHA) {
		return nil, fmt.Errorf("checksum mismatch for %s: expected %s, got %s", rawURL, expectedSHA, actualSHA)
	}

	binBytes := data
	lowerURL := strings.ToLower(rawURL)
	if strings.HasSuffix(lowerURL, ".tar.gz") || strings.HasSuffix(lowerURL, ".tgz") {
		extracted, err := extractBinaryFromTarGz(data, "othello-sink-"+destName)
		if err != nil {
			return nil, fmt.Errorf("extract tar.gz from %s: %w", rawURL, err)
		}
		binBytes = extracted
	}

	destPath, err := writeExecutableAtomic(installDir, "othello-sink-"+destName, binBytes)
	if err != nil {
		return nil, err
	}
	return &InstallResult{
		Name:       destName,
		BinaryPath: destPath,
		Source:     rawURL,
		SHA256:     actualSHA,
	}, nil
}

func installFromLocal(ctx context.Context, localSpec, explicitName, installDir string) (*InstallResult, error) {
	expanded := localSpec
	if strings.HasPrefix(expanded, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			expanded = filepath.Join(home, expanded[2:])
		}
	}
	absPath, err := filepath.Abs(expanded)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return nil, fmt.Errorf("local plugin %q: %w", localSpec, err)
	}

	name := explicitName
	if name == "" {
		base := filepath.Base(absPath)
		base = strings.TrimSuffix(base, filepath.Ext(base))
		name = strings.TrimPrefix(base, "othello-sink-")
	}
	if name == "" {
		return nil, fmt.Errorf("cannot infer plugin name from %q; pass --name <type>", localSpec)
	}

	if info.IsDir() {
		// Compile local Go plugin directory into installDir/othello-sink-<name>.
		if err := os.MkdirAll(installDir, 0o755); err != nil {
			return nil, err
		}
		destPath := filepath.Join(installDir, "othello-sink-"+name)
		tmpPath := destPath + ".tmp"
		cmd := exec.CommandContext(ctx, "go", "build", "-o", tmpPath, ".")
		cmd.Dir = absPath
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			_ = os.Remove(tmpPath)
			return nil, fmt.Errorf("go build plugin %q failed: %w (%s)", absPath, err, strings.TrimSpace(stderr.String()))
		}
		if err := os.Chmod(tmpPath, 0o755); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		if err := os.Rename(tmpPath, destPath); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		built, _ := os.ReadFile(destPath)
		return &InstallResult{
			Name:       name,
			BinaryPath: destPath,
			Source:     absPath,
			SHA256:     sha256Hex(built),
		}, nil
	}

	data, err := os.ReadFile(absPath)
	if err != nil {
		return nil, err
	}
	destPath, err := writeExecutableAtomic(installDir, "othello-sink-"+name, data)
	if err != nil {
		return nil, err
	}
	return &InstallResult{
		Name:       name,
		BinaryPath: destPath,
		Source:     absPath,
		SHA256:     sha256Hex(data),
	}, nil
}

func writeExecutableAtomic(dir, filename string, data []byte) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("mkdir %s: %w", dir, err)
	}
	dest := filepath.Join(dir, filename)
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o755); err != nil {
		return "", err
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return dest, nil
}

func extractBinaryFromTarGz(archive []byte, preferredName string) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	var fallback []byte
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		base := filepath.Base(hdr.Name)
		content, err := io.ReadAll(io.LimitReader(tr, 256*1024*1024))
		if err != nil {
			return nil, err
		}
		if base == preferredName || strings.HasPrefix(base, "othello-sink-") {
			return content, nil
		}
		if fallback == nil && !strings.HasSuffix(base, ".md") && !strings.HasSuffix(base, ".txt") && base != "LICENSE" {
			fallback = content
		}
	}
	if fallback != nil {
		return fallback, nil
	}
	return nil, fmt.Errorf("no executable binary found in archive")
}

func fetchBytes(ctx context.Context, client *http.Client, rawURL string, headers map[string]string) ([]byte, error) {
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d fetching %s", resp.StatusCode, rawURL)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 256*1024*1024))
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func isLocalPath(s string) bool {
	if strings.HasPrefix(s, "./") || strings.HasPrefix(s, "../") || strings.HasPrefix(s, "/") || strings.HasPrefix(s, "~/") {
		return true
	}
	_, err := os.Stat(s)
	return err == nil
}

func splitVersion(spec string) (string, string) {
	idx := strings.LastIndex(spec, "@")
	if idx <= 0 {
		return spec, ""
	}
	return spec[:idx], spec[idx+1:]
}

func inferNameFromRepo(repo string) string {
	parts := strings.Split(strings.TrimRight(repo, "/"), "/")
	last := parts[len(parts)-1]
	return strings.TrimPrefix(last, "othello-sink-")
}

func inferNameFromURL(rawURL string) string {
	base := filepath.Base(rawURL)
	if strings.HasPrefix(base, "othello-sink-") {
		rest := strings.TrimPrefix(base, "othello-sink-")
		for _, suffix := range []string{".tar.gz", ".tgz", "_darwin_arm64", "_darwin_amd64", "_linux_amd64", "_linux_arm64", "-darwin-arm64", "-darwin-amd64", "-linux-amd64", "-linux-arm64"} {
			rest = strings.TrimSuffix(rest, suffix)
		}
		return rest
	}
	return ""
}
