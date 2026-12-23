package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"lumichera_storage_s3/internal/sdk/core/storageschema"
)

var fixedZipTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type pluginManifest struct {
	SchemaVersion          int                   `json:"schema_version"`
	ID                     string                `json:"id"`
	Kind                   string                `json:"kind"`
	Type                   string                `json:"type"`
	Name                   string                `json:"name"`
	Version                string                `json:"version"`
	Author                 string                `json:"author"`
	Homepage               string                `json:"homepage"`
	Description            string                `json:"description"`
	Icon                   string                `json:"icon,omitempty"`
	ProtocolVersion        string                `json:"protocol_version"`
	StorageProtocolVersion string                `json:"storage_protocol_version"`
	StorageType            string                `json:"storage_type"`
	ConfigSchema           string                `json:"config_schema"`
	Mode                   string                `json:"mode"`
	Compatibility          manifestCompatibility `json:"compatibility"`
	Health                 manifestHealth        `json:"health"`
	Runtime                manifestRuntime       `json:"runtime"`
	Transport              manifestTransport     `json:"transport"`
}

type manifestCompatibility struct {
	OS                []string `json:"os,omitempty"`
	Arch              []string `json:"arch,omitempty"`
	MinServiceVersion string   `json:"min_service_version,omitempty"`
	MaxServiceVersion string   `json:"max_service_version,omitempty"`
}

type manifestHealth struct {
	IntervalSec     int `json:"interval_sec,omitempty"`
	TimeoutSec      int `json:"timeout_sec,omitempty"`
	ReadyTimeoutSec int `json:"ready_timeout_sec,omitempty"`
}

type manifestRuntime struct {
	EnvType       string            `json:"env_type"`
	Command       string            `json:"command"`
	Args          []string          `json:"args"`
	Workdir       string            `json:"workdir,omitempty"`
	Env           map[string]string `json:"env,omitempty"`
	CheckArgs     []string          `json:"check_args,omitempty"`
	RequiredFiles []string          `json:"required_files,omitempty"`
	AutoStart     *bool             `json:"auto_start,omitempty"`
}

type manifestTransport struct {
	Protocol string `json:"protocol"`
	Version  string `json:"version"`
	Security string `json:"security"`
}

type releaseAssetsDoc struct {
	SchemaVersion int                    `json:"schema_version"`
	Artifacts     []releaseAssetArtifact `json:"artifacts"`
}

type releaseAssetArtifact struct {
	File              string `json:"file"`
	OS                string `json:"os"`
	Arch              string `json:"arch"`
	MinServiceVersion string `json:"min_service_version"`
	MaxServiceVersion string `json:"max_service_version"`
}

type targetPlatform struct {
	OS   string
	Arch string
}

func (t targetPlatform) String() string {
	return t.OS + "/" + t.Arch
}

func (t targetPlatform) DirName() string {
	return t.OS + "-" + t.Arch
}

func (t targetPlatform) IsUnix() bool {
	switch t.OS {
	case "linux", "darwin", "freebsd", "openbsd", "netbsd":
		return true
	default:
		return false
	}
}

type packagedArtifactSummary struct {
	Target       string `json:"target"`
	ZipPath      string `json:"zip_path"`
	ZipFile      string `json:"zip_file"`
	ZipSize      int64  `json:"zip_size"`
	ZipSHA256    string `json:"zip_sha256"`
	BinaryFile   string `json:"binary_file"`
	BinarySHA256 string `json:"binary_sha256"`
	ManifestSHA  string `json:"manifest_sha256"`
}

type packageSummary struct {
	PluginID            string                    `json:"plugin_id"`
	Version             string                    `json:"version"`
	SchemaSHA256        string                    `json:"schema_sha256"`
	IconSHA256          string                    `json:"icon_sha256,omitempty"`
	ReleaseAssetsPath   string                    `json:"release_assets_path"`
	ReleaseAssetsSHA256 string                    `json:"release_assets_sha256"`
	Artifacts           []packagedArtifactSummary `json:"artifacts"`
}

func main() {
	manifestPath := flag.String("manifest", "manifest.json", "path to base manifest.json")
	distDir := flag.String("dist", "dist", "output directory for ZIP packages and release-assets.json")
	stagingDir := flag.String("staging", filepath.Join("dist", "staging"), "staging directory for per-target binaries and manifests")
	targetsRaw := flag.String("targets", "windows/amd64,linux/amd64,linux/arm64", "comma-separated list of os/arch targets")
	mode := flag.String("mode", "package", "operation mode: stage or package")
	flag.Parse()

	if err := run(*mode, *manifestPath, *distDir, *stagingDir, *targetsRaw); err != nil {
		fmt.Fprintf(os.Stderr, "pack: %v\n", err)
		os.Exit(1)
	}
}

func run(mode, manifestPath, distDir, stagingDir, targetsRaw string) error {
	baseManifest, err := loadAndValidateBaseManifest(manifestPath)
	if err != nil {
		return err
	}
	schemaPath := filepath.Join(filepath.Dir(manifestPath), baseManifest.ConfigSchema)
	schemaBytes, schemaSHA, err := loadAndValidateSchema(schemaPath, baseManifest.StorageType)
	if err != nil {
		return err
	}
	iconBytes, iconSHA, err := loadAndValidateIcon(filepath.Dir(manifestPath), baseManifest)
	if err != nil {
		return err
	}
	targets, err := parseTargets(targetsRaw, baseManifest.Compatibility)
	if err != nil {
		return err
	}

	switch mode {
	case "stage":
		for _, target := range targets {
			if _, err := stageTargetFiles(stagingDir, baseManifest, schemaBytes, iconBytes, target); err != nil {
				return err
			}
		}
		return nil
	case "package":
		summary, err := packageTargets(distDir, stagingDir, baseManifest, schemaBytes, schemaSHA, iconBytes, iconSHA, targets)
		if err != nil {
			return err
		}
		out, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(out))
		return nil
	default:
		return fmt.Errorf("unsupported mode %q (expected stage or package)", mode)
	}
}

func loadAndValidateBaseManifest(path string) (pluginManifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return pluginManifest{}, fmt.Errorf("read manifest %q: %w", path, err)
	}
	if hasUTF8BOM(raw) {
		return pluginManifest{}, errors.New("manifest.json must be UTF-8 without BOM")
	}

	var topKeys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &topKeys); err != nil {
		return pluginManifest{}, fmt.Errorf("parse manifest JSON: %w", err)
	}
	if _, legacy := topKeys["storage_drivers"]; legacy {
		return pluginManifest{}, errors.New("manifest must not declare legacy storage_drivers")
	}
	if rawHealth, ok := topKeys["health"]; ok {
		var healthKeys map[string]json.RawMessage
		if err := json.Unmarshal(rawHealth, &healthKeys); err != nil {
			return pluginManifest{}, fmt.Errorf("parse manifest health: %w", err)
		}
		if _, hasPath := healthKeys["path"]; hasPath {
			return pluginManifest{}, errors.New("managed Storage manifest must omit health.path")
		}
	}

	var m pluginManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return pluginManifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	if err := validateManifestFields(&m); err != nil {
		return pluginManifest{}, err
	}
	return m, nil
}

func validateManifestFields(m *pluginManifest) error {
	if m.SchemaVersion != 1 {
		return fmt.Errorf("manifest schema_version must be 1, got %d", m.SchemaVersion)
	}
	if strings.TrimSpace(m.ID) == "" {
		return errors.New("manifest id is required")
	}
	if m.Kind != "expand" {
		return fmt.Errorf("manifest kind must be expand, got %q", m.Kind)
	}
	if m.Type != "Storage" {
		return fmt.Errorf("manifest type must be Storage, got %q", m.Type)
	}
	if strings.TrimSpace(m.Name) == "" || len(m.Name) > 32 {
		return errors.New("manifest name must be non-empty and <= 32 UTF-8 bytes")
	}
	if err := validateReleaseSemVer(m.Version); err != nil {
		return fmt.Errorf("manifest version invalid: %w", err)
	}
	if m.ProtocolVersion != "1" {
		return fmt.Errorf("manifest protocol_version must be \"1\", got %q", m.ProtocolVersion)
	}
	if m.StorageProtocolVersion != "1" {
		return fmt.Errorf("manifest storage_protocol_version must be \"1\", got %q", m.StorageProtocolVersion)
	}
	if strings.TrimSpace(m.StorageType) == "" || strings.EqualFold(strings.TrimSpace(m.StorageType), "local") {
		return fmt.Errorf("manifest storage_type invalid: %q", m.StorageType)
	}
	if m.Mode != "managed" {
		return fmt.Errorf("manifest mode must be managed, got %q", m.Mode)
	}
	if m.ConfigSchema != "config.schema.json" {
		return fmt.Errorf("manifest config_schema must be config.schema.json, got %q", m.ConfigSchema)
	}
	if m.Icon != "" {
		if err := validateIconPath(m.Icon); err != nil {
			return err
		}
	}
	if m.Transport.Protocol != "grpc" || m.Transport.Version != "1" || m.Transport.Security != "mtls" {
		return errors.New("manifest transport must be grpc/1/mtls")
	}
	if strings.TrimSpace(m.Compatibility.MinServiceVersion) == "" {
		return errors.New("manifest compatibility.min_service_version is required for Storage")
	}
	minVer, err := parseStrictTriple(m.Compatibility.MinServiceVersion)
	if err != nil {
		return fmt.Errorf("manifest compatibility.min_service_version invalid: %w", err)
	}
	if compareTriple(minVer, [3]int{1, 5, 0}) < 0 {
		return fmt.Errorf("manifest compatibility.min_service_version must be >= 1.5.0, got %q", m.Compatibility.MinServiceVersion)
	}
	if strings.TrimSpace(m.Compatibility.MaxServiceVersion) != "" {
		maxVer, err := parseStrictTriple(m.Compatibility.MaxServiceVersion)
		if err != nil {
			return fmt.Errorf("manifest compatibility.max_service_version invalid: %w", err)
		}
		if compareTriple(minVer, maxVer) > 0 {
			return fmt.Errorf("manifest compatibility min_service_version %q > max_service_version %q",
				m.Compatibility.MinServiceVersion, m.Compatibility.MaxServiceVersion)
		}
	}
	if m.Runtime.EnvType != "binary" {
		return fmt.Errorf("manifest runtime.env_type must be binary, got %q", m.Runtime.EnvType)
	}
	if strings.TrimSpace(m.Runtime.Command) == "" {
		return errors.New("manifest runtime.command is required")
	}
	if m.Runtime.AutoStart != nil && !*m.Runtime.AutoStart {
		return errors.New("manifest runtime.auto_start must not be false")
	}
	var hasPort, hasBootstrap bool
	for _, arg := range m.Runtime.Args {
		low := strings.ToLower(strings.TrimSpace(arg))
		if strings.Contains(arg, "${PORT}") {
			hasPort = true
		}
		if low == "--bootstrap-stdin" {
			hasBootstrap = true
		}
		if low == "--token" || low == "-token" || strings.HasPrefix(low, "--token=") || strings.HasPrefix(low, "-token=") ||
			strings.Contains(arg, "${TOKEN}") || low == "--service-url" || strings.HasPrefix(low, "--service-url=") ||
			strings.Contains(arg, "${SERVICE_URL}") || low == "--register" {
			return fmt.Errorf("manifest runtime.args contains forbidden legacy arg %q", arg)
		}
	}
	if !hasPort || !hasBootstrap {
		return errors.New("manifest runtime.args must include ${PORT} and --bootstrap-stdin")
	}
	baseCmd := stripExeSuffix(m.Runtime.Command)
	var hasCmd, hasSchema bool
	for _, rf := range m.Runtime.RequiredFiles {
		if stripExeSuffix(rf) == baseCmd {
			hasCmd = true
		}
		if rf == m.ConfigSchema {
			hasSchema = true
		}
	}
	if !hasCmd {
		return errors.New("manifest runtime.required_files must include command")
	}
	if !hasSchema {
		return errors.New("manifest runtime.required_files must include config_schema")
	}
	return nil
}

func loadAndValidateSchema(path, expectedDriver string) ([]byte, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("read config schema %q: %w", path, err)
	}
	if hasUTF8BOM(raw) {
		return nil, "", errors.New("config schema must be UTF-8 without BOM")
	}
	if bytes.IndexByte(raw, '\r') >= 0 {
		return nil, "", errors.New("config schema must use LF line endings")
	}
	compiled, err := storageschema.Parse(raw, expectedDriver)
	if err != nil {
		return nil, "", fmt.Errorf("validate config schema: %w", err)
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	if compiled.SHA256 != digest {
		return nil, "", fmt.Errorf("config schema sha256 mismatch: compiled=%s raw=%s", compiled.SHA256, digest)
	}
	return raw, digest, nil
}

func validateIconPath(raw string) error {
	if raw != strings.TrimSpace(raw) || raw == "" {
		return fmt.Errorf("manifest icon path %q must not have surrounding whitespace", raw)
	}
	if strings.Contains(raw, "..") || strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, `\`) || strings.Contains(raw, ":") || strings.Contains(raw, `\`) {
		return fmt.Errorf("manifest icon path %q must be a safe POSIX relative path", raw)
	}
	if !strings.HasSuffix(strings.ToLower(raw), ".png") {
		return fmt.Errorf("manifest icon %q must be a PNG file for official Registry distribution", raw)
	}
	return nil
}

func loadAndValidateIcon(baseDir string, m pluginManifest) ([]byte, string, error) {
	if m.Icon == "" {
		return nil, "", nil
	}
	if err := validateIconPath(m.Icon); err != nil {
		return nil, "", err
	}
	path := filepath.Join(baseDir, filepath.FromSlash(m.Icon))
	info, err := os.Lstat(path)
	if err != nil {
		return nil, "", fmt.Errorf("stat icon %q: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return nil, "", fmt.Errorf("icon %q must be a regular file", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("read icon %q: %w", path, err)
	}
	if len(raw) == 0 || len(raw) > 1<<20 {
		return nil, "", fmt.Errorf("icon %q size must be between 1 byte and 1 MiB, got %d", path, len(raw))
	}
	pngSig := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a}
	if len(raw) < 33 || !bytes.Equal(raw[:8], pngSig) {
		return nil, "", fmt.Errorf("icon %q must be a valid PNG", path)
	}
	if binary.BigEndian.Uint32(raw[8:12]) != 13 || string(raw[12:16]) != "IHDR" {
		return nil, "", fmt.Errorf("icon %q missing valid PNG IHDR chunk", path)
	}
	expectedCRC := binary.BigEndian.Uint32(raw[29:33])
	if actualCRC := crc32.ChecksumIEEE(raw[12:29]); actualCRC != expectedCRC {
		return nil, "", fmt.Errorf("icon %q PNG IHDR CRC32 mismatch: got %08x want %08x", path, actualCRC, expectedCRC)
	}
	width := int(binary.BigEndian.Uint32(raw[16:20]))
	height := int(binary.BigEndian.Uint32(raw[20:24]))
	if width < 1 || width > 1024 || height < 1 || height > 1024 {
		return nil, "", fmt.Errorf("icon %q dimensions %dx%d must be within 1..1024", path, width, height)
	}
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), nil
}

func parseTargets(raw string, compat manifestCompatibility) ([]targetPlatform, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	out := make([]targetPlatform, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			continue
		}
		osName, archName, ok := strings.Cut(token, "/")
		if !ok {
			return nil, fmt.Errorf("invalid target %q: expected <os>/<arch>", token)
		}
		osName = strings.ToLower(strings.TrimSpace(osName))
		archName = strings.ToLower(strings.TrimSpace(archName))
		if !isValidPlatformToken(osName) || !isValidPlatformToken(archName) {
			return nil, fmt.Errorf("invalid platform token in target %q", token)
		}
		if osName == "any" || archName == "any" {
			return nil, fmt.Errorf("managed Storage target %q must specify concrete os and arch", token)
		}
		if len(compat.OS) > 0 && !containsFold(compat.OS, osName) {
			return nil, fmt.Errorf("target os %q not declared in manifest compatibility.os %v", osName, compat.OS)
		}
		if len(compat.Arch) > 0 && !containsFold(compat.Arch, archName) {
			return nil, fmt.Errorf("target arch %q not declared in manifest compatibility.arch %v", archName, compat.Arch)
		}
		key := osName + "/" + archName
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("duplicate target %q", key)
		}
		seen[key] = struct{}{}
		out = append(out, targetPlatform{OS: osName, Arch: archName})
	}
	if len(out) == 0 {
		return nil, errors.New("at least one target must be specified")
	}
	return out, nil
}

func commandForTarget(baseCommand string, target targetPlatform) string {
	base := stripExeSuffix(strings.TrimSpace(baseCommand))
	if target.OS == "windows" {
		return base + ".exe"
	}
	return base
}

func renderTargetManifest(base pluginManifest, target targetPlatform) (pluginManifest, []byte, error) {
	targetCmd := commandForTarget(base.Runtime.Command, target)
	baseCmd := stripExeSuffix(base.Runtime.Command)

	m := base
	m.Compatibility = manifestCompatibility{
		OS:                []string{target.OS},
		Arch:              []string{target.Arch},
		MinServiceVersion: strings.TrimSpace(base.Compatibility.MinServiceVersion),
		MaxServiceVersion: strings.TrimSpace(base.Compatibility.MaxServiceVersion),
	}
	m.Runtime.Command = targetCmd
	m.Runtime.Args = append([]string(nil), base.Runtime.Args...)
	m.Runtime.CheckArgs = append([]string(nil), base.Runtime.CheckArgs...)
	reqFiles := make([]string, 0, len(base.Runtime.RequiredFiles))
	for _, rf := range base.Runtime.RequiredFiles {
		if stripExeSuffix(rf) == baseCmd {
			reqFiles = append(reqFiles, targetCmd)
		} else {
			reqFiles = append(reqFiles, rf)
		}
	}
	m.Runtime.RequiredFiles = reqFiles
	if err := validateManifestFields(&m); err != nil {
		return pluginManifest{}, nil, fmt.Errorf("rendered manifest for %s invalid: %w", target, err)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(m); err != nil {
		return pluginManifest{}, nil, fmt.Errorf("encode target manifest for %s: %w", target, err)
	}
	return m, buf.Bytes(), nil
}

func stageTargetFiles(stagingDir string, base pluginManifest, schemaBytes, iconBytes []byte, target targetPlatform) (string, error) {
	_, manifestBytes, err := renderTargetManifest(base, target)
	if err != nil {
		return "", err
	}
	targetDir := filepath.Join(stagingDir, target.DirName())
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return "", fmt.Errorf("create staging dir %q: %w", targetDir, err)
	}
	if err := os.WriteFile(filepath.Join(targetDir, "manifest.json"), manifestBytes, 0o644); err != nil {
		return "", fmt.Errorf("write staged manifest for %s: %w", target, err)
	}
	if err := os.WriteFile(filepath.Join(targetDir, base.ConfigSchema), schemaBytes, 0o644); err != nil {
		return "", fmt.Errorf("write staged config schema for %s: %w", target, err)
	}
	if len(iconBytes) > 0 && base.Icon != "" {
		iconDest := filepath.Join(targetDir, filepath.FromSlash(base.Icon))
		if err := os.MkdirAll(filepath.Dir(iconDest), 0o755); err != nil {
			return "", fmt.Errorf("create staged icon dir for %s: %w", target, err)
		}
		if err := os.WriteFile(iconDest, iconBytes, 0o644); err != nil {
			return "", fmt.Errorf("write staged icon for %s: %w", target, err)
		}
	}
	return targetDir, nil
}

func packageTargets(distDir, stagingDir string, base pluginManifest, schemaBytes []byte, schemaSHA string, iconBytes []byte, iconSHA string, targets []targetPlatform) (packageSummary, error) {
	if err := os.MkdirAll(distDir, 0o755); err != nil {
		return packageSummary{}, fmt.Errorf("create dist dir %q: %w", distDir, err)
	}

	summary := packageSummary{
		PluginID:     base.ID,
		Version:      base.Version,
		SchemaSHA256: schemaSHA,
		IconSHA256:   iconSHA,
		Artifacts:    make([]packagedArtifactSummary, 0, len(targets)),
	}
	assets := releaseAssetsDoc{
		SchemaVersion: 1,
		Artifacts:     make([]releaseAssetArtifact, 0, len(targets)),
	}

	for _, target := range targets {
		targetManifest, manifestBytes, err := renderTargetManifest(base, target)
		if err != nil {
			return packageSummary{}, err
		}
		targetDir, err := stageTargetFiles(stagingDir, base, schemaBytes, iconBytes, target)
		if err != nil {
			return packageSummary{}, err
		}
		binName := targetManifest.Runtime.Command
		binPath := filepath.Join(targetDir, binName)
		binBytes, err := os.ReadFile(binPath)
		if err != nil {
			return packageSummary{}, fmt.Errorf("read built binary %q for %s: %w", binPath, target, err)
		}
		if err := verifyBinaryFormat(binBytes, target); err != nil {
			return packageSummary{}, fmt.Errorf("binary %q for %s failed format check: %w", binPath, target, err)
		}

		zipName := fmt.Sprintf("%s-%s-%s-%s.zip", base.ID, base.Version, target.OS, target.Arch)
		zipPath := filepath.Join(distDir, zipName)
		if err := writeDeterministicZip(zipPath, target, binName, schemaBytes, manifestBytes, base.Icon, iconBytes, binBytes); err != nil {
			return packageSummary{}, err
		}
		if err := verifyPackagedZip(zipPath, target, base, targetManifest, schemaSHA, iconSHA); err != nil {
			return packageSummary{}, err
		}

		zipInfo, err := os.Stat(zipPath)
		if err != nil {
			return packageSummary{}, err
		}
		zipSHA, err := sha256File(zipPath)
		if err != nil {
			return packageSummary{}, err
		}
		binSum := sha256.Sum256(binBytes)
		manifestSum := sha256.Sum256(manifestBytes)

		summary.Artifacts = append(summary.Artifacts, packagedArtifactSummary{
			Target:       target.String(),
			ZipPath:      zipPath,
			ZipFile:      zipName,
			ZipSize:      zipInfo.Size(),
			ZipSHA256:    zipSHA,
			BinaryFile:   binName,
			BinarySHA256: hex.EncodeToString(binSum[:]),
			ManifestSHA:  hex.EncodeToString(manifestSum[:]),
		})
		assets.Artifacts = append(assets.Artifacts, releaseAssetArtifact{
			File:              zipName,
			OS:                target.OS,
			Arch:              target.Arch,
			MinServiceVersion: strings.TrimSpace(base.Compatibility.MinServiceVersion),
			MaxServiceVersion: strings.TrimSpace(base.Compatibility.MaxServiceVersion),
		})
	}

	var assetsBuf bytes.Buffer
	enc := json.NewEncoder(&assetsBuf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(assets); err != nil {
		return packageSummary{}, fmt.Errorf("encode release-assets.json: %w", err)
	}
	releaseAssetsPath := filepath.Join(distDir, "release-assets.json")
	if err := os.WriteFile(releaseAssetsPath, assetsBuf.Bytes(), 0o644); err != nil {
		return packageSummary{}, fmt.Errorf("write release-assets.json: %w", err)
	}
	assetsSum := sha256.Sum256(assetsBuf.Bytes())
	summary.ReleaseAssetsPath = releaseAssetsPath
	summary.ReleaseAssetsSHA256 = hex.EncodeToString(assetsSum[:])
	return summary, nil
}

func verifyBinaryFormat(data []byte, target targetPlatform) error {
	if len(data) < 4 {
		return errors.New("binary is unexpectedly small")
	}
	switch target.OS {
	case "linux":
		if !bytes.Equal(data[:4], []byte{0x7f, 'E', 'L', 'F'}) {
			return errors.New("linux binary missing ELF header")
		}
	case "windows":
		if !bytes.Equal(data[:2], []byte{'M', 'Z'}) {
			return errors.New("windows binary missing PE/MZ header")
		}
	}
	return nil
}

type zipEntrySpec struct {
	name string
	mode fs.FileMode
	data []byte
}

func writeDeterministicZip(zipPath string, target targetPlatform, binName string, schemaBytes, manifestBytes []byte, iconName string, iconBytes, binBytes []byte) error {
	binMode := fs.FileMode(0o644)
	if target.IsUnix() {
		binMode = 0o755
	}
	entries := []zipEntrySpec{
		{name: "config.schema.json", mode: 0o644, data: schemaBytes},
		{name: "manifest.json", mode: 0o644, data: manifestBytes},
		{name: binName, mode: binMode, data: binBytes},
	}
	if iconName != "" && len(iconBytes) > 0 {
		entries = append(entries, zipEntrySpec{name: iconName, mode: 0o644, data: iconBytes})
	}

	tmpPath := zipPath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("create temp zip %q: %w", tmpPath, err)
	}
	zw := zip.NewWriter(f)
	for _, item := range entries {
		fh := &zip.FileHeader{
			Name:     item.name,
			Method:   zip.Deflate,
			Modified: fixedZipTime,
		}
		fh.SetMode(item.mode)
		w, err := zw.CreateHeader(fh)
		if err != nil {
			_ = zw.Close()
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return fmt.Errorf("create zip entry %q: %w", item.name, err)
		}
		if _, err := w.Write(item.data); err != nil {
			_ = zw.Close()
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return fmt.Errorf("write zip entry %q: %w", item.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close zip writer %q: %w", zipPath, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close zip file %q: %w", zipPath, err)
	}
	_ = os.Remove(zipPath)
	if err := os.Rename(tmpPath, zipPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("finalize zip %q: %w", zipPath, err)
	}
	return nil
}

func verifyPackagedZip(zipPath string, target targetPlatform, base, expectedManifest pluginManifest, expectedSchemaSHA, expectedIconSHA string) error {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return fmt.Errorf("open zip %q for verification: %w", zipPath, err)
	}
	defer zr.Close()

	expectedEntries := map[string]bool{
		"config.schema.json":             false,
		"manifest.json":                  false,
		expectedManifest.Runtime.Command: false,
	}
	if base.Icon != "" {
		expectedEntries[base.Icon] = false
	}
	if len(zr.File) != len(expectedEntries) {
		return fmt.Errorf("zip %q entry count mismatch: got %d want %d", zipPath, len(zr.File), len(expectedEntries))
	}

	for _, f := range zr.File {
		name := f.Name
		if strings.Contains(name, "..") || strings.HasPrefix(name, "/") || strings.HasPrefix(name, `\`) || strings.Contains(name, ":") {
			return fmt.Errorf("zip %q contains unsafe entry path %q", zipPath, name)
		}
		unixType := (f.ExternalAttrs >> 16) & 0o170000
		if f.Mode()&os.ModeSymlink != 0 || unixType == 0o120000 {
			return fmt.Errorf("zip %q contains forbidden symlink entry %q", zipPath, name)
		}
		if _, ok := expectedEntries[name]; !ok {
			return fmt.Errorf("zip %q contains unexpected entry %q", zipPath, name)
		}
		if expectedEntries[name] {
			return fmt.Errorf("zip %q contains duplicate entry %q", zipPath, name)
		}
		expectedEntries[name] = true

		if base.Icon != "" && name == base.Icon {
			raw, err := readZipEntry(f)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(raw)
			gotSHA := hex.EncodeToString(sum[:])
			if gotSHA != expectedIconSHA {
				return fmt.Errorf("zip %q %s sha256 mismatch: got=%s want=%s", zipPath, name, gotSHA, expectedIconSHA)
			}
			continue
		}

		switch name {
		case "config.schema.json":
			raw, err := readZipEntry(f)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(raw)
			gotSHA := hex.EncodeToString(sum[:])
			if gotSHA != expectedSchemaSHA {
				return fmt.Errorf("zip %q config.schema.json sha256 mismatch: got=%s want=%s", zipPath, gotSHA, expectedSchemaSHA)
			}
		case "manifest.json":
			raw, err := readZipEntry(f)
			if err != nil {
				return err
			}
			if hasUTF8BOM(raw) || bytes.IndexByte(raw, '\r') >= 0 {
				return fmt.Errorf("zip %q manifest.json must be UTF-8 without BOM and LF", zipPath)
			}
			var got pluginManifest
			if err := json.Unmarshal(raw, &got); err != nil {
				return fmt.Errorf("zip %q manifest.json parse failed: %w", zipPath, err)
			}
			if err := validateManifestFields(&got); err != nil {
				return fmt.Errorf("zip %q manifest.json invalid: %w", zipPath, err)
			}
			if got.ID != base.ID || got.Version != base.Version || got.StorageType != base.StorageType ||
				got.Name != base.Name || got.Type != base.Type || got.Mode != base.Mode ||
				got.ProtocolVersion != base.ProtocolVersion || got.StorageProtocolVersion != base.StorageProtocolVersion ||
				got.Icon != base.Icon {
				return fmt.Errorf("zip %q manifest identity mismatch against base manifest", zipPath)
			}
			if len(got.Compatibility.OS) != 1 || got.Compatibility.OS[0] != target.OS {
				return fmt.Errorf("zip %q manifest compatibility.os=%v, want [%s]", zipPath, got.Compatibility.OS, target.OS)
			}
			if len(got.Compatibility.Arch) != 1 || got.Compatibility.Arch[0] != target.Arch {
				return fmt.Errorf("zip %q manifest compatibility.arch=%v, want [%s]", zipPath, got.Compatibility.Arch, target.Arch)
			}
			if got.Runtime.Command != expectedManifest.Runtime.Command {
				return fmt.Errorf("zip %q manifest runtime.command=%q, want %q", zipPath, got.Runtime.Command, expectedManifest.Runtime.Command)
			}
		case expectedManifest.Runtime.Command:
			if target.IsUnix() {
				if f.CreatorVersion>>8 != 3 {
					return fmt.Errorf("zip %q unix binary %q creator version must be Unix (3), got %d", zipPath, name, f.CreatorVersion>>8)
				}
				if f.Mode().Perm()&0o111 == 0 {
					return fmt.Errorf("zip %q unix binary %q missing Go archive/zip exec bits: %o", zipPath, name, f.Mode().Perm())
				}
				unixPerm := (f.ExternalAttrs >> 16) & 0o777
				if unixPerm&0o111 == 0 {
					return fmt.Errorf("zip %q unix binary %q missing external_attr exec bits: %o", zipPath, name, unixPerm)
				}
				if unixType != 0o100000 {
					return fmt.Errorf("zip %q unix binary %q is not S_IFREG: %o", zipPath, name, unixType)
				}
			}
		}
	}
	return nil
}

func readZipEntry(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func hasUTF8BOM(data []byte) bool {
	return len(data) >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF
}

func stripExeSuffix(s string) string {
	if strings.HasSuffix(strings.ToLower(s), ".exe") {
		return s[:len(s)-4]
	}
	return s
}

func containsFold(items []string, want string) bool {
	for _, item := range items {
		if strings.EqualFold(strings.TrimSpace(item), want) {
			return true
		}
	}
	return false
}

func isValidPlatformToken(s string) bool {
	if len(s) == 0 || len(s) > 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validateReleaseSemVer(v string) error {
	if strings.TrimSpace(v) == "" || v != strings.TrimSpace(v) {
		return errors.New("version must be non-empty without surrounding whitespace")
	}
	if strings.HasPrefix(v, "v") || strings.Contains(v, "+") {
		return fmt.Errorf("release version %q must not contain leading 'v' or '+build'", v)
	}
	core, _, _ := strings.Cut(v, "-")
	_, err := parseStrictTriple(core)
	return err
}

func parseStrictTriple(v string) ([3]int, error) {
	var out [3]int
	if strings.HasPrefix(v, "v") || strings.Contains(v, "+") {
		return out, fmt.Errorf("version %q must not contain leading 'v' or '+build'", v)
	}
	core, _, _ := strings.Cut(v, "-")
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return out, fmt.Errorf("expected MAJOR.MINOR.PATCH, got %q", v)
	}
	for i, p := range parts {
		if p == "" || (len(p) > 1 && p[0] == '0') {
			return out, fmt.Errorf("invalid numeric version segment %q in %q", p, v)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return out, fmt.Errorf("invalid numeric version segment %q in %q", p, v)
		}
		out[i] = n
	}
	return out, nil
}

func compareTriple(a, b [3]int) int {
	for i := 0; i < 3; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}
