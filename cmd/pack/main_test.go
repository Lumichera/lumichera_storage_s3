package main

import (
	"archive/zip"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPackageMultiPlatformDeterministicAndUnixExecBits(t *testing.T) {
	rootDir, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)

	baseManifest, err := loadAndValidateBaseManifest(filepath.Join(rootDir, "manifest.json"))
	require.NoError(t, err)
	schemaBytes, schemaSHA, err := loadAndValidateSchema(filepath.Join(rootDir, "config.schema.json"), baseManifest.StorageType)
	require.NoError(t, err)

	targets, err := parseTargets("windows/amd64,linux/amd64,linux/arm64", baseManifest.Compatibility)
	require.NoError(t, err)

	buildOnce := func() (string, packageSummary) {
		tmp := t.TempDir()
		distDir := filepath.Join(tmp, "dist")
		stagingDir := filepath.Join(distDir, "staging")

		for _, target := range targets {
			dir := filepath.Join(stagingDir, target.DirName())
			require.NoError(t, os.MkdirAll(dir, 0o755))
			cmdName := commandForTarget(baseManifest.Runtime.Command, target)
			var payload []byte
			if target.OS == "windows" {
				payload = []byte("MZfake-windows-binary-" + target.Arch)
			} else {
				payload = []byte("\x7fELFfake-linux-binary-" + target.Arch)
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, cmdName), payload, 0o644))
		}

		summary, err := packageTargets(distDir, stagingDir, baseManifest, schemaBytes, schemaSHA, targets)
		require.NoError(t, err)
		return distDir, summary
	}

	dist1, sum1 := buildOnce()
	dist2, sum2 := buildOnce()

	require.Len(t, sum1.Artifacts, 3)
	require.Equal(t, sum1.ReleaseAssetsSHA256, sum2.ReleaseAssetsSHA256)
	for i := range sum1.Artifacts {
		require.Equal(t, sum1.Artifacts[i].ZipSHA256, sum2.Artifacts[i].ZipSHA256, "zip must be deterministic for %s", sum1.Artifacts[i].Target)
	}

	// Verify Linux ZIP Unix executable bits and target-specific manifest fields.
	for _, target := range []targetPlatform{{OS: "linux", Arch: "amd64"}, {OS: "linux", Arch: "arm64"}} {
		zipName := baseManifest.ID + "-" + baseManifest.Version + "-" + target.OS + "-" + target.Arch + ".zip"
		zr, err := zip.OpenReader(filepath.Join(dist1, zipName))
		require.NoError(t, err)

		var foundBin, foundManifest bool
		for _, f := range zr.File {
			switch f.Name {
			case "storage-plugin-s3":
				foundBin = true
				require.Equal(t, uint16(3), f.CreatorVersion>>8)
				require.Equal(t, os.FileMode(0o755), f.Mode().Perm())
				require.Equal(t, uint32(0o755), (f.ExternalAttrs>>16)&0o777)
				require.Equal(t, uint32(0o100000), (f.ExternalAttrs>>16)&0o170000)
			case "manifest.json":
				foundManifest = true
				raw, err := readZipEntry(f)
				require.NoError(t, err)
				var m pluginManifest
				require.NoError(t, json.Unmarshal(raw, &m))
				require.Equal(t, []string{"linux"}, m.Compatibility.OS)
				require.Equal(t, []string{target.Arch}, m.Compatibility.Arch)
				require.Equal(t, "storage-plugin-s3", m.Runtime.Command)
				require.Equal(t, []string{"storage-plugin-s3", "config.schema.json"}, m.Runtime.RequiredFiles)
			}
		}
		require.NoError(t, zr.Close())
		require.True(t, foundBin)
		require.True(t, foundManifest)
	}

	// Verify Windows ZIP target-specific manifest fields.
	winZipName := baseManifest.ID + "-" + baseManifest.Version + "-windows-amd64.zip"
	zr, err := zip.OpenReader(filepath.Join(dist1, winZipName))
	require.NoError(t, err)
	var foundWinBin, foundWinManifest bool
	for _, f := range zr.File {
		switch f.Name {
		case "storage-plugin-s3.exe":
			foundWinBin = true
		case "manifest.json":
			foundWinManifest = true
			raw, err := readZipEntry(f)
			require.NoError(t, err)
			var m pluginManifest
			require.NoError(t, json.Unmarshal(raw, &m))
			require.Equal(t, []string{"windows"}, m.Compatibility.OS)
			require.Equal(t, []string{"amd64"}, m.Compatibility.Arch)
			require.Equal(t, "storage-plugin-s3.exe", m.Runtime.Command)
			require.Equal(t, []string{"storage-plugin-s3.exe", "config.schema.json"}, m.Runtime.RequiredFiles)
		}
	}
	require.NoError(t, zr.Close())
	require.True(t, foundWinBin)
	require.True(t, foundWinManifest)

	// Verify generated release-assets.json V1 contents.
	rawAssets, err := os.ReadFile(filepath.Join(dist1, "release-assets.json"))
	require.NoError(t, err)
	require.NotContains(t, string(rawAssets), "\r")
	var doc releaseAssetsDoc
	require.NoError(t, json.Unmarshal(rawAssets, &doc))
	require.Equal(t, 1, doc.SchemaVersion)
	require.Len(t, doc.Artifacts, 3)
	require.Equal(t, "windows", doc.Artifacts[0].OS)
	require.Equal(t, "amd64", doc.Artifacts[0].Arch)
	require.Equal(t, "linux", doc.Artifacts[1].OS)
	require.Equal(t, "amd64", doc.Artifacts[1].Arch)
	require.Equal(t, "linux", doc.Artifacts[2].OS)
	require.Equal(t, "arm64", doc.Artifacts[2].Arch)
	for _, a := range doc.Artifacts {
		require.Equal(t, "1.5.0", a.MinServiceVersion)
		require.Equal(t, "", a.MaxServiceVersion)
	}
	_ = dist2
}
