package main

import (
	"archive/zip"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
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
	iconBytes, iconSHA, err := loadAndValidateIcon(rootDir, baseManifest)
	require.NoError(t, err)
	require.NotEmpty(t, iconBytes)
	require.Equal(t, "icon.png", baseManifest.Icon)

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

		summary, err := packageTargets(distDir, stagingDir, baseManifest, schemaBytes, schemaSHA, iconBytes, iconSHA, targets)
		require.NoError(t, err)
		return distDir, summary
	}

	dist1, sum1 := buildOnce()
	dist2, sum2 := buildOnce()

	require.Len(t, sum1.Artifacts, 3)
	require.Equal(t, iconSHA, sum1.IconSHA256)
	require.Equal(t, sum1.ReleaseAssetsSHA256, sum2.ReleaseAssetsSHA256)
	for i := range sum1.Artifacts {
		require.Equal(t, sum1.Artifacts[i].ZipSHA256, sum2.Artifacts[i].ZipSHA256, "zip must be deterministic for %s", sum1.Artifacts[i].Target)
	}

	// Verify Linux ZIP Unix executable bits, icon, and target-specific manifest fields.
	for _, target := range []targetPlatform{{OS: "linux", Arch: "amd64"}, {OS: "linux", Arch: "arm64"}} {
		zipName := baseManifest.ID + "-" + baseManifest.Version + "-" + target.OS + "-" + target.Arch + ".zip"
		zr, err := zip.OpenReader(filepath.Join(dist1, zipName))
		require.NoError(t, err)

		var foundBin, foundManifest, foundIcon bool
		for _, f := range zr.File {
			switch f.Name {
			case "icon.png":
				foundIcon = true
				raw, err := readZipEntry(f)
				require.NoError(t, err)
				require.Equal(t, iconBytes, raw)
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
				require.Equal(t, "icon.png", m.Icon)
				require.Equal(t, []string{"linux"}, m.Compatibility.OS)
				require.Equal(t, []string{target.Arch}, m.Compatibility.Arch)
				require.Equal(t, "storage-plugin-s3", m.Runtime.Command)
				require.Equal(t, []string{"storage-plugin-s3", "config.schema.json"}, m.Runtime.RequiredFiles)
			}
		}
		require.NoError(t, zr.Close())
		require.True(t, foundBin)
		require.True(t, foundManifest)
		require.True(t, foundIcon)
	}

	// Verify Windows ZIP icon and target-specific manifest fields.
	winZipName := baseManifest.ID + "-" + baseManifest.Version + "-windows-amd64.zip"
	zr, err := zip.OpenReader(filepath.Join(dist1, winZipName))
	require.NoError(t, err)
	var foundWinBin, foundWinManifest, foundWinIcon bool
	for _, f := range zr.File {
		switch f.Name {
		case "icon.png":
			foundWinIcon = true
			raw, err := readZipEntry(f)
			require.NoError(t, err)
			require.Equal(t, iconBytes, raw)
		case "storage-plugin-s3.exe":
			foundWinBin = true
		case "manifest.json":
			foundWinManifest = true
			raw, err := readZipEntry(f)
			require.NoError(t, err)
			var m pluginManifest
			require.NoError(t, json.Unmarshal(raw, &m))
			require.Equal(t, "icon.png", m.Icon)
			require.Equal(t, []string{"windows"}, m.Compatibility.OS)
			require.Equal(t, []string{"amd64"}, m.Compatibility.Arch)
			require.Equal(t, "storage-plugin-s3.exe", m.Runtime.Command)
			require.Equal(t, []string{"storage-plugin-s3.exe", "config.schema.json"}, m.Runtime.RequiredFiles)
		}
	}
	require.NoError(t, zr.Close())
	require.True(t, foundWinBin)
	require.True(t, foundWinManifest)
	require.True(t, foundWinIcon)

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

func TestLoadAndValidateIconRejectsInvalidFiles(t *testing.T) {
	tmp := t.TempDir()
	manifest := pluginManifest{Icon: "icon.png"}

	// Missing icon file
	_, _, err := loadAndValidateIcon(tmp, manifest)
	require.Error(t, err)

	// Non-PNG bytes
	require.NoError(t, os.WriteFile(filepath.Join(tmp, "icon.png"), []byte("not a png"), 0o644))
	_, _, err = loadAndValidateIcon(tmp, manifest)
	require.Error(t, err)

	// Invalid IHDR CRC32
	badCRC := make([]byte, 33)
	copy(badCRC, []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	binary.BigEndian.PutUint32(badCRC[8:12], 13)
	copy(badCRC[12:16], []byte("IHDR"))
	binary.BigEndian.PutUint32(badCRC[16:20], 512)
	binary.BigEndian.PutUint32(badCRC[20:24], 512)
	binary.BigEndian.PutUint32(badCRC[29:33], 0xdeadbeef)
	require.NoError(t, os.WriteFile(filepath.Join(tmp, "icon.png"), badCRC, 0o644))
	_, _, err = loadAndValidateIcon(tmp, manifest)
	require.Error(t, err)

	// Dimensions > 1024 (with valid CRC32)
	oversize := make([]byte, 33)
	copy(oversize, []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	binary.BigEndian.PutUint32(oversize[8:12], 13)
	copy(oversize[12:16], []byte("IHDR"))
	binary.BigEndian.PutUint32(oversize[16:20], 2048)
	binary.BigEndian.PutUint32(oversize[20:24], 512)
	binary.BigEndian.PutUint32(oversize[29:33], crc32.ChecksumIEEE(oversize[12:29]))
	require.NoError(t, os.WriteFile(filepath.Join(tmp, "icon.png"), oversize, 0o644))
	_, _, err = loadAndValidateIcon(tmp, manifest)
	require.Error(t, err)

	// Path traversal rejected
	_, _, err = loadAndValidateIcon(tmp, pluginManifest{Icon: "../icon.png"})
	require.Error(t, err)

	// Non-PNG extension rejected
	_, _, err = loadAndValidateIcon(tmp, pluginManifest{Icon: "icon.svg"})
	require.Error(t, err)
}
