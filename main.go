package main

import (
	_ "embed"
	"os"

	drivers3 "lumichera_storage_s3/internal/s3"
	"lumichera_storage_s3/internal/sdk/core/storage"
)

//go:embed config.schema.json
var configSchemaRaw []byte

const (
	pluginID      = "lumichera_storage_s3"
	pluginVersion = "1.0.0"
)

func main() {
	os.Exit(storage.RunManagedPlugin(pluginConfig()))
}

func pluginConfig() storage.ManagedPluginConfig {
	return storage.ManagedPluginConfig{
		PluginID:        pluginID,
		Version:         pluginVersion,
		StorageType:     drivers3.DriverType,
		Caps:            drivers3.DriverCaps,
		Builders:        map[string]storage.PluginDriverBuilder{drivers3.DriverType: buildInstance},
		ConfigSchemaRaw: configSchemaRaw,
	}
}

func buildInstance(req storage.InstanceInitRequest) (storage.PluginBuiltInstance, error) {
	drv, err := drivers3.New(req.DriverName, storage.Options{
		Type:     drivers3.DriverType,
		Root:     req.Root,
		Settings: req.Settings,
	})
	if err != nil {
		return storage.PluginBuiltInstance{}, err
	}
	allowRender := false
	strategy := drivers3.DefaultMultipartStrategy()
	if typed, ok := drv.(*drivers3.Driver); ok {
		allowRender = typed.RenderThumbEnabled()
		strategy = typed.MultipartStrategy()
	}
	return storage.PluginBuiltInstance{
		Driver:            drv,
		MultipartStrategy: strategy,
		AllowThumbRender:  &allowRender,
	}, nil
}
