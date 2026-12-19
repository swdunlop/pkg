package main

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
	"swdunlop.dev/pkg/datalog/parquetedb"
)

// isParquetConfig reports whether raw YAML or JSON config bytes define a
// parquetedb config (top-level "tables" key) rather than a jsonfacts config.
func isParquetConfig(data []byte, path string) bool {
	ext := filepath.Ext(path)
	var m map[string]any
	if ext == ".yaml" || ext == ".yml" {
		if err := yaml.Unmarshal(data, &m); err != nil {
			return false
		}
	} else {
		if err := json.Unmarshal(data, &m); err != nil {
			return false
		}
	}
	_, hasTables := m["tables"]
	return hasTables
}

func parseParquetConfig(data []byte, path string) (parquetedb.Config, error) {
	ext := filepath.Ext(path)
	if ext == ".yaml" || ext == ".yml" {
		var raw any
		if err := yaml.Unmarshal(data, &raw); err != nil {
			return parquetedb.Config{}, fmt.Errorf("parsing YAML: %w", err)
		}
		var err error
		data, err = json.Marshal(raw)
		if err != nil {
			return parquetedb.Config{}, fmt.Errorf("converting YAML to JSON: %w", err)
		}
	}
	var cfg parquetedb.Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return parquetedb.Config{}, fmt.Errorf("parsing parquet config: %w", err)
	}
	return cfg, nil
}

func loadParquetData(ctx context.Context, data []byte, configPath, dataDir string) (*parquetedb.Database, parquetedb.Config, error) {
	cfg, err := parseParquetConfig(data, configPath)
	if err != nil {
		return nil, parquetedb.Config{}, err
	}
	opts := parquetedb.Options{}
	var db *parquetedb.Database
	if strings.HasSuffix(strings.ToLower(dataDir), ".zip") {
		db, err = parquetedb.OpenZip(ctx, cfg, dataDir, opts)
	} else {
		db, err = parquetedb.OpenLocal(ctx, cfg, dataDir, opts)
	}
	if err != nil {
		return nil, parquetedb.Config{}, err
	}
	return db, cfg, nil
}
