// Copyright (C) 2017 ScyllaDB

package cfgutil

import (
	"os"
	"reflect"
	"strings"

	"github.com/pkg/errors"
	"go.uber.org/config"
)

// ParseYAML attempts to load and parse the files given by files and store
// the contents of the files in the struct given by target.
// It will overwrite any conflicting keys by the keys in the subsequent files.
// Missing files will not cause an error but will just be skipped.
// After parsing all files any top level structs which are empty will be
// replaced by their value from def, unless files set them explicitly.
func ParseYAML(target, def any, files ...string) error {
	opts, err := fileOpts(files)
	if err != nil {
		return err
	}

	cfg, err := parseYaml(target, opts)
	if err != nil {
		return err
	}

	return mergeZeroStructs(target, def, cfg)
}

func mergeZeroStructs(dst, src any, cfg *config.YAML) error {
	d := reflect.ValueOf(dst).Elem()
	s := reflect.ValueOf(src)

	if d.Type() != s.Type() {
		return errors.New("cannot merge structs of differing types")
	}

	for i := range d.NumField() {
		field := d.Field(i)
		if field.Kind() != reflect.Struct || !field.IsZero() {
			continue
		}
		// Keep struct explicitly set to zero values
		var v any
		if err := cfg.Get(yamlKey(d.Type().Field(i))).Populate(&v); err != nil {
			return err
		}
		if v != nil {
			continue
		}
		field.Set(s.Field(i))
	}

	return nil
}

func yamlKey(f reflect.StructField) string {
	key, _, _ := strings.Cut(f.Tag.Get("yaml"), ",")
	if key == "" {
		key = strings.ToLower(f.Name)
	}
	return key
}

// PermissiveParseYAML is a variant of ParseYAML that disables gopkg.in/yaml.v2's strict mode
//
// DO NOT USE.
func PermissiveParseYAML(target any, files ...string) error {
	opts, err := fileOpts(files)
	if err != nil {
		return err
	}
	opts = append(opts, config.Permissive())
	_, err = parseYaml(target, opts)
	return err
}

func parseYaml(target any, opts []config.YAMLOption) (*config.YAML, error) {
	cfg, err := config.NewYAML(opts...)
	if err != nil {
		return nil, err
	}
	return cfg, cfg.Get(config.Root).Populate(target)
}

func fileOpts(files []string) ([]config.YAMLOption, error) {
	var opts []config.YAMLOption
	for _, f := range files {
		exists, err := fileExists(f)
		if err != nil {
			return nil, err
		}
		if exists {
			opts = append(opts, config.File(f))
		}
	}
	return opts, nil
}

func fileExists(filename string) (bool, error) {
	info, err := os.Stat(filename)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	return !info.IsDir(), nil
}
