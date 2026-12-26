package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/wals5/scaletozero/internal/poolconfig"
)

// Each YAML pool is self-contained. Resolve all ordinary paths relative to
// its file, including arguments passed verbatim to a local engine.
func loadArgs(args []string) ([]string, error) {
	if len(args) == 0 || !(args[0] == "--config" || strings.HasPrefix(args[0], "--config=")) {
		return args, nil
	}
	f := flag.NewFlagSet("scaletozero --config", flag.ContinueOnError)
	path := f.String("config", "", "pool YAML")
	check := f.Bool("check-config", false, "check configuration")
	if err := f.Parse(args); err != nil {
		return nil, err
	}
	if f.NArg() != 0 {
		return nil, errors.New("YAML already specifies the engine command")
	}
	data, err := os.ReadFile(*path)
	if err != nil {
		return nil, err
	}
	cfg, err := poolconfig.Decode(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", *path, err)
	}
	if err = os.Chdir(filepath.Dir(*path)); err != nil {
		return nil, err
	}
	for k, v := range cfg.Env {
		if err = os.Setenv(k, v); err != nil {
			return nil, err
		}
	}
	if *check {
		cfg.Args = append([]string{"--check-config"}, cfg.Args...)
	}
	return cfg.Args, nil
}
