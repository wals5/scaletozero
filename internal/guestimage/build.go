// Package guestimage builds a local guest offline with the repository's
// image exporter. Starting a guest and packaging it are separate operations.
package guestimage

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func Build(ref, output string) error {
	bin, err := os.Executable()
	if err != nil {
		return err
	}
	root := filepath.Dir(filepath.Dir(bin))
	script := "vm/guest/build-initramfs.sh"
	if _, err = os.Stat(filepath.Join(root, script)); err != nil {
		root = "."
		if _, err = os.Stat(script); err != nil {
			return errors.New("building a guest image needs the source tree. Run it from the ScaleToZero repository root")
		}
	}
	path, err := filepath.Abs(output)
	if err != nil {
		return err
	}
	for _, name := range []string{path, path + ".json"} {
		if _, e := os.Stat(name); !os.IsNotExist(e) {
			return fmt.Errorf("choose a new image output path, %s already exists or is inaccessible", name)
		}
	}
	cmd := exec.Command("bash", script)
	cmd.Dir = root
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "VM_ENGINE=") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	cmd.Env = append(cmd.Env, "VM_IMAGE="+ref, "STZ_INITRD_OUTPUT="+path)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	return nil
}
