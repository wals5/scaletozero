package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func buildImage(args []string) error {
	f := flag.NewFlagSet("stz image build", flag.ContinueOnError)
	ref := f.String("image", "", "local Docker image (Linux amd64)")
	output := f.String("output", "", "new .cpio.gz file")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *ref == "" || *output == "" || f.NArg() != 0 {
		return errors.New("usage: stz image build --image REF --output FILE.cpio.gz")
	}
	bin, err := os.Executable()
	if err != nil {
		return err
	}
	root := filepath.Dir(filepath.Dir(bin))
	script := "vm/guest/build-initramfs.sh"
	if _, err = os.Stat(filepath.Join(root, script)); err != nil {
		root = "."
		if _, err = os.Stat(script); err != nil {
			return errors.New("stz image build needs the source tree. Run it from the ScaleToZero repository root")
		}
	}
	path, err := filepath.Abs(*output)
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
	cmd.Env = append(cmd.Env, "VM_IMAGE="+*ref, "STZ_INITRD_OUTPUT="+path)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	fmt.Printf("Built %s\nUse --vm-initrd=%s or runtime.initrd in the pool YAML.\n", *ref, path)
	return nil
}
