package main

import (
	"errors"
	"flag"
	"fmt"
	"path/filepath"

	"github.com/wals5/scaletozero/internal/guestimage"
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
	path, err := filepath.Abs(*output)
	if err != nil {
		return err
	}
	if err := guestimage.Build(*ref, path); err != nil {
		return err
	}
	fmt.Printf("Built %s\nUse --vm-initrd=%s or runtime.initrd in the pool YAML.\n", *ref, path)
	return nil
}
