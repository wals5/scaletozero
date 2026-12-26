// vm-node exposes the local QEMU runtime to trusted mTLS controllers.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/wals5/scaletozero/internal/vm/node"
)

func main() {
	var local node.Local
	listen := flag.String("listen", "127.0.0.1:9443", "node HTTPS address")
	ca := flag.String("ca", "", "trusted controller CA bundle")
	cert := flag.String("cert", "", "server certificate")
	key := flag.String("key", "", "server private key")
	flag.StringVar(&local.QEMU, "qemu", "qemu-system-x86_64", "QEMU executable")
	flag.StringVar(&local.Kernel, "kernel", "", "guest Linux kernel")
	flag.StringVar(&local.Initrd, "initrd", "", "guest initramfs")
	flag.StringVar(&local.Accel, "accel", "kvm", "kvm or tcg")
	cpus := flag.Int("capacity-cpus", 0, "allocatable CPU budget, set with --capacity-memory-mib")
	memory := flag.Int64("capacity-memory-mib", 0, "allocatable memory budget in MiB, set with --capacity-cpus")
	flag.Parse()
	if err := local.Validate(); err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var host node.Host = local
	var err error
	if *cpus != 0 || *memory != 0 {
		host, err = node.WithCapacity(local, *cpus, *memory)
		if err != nil {
			log.Fatal(err)
		}
	}
	server, err := node.NewServer(host, *ca, *cert, *key)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	defer ln.Close()
	fmt.Println("https://" + ln.Addr().String())
	if err := server.Serve(ctx, ln); err != nil {
		log.Fatal(err)
	}
}
