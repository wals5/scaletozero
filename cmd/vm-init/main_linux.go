// vm-init is PID 1 of the stateless worker guest.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/vm/guest"
)

func main() {
	if os.Getpid() != 1 {
		log.Fatal("vm-init must run as PID 1")
	}
	if err := boot(); err != nil {
		log.Printf("vm-init: %v", err)
	}
	log.Print("vm-init: powering off")
	_ = syscall.Reboot(syscall.LINUX_REBOOT_CMD_POWER_OFF)
	_ = syscall.Reboot(syscall.LINUX_REBOOT_CMD_RESTART)
}

func boot() error {
	for _, fs := range []struct{ name, path string }{{"devtmpfs", "/dev"}, {"proc", "/proc"}, {"sysfs", "/sys"}} {
		if err := syscall.Mount(fs.name, fs.path, fs.name, syscall.MS_NOSUID|syscall.MS_NOEXEC, ""); err != nil {
			return fmt.Errorf("mount %s: %w", fs.path, err)
		}
	}
	raw, err := os.ReadFile("/sys/firmware/qemu_fw_cfg/by_name/opt/stz/config/raw")
	if err != nil {
		return err
	}
	cfg, err := parseConfig(raw)
	if err != nil {
		return err
	}
	if err := configureNetwork(); err != nil {
		return fmt.Errorf("configure guest network: %w", err)
	}
	ln, err := net.Listen("tcp4", ":9091")
	if err != nil {
		return err
	}
	server := &http.Server{Handler: guest.NewHandler(cfg), ReadTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	defer server.Close()
	go func() { _ = server.Serve(ln) }()
	return supervise(cfg)
}

func parseConfig(raw []byte) (guest.Config, error) {
	var c guest.Config
	if json.Unmarshal(raw, &c) != nil || !protocol.ValidID(c.ID) || c.Token == "" ||
		strings.ContainsAny(c.Token, " \t\r\n\x00") || len(c.Args) == 0 {
		return guest.Config{}, errors.New("invalid guest configuration")
	}
	for _, arg := range c.Args {
		if arg == "--" {
			break
		}
		flag, _, _ := strings.Cut(arg, "=")
		if flag == "--id" || flag == "-id" || flag == "--template" || flag == "-template" {
			return guest.Config{}, errors.New("guest worker ID cannot be overridden")
		}
	}
	for _, item := range c.Env {
		name, _, ok := strings.Cut(item, "=")
		if !ok || name == "" || name == protocol.TokenEnv || strings.ContainsRune(item, '\x00') {
			return guest.Config{}, errors.New("invalid guest environment")
		}
	}
	return c, nil
}

func supervisorCommand(cfg guest.Config) *exec.Cmd {
	args := []string{"--id=" + cfg.ID}
	if cfg.Template {
		args = append(args, "--template")
	}
	cmd := exec.Command("/compute_ctl", append(args, cfg.Args...)...)
	cmd.Env = append(cfg.Env, protocol.TokenEnv+"="+cfg.Token)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	// Restrict access to root-only fw_cfg secrets and CPU controls.
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65532, Gid: 65532}}
	return cmd
}

func supervise(cfg guest.Config) error {
	cmd := supervisorCommand(cfg)
	if err := cmd.Start(); err != nil {
		return err
	}
	defer cmd.Process.Release()
	// PID 1 adopts orphaned descendants. Reap them until the supervisor exits.
	for {
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &status, 0, nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if pid == cmd.Process.Pid {
			if status != 0 {
				return fmt.Errorf("compute_ctl exited with status %d", status.ExitStatus())
			}
			return nil
		}
	}
}
