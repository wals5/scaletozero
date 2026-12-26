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
	"path/filepath"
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
	// A fresh devtmpfs lacks the standard descriptor paths used by
	// shell launchers and process substitution.
	if err := descriptorLinks("/dev"); err != nil {
		return err
	}
	if err := syscall.Sethostname([]byte("localhost")); err != nil {
		return fmt.Errorf("set guest hostname: %w", err)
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

func descriptorLinks(dir string) error {
	for name, target := range map[string]string{
		"fd": "/proc/self/fd", "stdin": "fd/0", "stdout": "fd/1", "stderr": "fd/2",
	} {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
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

// A Docker rootfs contributes process defaults, never the command. PID 1
// always launches the supervisor with the controller's explicit engine argv.
func applyImage(cmd *exec.Cmd, path string) error {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var image struct {
		Env     []string `json:"env"`
		Workdir string   `json:"workdir"`
	}
	if json.Unmarshal(raw, &image) != nil || !filepath.IsAbs(image.Workdir) {
		return errors.New("invalid image process defaults")
	}
	if dir, err := os.Stat(image.Workdir); err != nil || !dir.IsDir() {
		return fmt.Errorf("image WORKDIR %q is not a directory", image.Workdir)
	}
	cmd.Dir = image.Workdir
	// os/exec keeps the last value of a duplicate key. Runtime --vm-env
	// settings take precedence over image defaults.
	cmd.Env = append(image.Env, cmd.Env...)
	return nil
}

func supervise(cfg guest.Config) error {
	cmd := supervisorCommand(cfg)
	if err := applyImage(cmd, "/.stz-image.json"); err != nil {
		return err
	}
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
