package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/pflag"
)

// A managed pool is local to the working directory. The database and job
// lifecycle remain entirely controller-owned, including across CLI exits.
type instance struct {
	PID    int
	Start  string
	URL    string
	exited <-chan error
}

func home() string {
	if v := os.Getenv("STZ_HOME"); v != "" {
		return v
	}
	return ".stz"
}
func statePath() string { return filepath.Join(home(), "run.json") }
func logPath() string   { return filepath.Join(home(), "controller.log") }
func executable() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(path), "scaletozero"), nil
}
func manage(op string, args []string) error {
	f := pflag.NewFlagSet("stz "+op, pflag.ContinueOnError)
	var file string
	var foreground bool
	if op == "up" || op == "doctor" {
		f.StringVarP(&file, "file", "f", "pool.yaml", "pool YAML file")
	}
	if op == "up" {
		f.BoolVar(&foreground, "foreground", false, "run attached to the terminal")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", f.Arg(0))
	}
	if op == "demo" {
		return demo()
	}
	bin, err := executable()
	if err != nil {
		return err
	}
	argv := []string{"--config", file}
	if op == "doctor" {
		argv = append(argv, "--check-config")
		return syscall.Exec(bin, append([]string{bin}, argv...), os.Environ())
	}
	if os.Getenv("STZ_URL") != "" {
		return errors.New("unset STZ_URL to manage a local pool")
	}
	if err = os.MkdirAll(home(), 0755); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(home(), "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("pool management busy: %w", err)
	}
	previous, err := state()
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("%s: %w", statePath(), err)
	}
	if previous.alive() {
		if op == "up" {
			return fmt.Errorf("already running at %s. Stop it first with stz down", previous.URL)
		}
		if err = previous.stop(); err != nil {
			return err
		}
		fmt.Println("Controller stopped. Existing job records and outputs preserved.")
		return os.Remove(statePath())
	}
	if op == "down" {
		fmt.Println("No managed controller running")
		return nil
	}
	log, err := os.OpenFile(logPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	offset, err := log.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	var signals chan os.Signal
	if foreground {
		signals = make(chan os.Signal, 1)
		signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
		defer signal.Stop(signals)
	}
	current, err := start(bin, argv, log)
	if err != nil {
		if file, e := os.Open(logPath()); e == nil {
			defer file.Close()
			_, _ = io.Copy(os.Stderr, io.NewSectionReader(file, offset, 4096))
		}
		return err
	}
	data, err := json.Marshal(current)
	if err == nil {
		err = os.WriteFile(statePath()+".tmp", data, 0600)
	}
	if err == nil {
		err = os.Rename(statePath()+".tmp", statePath())
	}
	if err != nil {
		_ = current.stop()
		return err
	}
	fmt.Printf("Started %s   pid %d\n", current.URL, current.PID)
	client := newClient(current.URL, false)
	client.http.Timeout = time.Second
	var status struct {
		Endpoint string `json:"endpoint"`
	}
	if _, e := client.request(context.Background(), "GET", "/pool", nil, &status); e == nil && status.Endpoint != "" {
		fmt.Println("Endpoint", status.Endpoint)
	}
	fmt.Println("Run stz status or stz down.")
	if !foreground {
		return nil
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		return errors.Join(err, current.stop())
	}
	select {
	case <-signals:
		err = current.stop()
	case err = <-current.exited:
	}
	// A separate stz down may already have removed the state or started a new pool.
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX) == nil {
		if last, e := state(); e == nil && last.PID == current.PID && last.Start == current.Start && !current.alive() {
			_ = os.Remove(statePath())
		}
	}
	return err
}
func state() (instance, error) {
	var s instance
	data, err := os.ReadFile(statePath())
	if err == nil {
		err = json.Unmarshal(data, &s)
	}
	return s, err
}
func discover() (string, error) {
	if v := os.Getenv("STZ_URL"); v != "" {
		return v, nil
	}
	s, err := state()
	if os.IsNotExist(err) {
		return "http://127.0.0.1:7070", nil
	}
	if err != nil {
		return "", err
	}
	if !s.alive() {
		return "", errors.New("managed controller exited. Check stz logs and run stz up")
	}
	return s.URL, nil
}

func printLog() error {
	if os.Getenv("STZ_URL") != "" {
		return errors.New("only job history is available remotely. Use stz logs JOB_ID")
	}
	f, err := os.Open(logPath())
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(os.Stdout, f)
	return err
}

// Linux /proc start time distinguishes a process from a reused numeric PID.
// The second field can contain spaces and parentheses.
func processStart(pid int) string {
	if pid <= 1 {
		return ""
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	s := string(b)
	fields := strings.Fields(s[strings.LastIndexByte(s, ')')+1:])
	if len(fields) < 20 || fields[0] == "Z" {
		return ""
	}
	return fields[19]
}
func (i instance) alive() bool { return i.Start != "" && processStart(i.PID) == i.Start }
func (i instance) stop() error {
	proc, err := os.FindProcess(i.PID)
	if err != nil {
		return err
	}
	defer proc.Release()
	if !i.alive() {
		return nil
	}
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	until := time.Now().Add(45 * time.Second)
	for i.alive() {
		if time.Now().After(until) {
			return errors.New("shutdown still pending. Check stz logs")
		}
		time.Sleep(50 * time.Millisecond)
	}
	return nil
}

func start(bin string, args []string, log *os.File) (instance, error) {
	cmd := exec.Command(bin, args...)
	cmd.Stderr = log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	r, err := cmd.StdoutPipe()
	if err != nil {
		return instance{}, err
	}
	defer r.Close()
	if err = cmd.Start(); err != nil {
		return instance{}, err
	}
	exited := make(chan error, 1)
	ok := false
	defer func() {
		if !ok {
			_ = cmd.Process.Kill()
		}
		go func() { exited <- cmd.Wait() }()
	}()
	line := make(chan string, 1)
	go func() { s, _ := bufio.NewReader(r).ReadString('\n'); line <- strings.TrimSpace(s) }()
	var announced string
	select {
	case announced = <-line:
	case <-time.After(5 * time.Minute): // A local VM image may be packaged on startup.
		return instance{}, errors.New("controller startup timed out")
	}
	u, err := url.Parse(announced)
	if err != nil || u.Scheme != "http" || u.Hostname() == "" || u.Port() == "" {
		return instance{}, errors.New("controller failed to start. See stz logs")
	}
	if u.Hostname() == "0.0.0.0" || u.Hostname() == "::" {
		u.Host = "127.0.0.1:" + u.Port()
	}
	pid := cmd.Process.Pid
	i := instance{pid, processStart(pid), u.String(), exited}
	if !i.alive() {
		return instance{}, errors.New("controller stopped during launch (PID " + strconv.Itoa(pid) + ")")
	}
	ok = true
	return i, nil
}
