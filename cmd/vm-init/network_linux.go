package main

import (
	"encoding/binary"
	"errors"

	"golang.org/x/sys/unix"
)

// Each guest has its own isolated Ethernet link to the forwarding gateway.
func configureNetwork() error {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	for _, name := range []string{"lo", "eth0"} {
		req, err := unix.NewIfreq(name)
		if err != nil {
			return err
		}
		if name == "eth0" {
			if err = req.SetInet4Addr([]byte{10, 0, 2, 15}); err != nil {
				return err
			}
			if err = unix.IoctlIfreq(fd, unix.SIOCSIFADDR, req); err != nil {
				return err
			}
			if err = req.SetInet4Addr([]byte{255, 255, 255, 0}); err != nil {
				return err
			}
			if err = unix.IoctlIfreq(fd, unix.SIOCSIFNETMASK, req); err != nil {
				return err
			}
		}
		if err = unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, req); err != nil {
			return err
		}
		req.SetUint16(req.Uint16() | unix.IFF_UP)
		if err = unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, req); err != nil {
			return err
		}
	}
	return defaultRoute()
}

// Install a main-table IPv4 default route, requiring a kernel ACK.
func defaultRoute() error {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	msg := struct {
		Header  unix.NlMsghdr
		Route   unix.RtMsg
		Attr    unix.RtAttr
		Gateway [4]byte
	}{
		Header:  unix.NlMsghdr{Type: unix.RTM_NEWROUTE, Flags: unix.NLM_F_REQUEST | unix.NLM_F_CREATE | unix.NLM_F_ACK, Seq: 1},
		Route:   unix.RtMsg{Family: unix.AF_INET, Table: unix.RT_TABLE_MAIN, Protocol: unix.RTPROT_STATIC, Type: unix.RTN_UNICAST},
		Attr:    unix.RtAttr{Len: unix.SizeofRtAttr + 4, Type: unix.RTA_GATEWAY},
		Gateway: [4]byte{10, 0, 2, 2},
	}
	msg.Header.Len = uint32(binary.Size(msg))
	packet, err := binary.Append(nil, binary.NativeEndian, msg)
	if err != nil {
		return err
	}
	if err := unix.Sendto(fd, packet, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return err
	}
	var reply [256]byte
	n, _, err := unix.Recvfrom(fd, reply[:], 0)
	if err != nil {
		return err
	}
	if n < unix.NLMSG_HDRLEN+4 || binary.NativeEndian.Uint16(reply[4:]) != unix.NLMSG_ERROR {
		return errors.New("missing route acknowledgement")
	}
	if errno := int32(binary.NativeEndian.Uint32(reply[unix.NLMSG_HDRLEN:])); errno != 0 {
		return unix.Errno(-errno)
	}
	return nil
}
