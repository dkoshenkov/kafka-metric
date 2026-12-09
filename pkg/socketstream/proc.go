package socketstream

import (
	"bufio"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

func parseSockets(data io.Reader, ports map[uint16]bool) ([]Socket, error) {
	var sockets []Socket
	addrSize := 0
	lines := bufio.NewReaderSize(data, bufio.MaxScanTokenSize)
	for line := 1; ; line++ {
		row, err := lines.ReadSlice('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				if len(row) != 0 || addrSize == 0 {
					return nil, fmt.Errorf("empty or truncated TCP tables")
				}
				return sockets, nil
			}
			return nil, err
		}

		fields := strings.Fields(string(row))
		if len(fields) >= 4 && fields[0] == "sl" && fields[1] == "local_address" && fields[3] == "st" {
			switch {
			case addrSize == 0 && fields[2] == "rem_address":
				addrSize = 4
			case addrSize == 4 && fields[2] == "remote_address":
				addrSize = 16
			default:
				return nil, fmt.Errorf("TCP tables line %d: unexpected header", line)
			}
			continue
		}
		s, err := parseSocketRow(fields, addrSize)
		if err != nil {
			return nil, fmt.Errorf("TCP tables line %d: %w", line, err)
		}
		if ports[s.Local.Port()] && s.State != "LISTEN" {
			sockets = append(sockets, s)
		}
	}
}

func parseSocketRow(fields []string, addrSize int) (Socket, error) {
	if addrSize == 0 || len(fields) < 10 {
		return Socket{}, fmt.Errorf("invalid or truncated row")
	}
	index, ok := strings.CutSuffix(fields[0], ":")
	if _, err := strconv.ParseUint(index, 10, 64); !ok || err != nil {
		return Socket{}, fmt.Errorf("invalid row index %q", fields[0])
	}
	local, err := parseProcEndpoint(fields[1], addrSize)
	if err != nil {
		return Socket{}, err
	}
	remote, err := parseProcEndpoint(fields[2], addrSize)
	if err != nil {
		return Socket{}, err
	}
	state, err := strconv.ParseUint(fields[3], 16, 8)
	if err != nil || len(fields[3]) != 2 || state == 0 || state >= uint64(len(tcpStates)) {
		return Socket{}, fmt.Errorf("invalid state %q", fields[3])
	}
	return Socket{local, remote, tcpStates[state]}, nil
}

func parseProcEndpoint(value string, addrSize int) (netip.AddrPort, error) {
	ip, port, _ := strings.Cut(value, ":")
	if len(ip) != 2*addrSize || len(port) != 4 {
		return netip.AddrPort{}, fmt.Errorf("invalid endpoint %q", value)
	}
	var addrBytes [16]byte
	if _, err := hex.Decode(addrBytes[:addrSize], []byte(ip)); err != nil {
		return netip.AddrPort{}, fmt.Errorf("invalid endpoint %q: %w", value, err)
	}
	portNumber, err := strconv.ParseUint(port, 16, 16)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("invalid endpoint %q: %w", value, err)
	}
	// Linux on little-endian broker nodes prints the address as native 32-bit words.
	for i := 0; i < addrSize; i += 4 {
		slices.Reverse(addrBytes[i : i+4])
	}
	addr, _ := netip.AddrFromSlice(addrBytes[:addrSize])
	return netip.AddrPortFrom(addr.Unmap(), uint16(portNumber)), nil
}
